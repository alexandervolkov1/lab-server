use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Cursor, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use lab_server::config::ServerConfig;
use lab_server::driver::{DeviceIo, Driver, DriverError};
use lab_server::model::{ActionDescription, Observation, ParameterDescription, Spec, Value};
use lab_server::observation_aggregator::AggregatorEvent;
use lab_server::port_worker::StopReason;
use lab_server::service::DeviceService;
use lab_server::startup::{DriverSetup, start_with};
use lab_server::websocket::{PATH, SUBPROTOCOL};
use serde_json::{Value as Json, json};
use tungstenite::client::IntoClientRequest;
use tungstenite::handshake::HandshakeError;
use tungstenite::http::{HeaderValue, StatusCode};
use tungstenite::protocol::frame::Frame;
use tungstenite::protocol::frame::coding::{CloseCode, Data, OpCode};
use tungstenite::{Error, Message, WebSocket};

#[path = "support/recording_db.rs"]
mod db;
const WAIT: Duration = Duration::from_secs(15);

struct MemoryIo(Cursor<Vec<u8>>);
impl Read for MemoryIo {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}
impl BufRead for MemoryIo {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        self.0.fill_buf()
    }
    fn consume(&mut self, n: usize) {
        self.0.consume(n);
    }
}
impl DeviceIo for MemoryIo {
    fn send(&mut self, _: &[u8]) -> io::Result<()> {
        Ok(())
    }
}

struct Gate {
    entered: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}
struct MockDriver {
    values: HashMap<String, Value>,
    polls: Arc<AtomicU64>,
    gate: Arc<Mutex<Option<Gate>>>,
}
impl MockDriver {
    fn new(polls: Arc<AtomicU64>, gate: Arc<Mutex<Option<Gate>>>) -> Self {
        Self {
            polls,
            gate,
            values: HashMap::from([
                ("count".into(), Value::Integer(i64::MAX)),
                ("level".into(), Value::Float(1.25)),
                ("enabled".into(), Value::Boolean(true)),
                ("temperature".into(), Value::Float(20.0)),
                ("flag".into(), Value::Boolean(true)),
            ]),
        }
    }
}
impl Driver for MockDriver {
    fn actions(&self) -> Vec<ActionDescription> {
        vec![ActionDescription {
            name: "decrement".into(),
            description: "Decrease count once".into(),
        }]
    }
    fn invoke_action(&mut self, action: &str, io: &mut dyn DeviceIo) -> Result<(), DriverError> {
        assert_eq!(action, "decrement");
        let Value::Integer(count) = self.values["count"] else {
            panic!("wrong count type")
        };
        self.write("count", &Value::Integer(count - 1), io)
    }

    fn parameters(&self) -> Vec<ParameterDescription> {
        [
            (
                "count",
                Spec::Integer {
                    min: i64::MIN,
                    max: i64::MAX,
                },
                "count",
                None,
            ),
            (
                "level",
                Spec::Float {
                    min: -100.0,
                    max: 100.0,
                },
                "V",
                None,
            ),
            ("enabled", Spec::Boolean, "", None),
            (
                "temperature",
                Spec::Float {
                    min: -100.0,
                    max: 500.0,
                },
                "degC",
                Some(Duration::from_secs(3600)),
            ),
            ("flag", Spec::Boolean, "", Some(Duration::from_secs(3600))),
            (
                "sample",
                Spec::Integer {
                    min: 0,
                    max: i64::MAX,
                },
                "count",
                Some(Duration::from_secs(3600)),
            ),
        ]
        .into_iter()
        .map(
            |(id, spec, unit, default_poll_period)| ParameterDescription {
                id: id.into(),
                spec,
                unit: unit.into(),
                writable: default_poll_period.is_none(),
                default_poll_period,
            },
        )
        .collect()
    }
    fn read(&mut self, key: &str, _: &mut dyn DeviceIo) -> Result<Value, DriverError> {
        if key == "sample" {
            return Ok(Value::Integer(
                self.polls.fetch_add(1, Ordering::SeqCst) as i64
            ));
        }
        if matches!(key, "temperature" | "flag") {
            self.polls.fetch_add(1, Ordering::SeqCst);
        }
        Ok(self.values[key].clone())
    }
    fn write(&mut self, key: &str, value: &Value, _: &mut dyn DeviceIo) -> Result<(), DriverError> {
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.send(()).unwrap();
            gate.resume.recv_timeout(WAIT).unwrap();
        }
        self.values.insert(key.into(), value.clone());
        Ok(())
    }
}

fn configuration() -> ServerConfig {
    let mut text = String::from(
        "[tcp]\nbind='127.0.0.1:0'\n[websocket]\nenabled=true\nbind='127.0.0.1:0'\nallowed_origins=['http://localhost:3000']\n",
    );
    for (port, device) in [("p", "a"), ("q", "b")] {
        text += &format!(
            "[[ports]]\nid='{port}'\nname='MOCK-{port}'\nbaud=9600\ndata_bits=8\nparity='none'\nstop_bits=1\nflow_control='none'\ntimeout_ms=100\n[[devices]]\nid='{device}'\ndriver='mock'\nport='{port}'\n"
        );
    }
    ServerConfig::from_toml(&text).unwrap()
}

struct Running {
    tcp: SocketAddr,
    ws: SocketAddr,
    service: Arc<DeviceService>,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<io::Result<()>>>,
    polls: Arc<AtomicU64>,
    gate: Arc<Mutex<Option<Gate>>>,
}
impl Running {
    fn new() -> Self {
        Self::with_config(configuration())
    }
    fn with_config(config: ServerConfig) -> Self {
        let polls = Arc::new(AtomicU64::new(0));
        let gate = Arc::new(Mutex::new(None));
        let server = start_with(
            &config,
            |_| {
                Ok(DriverSetup {
                    driver: Box::new(MockDriver::new(polls.clone(), gate.clone())),
                    post_open_delay: Duration::ZERO,
                })
            },
            |_, _| Ok(MemoryIo(Cursor::new(vec![]))),
        )
        .unwrap();
        let tcp = server.local_addr().unwrap();
        let ws = server.websocket_addr().unwrap().unwrap();
        let service = server.backend().clone();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let join = Some(thread::spawn(move || server.run_until(&flag)));
        // Wait on actual cache state: no sleeps or assumptions about initial
        // worker scheduling/publication relative to a client's subscription.
        let deadline = Instant::now() + WAIT;
        let mut probe = lab_server::session::Session::new(64, 4096);
        let mut id = 0;
        for device in &config.devices {
            for parameter in ["sample", "temperature", "flag"] {
                loop {
                    id += 1;
                    service
                        .receive_message(
                            &mut probe,
                            &json!({"id":id,"op":"get","key":format!("{}/{parameter}", device.id)})
                                .to_string(),
                            Instant::now(),
                        )
                        .unwrap();
                    let reply: Json =
                        serde_json::from_str(&probe.next_message().unwrap().unwrap()).unwrap();
                    if reply["status"] == "ok" {
                        break;
                    }
                    assert!(Instant::now() < deadline);
                    thread::yield_now();
                }
            }
        }
        Self {
            tcp,
            ws,
            service,
            stop,
            join,
            polls,
            gate,
        }
    }
    fn connect(&self) -> WebSocket<TcpStream> {
        connect(self.ws, PATH, Some(SUBPROTOCOL), None).unwrap()
    }
    fn tcp(&self) -> BufReader<TcpStream> {
        let stream = TcpStream::connect(self.tcp).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        BufReader::new(stream)
    }
    fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(join) = self.join.take() {
            join.join().unwrap().unwrap();
        }
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.stop();
    }
}

fn connect(
    addr: SocketAddr,
    path: &str,
    protocol: Option<&str>,
    origin: Option<&str>,
) -> Result<WebSocket<TcpStream>, Box<Error>> {
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream.set_write_timeout(Some(WAIT)).unwrap();
    let mut request = format!("ws://{addr}{path}").into_client_request().unwrap();
    if let Some(protocol) = protocol {
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_str(protocol).unwrap(),
        );
    }
    if let Some(origin) = origin {
        request
            .headers_mut()
            .insert("Origin", HeaderValue::from_str(origin).unwrap());
    }
    match tungstenite::client(request, stream) {
        Ok((socket, response)) => {
            assert_eq!(response.headers()["sec-websocket-protocol"], SUBPROTOCOL);
            Ok(socket)
        }
        Err(HandshakeError::Failure(error)) => Err(Box::new(error)),
        Err(HandshakeError::Interrupted(_)) => panic!("blocking handshake interrupted"),
    }
}
fn receive(client: &mut WebSocket<TcpStream>) -> Json {
    let Message::Text(text) = client.read().unwrap() else {
        panic!("expected JSON text")
    };
    assert!(
        !text.contains('\n'),
        "WS must not contain NDJSON delimiters"
    );
    serde_json::from_str(&text).unwrap()
}
fn request(client: &mut WebSocket<TcpStream>, value: Json) -> Json {
    client
        .send(Message::Text(value.to_string().into()))
        .unwrap();
    receive(client)
}
fn tcp_request(client: &mut BufReader<TcpStream>, value: Json) -> Json {
    writeln!(client.get_mut(), "{value}").unwrap();
    tcp_receive(client)
}
fn tcp_receive(client: &mut BufReader<TcpStream>) -> Json {
    let mut line = String::new();
    client.read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

#[test]
fn processing_management_tcp_ws_dynamic_subscriptions_and_sqlite_share_one_graph() {
    let database = db::Database::new();
    let mut config = configuration();
    for d in &mut config.devices {
        d.poll_periods_ms.insert("sample".into(), 10);
    }
    // Use the same recording setup as the other startup integration cases.
    config.recording = Some(lab_server::config::RecordingConfig {
        audit_enabled: false,
        audit_queue_capacity: None,
        enabled: true,
        path: Some(database.0.clone()),
        queue_capacity: Some(4096),
    });
    let mut server = Running::with_config(config);
    let mut tcp = server.tcp();
    let mut ws = server.connect();
    let types = request(
        &mut ws,
        json!({"id":1,"op":"components","command":{"action":"types"}}),
    );
    assert!(
        types["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["type_id"] == "ema")
    );
    for (id, revision, name, kind, input) in [
        (1, 0, "smooth", "ema", "a/sample"),
        (2, 1, "chain", "ema", "processing/smooth/value"),
        (3, 2, "loop", "pid", "processing/chain/value"),
    ] {
        let reply = tcp_request(
            &mut tcp,
            json!({"id":id,"op":"components","command":{"action":"create","expected_revision":revision,"configuration":{"name":name,"type_id":kind,"inputs":{"input":input},"parameters":{},"max_age_ms":10000}}}),
        );
        assert_eq!(reply["status"], "ok");
    }
    let ack = request(
        &mut ws,
        json!({"id":2,"op":"subscribe","keys":["processing/chain/value","processing/loop/output"]}),
    );
    assert_eq!(ack["status"], "ok");
    let measurement = receive(&mut ws);
    assert_eq!(measurement["event"], "measurement");
    assert_eq!(measurement["status"], "ok");
    let reply = tcp_request(
        &mut tcp,
        json!({"id":4,"op":"components","command":{"action":"configure","expected_revision":3,"configuration":{"name":"smooth","type_id":"ema","inputs":{"input":"a/sample"},"parameters":{"tau":2.},"max_age_ms":10000}}}),
    );
    assert_eq!(reply["status"], "ok");
    let conflict = tcp_request(
        &mut tcp,
        json!({"id":5,"op":"components","command":{"action":"delete","name":"smooth","expected_revision":3,"cascade":true}}),
    );
    assert_eq!(conflict["error"], "revision_conflict");
    let reply = tcp_request(
        &mut tcp,
        json!({"id":6,"op":"components","command":{"action":"delete","name":"smooth","expected_revision":4,"cascade":true}}),
    );
    assert_eq!(reply["status"], "ok");
    loop {
        let event = receive(&mut ws);
        if event["error"] == "observation_stream_closed" {
            break;
        }
        assert_eq!(event["event"], "measurement");
    }
    assert_eq!(
        tcp_request(
            &mut tcp,
            json!({"id":7,"op":"get","key":"processing/chain/value"})
        )["error"],
        "unknown_key"
    );
    drop(ws);
    drop(tcp);
    server.stop();
    let c = database.connect();
    assert!(
        db::scalar(
            &c,
            "SELECT count(*) FROM measurements WHERE global_key='processing/chain/value' AND source_metadata IS NOT NULL"
        ) > 0
    );
    assert_eq!(
        db::scalar(
            &c,
            "SELECT count(*) FROM record_order WHERE kind='measurement'"
        ),
        db::scalar(&c, "SELECT count(*) FROM measurements")
    );
}
fn publish(server: &Running, port: &str, key: &str, value: Value) {
    server
        .service
        .apply_event(AggregatorEvent::Measurement {
            port_id: port.into(),
            global_key: key.into(),
            observation: Observation {
                source: key.split_once('/').unwrap().1.into(),
                unit: match key.split_once('/').unwrap().1 {
                    "flag" => "",
                    "temperature" => "degC",
                    _ => "count",
                }
                .into(),
                metadata: None,
                completed_at: SystemTime::UNIX_EPOCH + Duration::from_nanos(1_234_567_890),
                reading: Ok(value),
            },
        })
        .unwrap();
}

#[test]
fn handshake_checks_endpoint_subprotocol_and_exact_origin() {
    let server = Running::new();
    for origin in [None, Some("http://localhost:3000")] {
        let mut client = connect(server.ws, PATH, Some(SUBPROTOCOL), origin).unwrap();
        assert_eq!(
            request(&mut client, json!({"id":1,"op":"hello"}))["version"],
            1
        );
    }
    for (path, protocol, origin, status) in [
        ("/wrong", Some(SUBPROTOCOL), None, StatusCode::NOT_FOUND),
        (PATH, None, None, StatusCode::BAD_REQUEST),
        (PATH, Some("wrong"), None, StatusCode::BAD_REQUEST),
        (
            PATH,
            Some(SUBPROTOCOL),
            Some("http://localhost:3001"),
            StatusCode::FORBIDDEN,
        ),
        (
            PATH,
            Some(SUBPROTOCOL),
            Some("http://LOCALHOST:3000"),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let error = connect(server.ws, path, protocol, origin).unwrap_err();
        let Error::Http(response) = *error else {
            panic!("expected HTTP rejection: {error}")
        };
        assert_eq!(response.status(), status);
    }
}

#[test]
fn protocol_commands_types_ids_and_json_use_shared_session() {
    let server = Running::new();
    let mut client = server.connect();
    assert_eq!(
        request(&mut client, json!({"id":1,"op":"hello"})),
        json!({"id":1,"status":"ok","protocol":"lab-server","version":1})
    );
    assert_eq!(
        request(&mut client, json!({"id":2,"op":"describe"}))["parameters"]
            .as_array()
            .unwrap()
            .len(),
        12
    );
    let mut id = 3;
    for (key, value) in [
        ("a/count", json!(i64::MIN)),
        ("a/level", json!(-2.5)),
        ("a/enabled", json!(false)),
    ] {
        assert_eq!(
            request(
                &mut client,
                json!({"id":id,"op":"set","key":key,"value":value})
            )["status"],
            "ok"
        );
        id += 1;
        let reply = request(&mut client, json!({"id":id,"op":"get","key":key}));
        assert_eq!(reply["value"], value);
        if key == "a/count" {
            assert_eq!(reply["value"].as_i64(), Some(i64::MIN));
        }
        id += 1;
    }
    client.send(Message::Text("{} {}".into())).unwrap();
    assert_eq!(receive(&mut client)["error"], "invalid_json");
    let first = request(&mut client, json!({"id":id,"op":"ping"}));
    assert_eq!(first["status"], "ok");
    let duplicate = request(&mut client, json!({"id":id,"op":"ping"}));
    assert_eq!(duplicate, json!({"status":"error","error":"duplicate_id"}));
    assert_eq!(
        request(&mut client, json!({"id":id+1,"op":"get","key":"b/count"}))["value"].as_i64(),
        Some(i64::MAX)
    );
}

#[test]
fn fragmented_text_ping_pong_and_close_are_standard_websocket_messages() {
    let server = Running::new();
    let mut client = server.connect();
    client
        .send(Message::Frame(Frame::message(
            b"{\"id\":1,".to_vec(),
            OpCode::Data(Data::Text),
            false,
        )))
        .unwrap();
    client
        .send(Message::Ping(b"probe".to_vec().into()))
        .unwrap();
    assert_eq!(
        client.read().unwrap(),
        Message::Pong(b"probe".to_vec().into())
    );
    client
        .send(Message::Frame(Frame::message(
            b"\"op\":\"ping\"}".to_vec(),
            OpCode::Data(Data::Continue),
            true,
        )))
        .unwrap();
    assert_eq!(receive(&mut client), json!({"id":1,"status":"ok"}));
    client.close(None).unwrap();
    assert!(matches!(client.read().unwrap(), Message::Close(_)));
    assert!(matches!(client.read(), Err(Error::ConnectionClosed)));
}

#[test]
fn binary_oversized_frame_and_fragmented_message_are_rejected_without_json() {
    let server = Running::new();
    for (messages, code) in [
        (
            vec![Message::Binary(
                b"{\"id\":1,\"op\":\"ping\"}".to_vec().into(),
            )],
            CloseCode::Unsupported,
        ),
        (
            vec![Message::Text("x".repeat(16385).into())],
            CloseCode::Size,
        ),
        (
            vec![
                Message::Frame(Frame::message(
                    vec![b' '; 9000],
                    OpCode::Data(Data::Text),
                    false,
                )),
                Message::Frame(Frame::message(
                    vec![b' '; 9000],
                    OpCode::Data(Data::Continue),
                    true,
                )),
            ],
            CloseCode::Size,
        ),
    ] {
        let mut client = server.connect();
        for message in messages {
            client.send(message).unwrap();
        }
        let Message::Close(Some(close)) = client.read().unwrap() else {
            panic!("expected transport Close")
        };
        assert_eq!(close.code, code);
    }
}

#[test]
fn exact_message_limit_and_transport_framing_errors_are_distinct() {
    let server = Running::new();
    let mut client = server.connect();
    let mut text = String::from("{\"id\":1,\"op\":\"ping\"}");
    text.push_str(&" ".repeat(16 * 1024 - text.len()));
    client.send(Message::Text(text.into())).unwrap();
    assert_eq!(receive(&mut client)["id"], 1);
    client
        .send(Message::Frame(Frame::message(
            vec![0xff],
            OpCode::Data(Data::Text),
            true,
        )))
        .unwrap();
    let Message::Close(Some(close)) = client.read().unwrap() else {
        panic!("expected UTF-8 Close")
    };
    assert_eq!(close.code, CloseCode::Invalid);
    let mut unmasked = server.connect();
    unmasked.get_mut().write_all(&[0x81, 0]).unwrap();
    let Message::Close(Some(close)) = unmasked.read().unwrap() else {
        panic!("expected unmasked-frame Close")
    };
    assert_eq!(close.code, CloseCode::Protocol);
}

#[test]
fn oversized_upgrade_is_bounded_before_a_session_is_created() {
    let server = Running::new();
    let mut stream = TcpStream::connect(server.ws).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    let mut header = b"GET /application/v1 HTTP/1.1\r\nX-Padding: ".to_vec();
    header.extend(vec![b'x'; lab_server::websocket::MAX_UPGRADE_BYTES]);
    stream.write_all(&header).unwrap();
    let result = stream.read(&mut [0]);
    assert!(
        matches!(result, Ok(0))
            || result.is_err_and(|e| e.kind() == io::ErrorKind::ConnectionReset)
    );
    let mut client = server.connect();
    assert_eq!(
        request(&mut client, json!({"id":1,"op":"ping"}))["status"],
        "ok"
    );
}

#[test]
fn concurrent_tcp_ws_subscriptions_match_exactly_and_unsubscribe_keeps_other_clients() {
    let server = Running::new();
    let mut first = server.connect();
    let mut second = server.connect();
    let mut tcp = server.tcp();
    let subscription =
        json!({"id":1,"op":"subscribe","keys":["a/flag", "a/sample", "a/temperature"]});
    publish(&server, "p", "a/sample", Value::Integer(40)); // pre-activation boundary
    assert_eq!(
        request(&mut first, subscription.clone())["keys"],
        json!(["a/flag", "a/sample", "a/temperature"])
    );
    assert_eq!(
        request(&mut second, subscription.clone())["keys"],
        json!(["a/flag", "a/sample", "a/temperature"])
    );
    assert_eq!(
        tcp_request(&mut tcp, subscription)["keys"],
        json!(["a/flag", "a/sample", "a/temperature"])
    );
    for (key, value) in [
        ("a/sample", Value::Integer(i64::MAX)),
        ("a/temperature", Value::Float(1.25)),
        ("a/flag", Value::Boolean(true)),
    ] {
        publish(&server, "p", key, value);
        let expected = tcp_receive(&mut tcp);
        assert_eq!(receive(&mut first), expected);
        assert_eq!(receive(&mut second), expected);
    }
    assert_eq!(
        request(
            &mut first,
            json!({"id":2,"op":"unsubscribe","keys":["a/flag", "a/sample", "a/temperature"]})
        )["keys"],
        json!([])
    );
    publish(&server, "p", "a/sample", Value::Integer(42));
    assert_eq!(receive(&mut second), tcp_receive(&mut tcp));
    assert_eq!(
        request(&mut first, json!({"id":3,"op":"ping"})),
        json!({"id":3,"status":"ok"})
    );
}

#[test]
fn concurrent_port_loss_and_close_are_isolated_between_ws_subscribers() {
    let server = Running::new();
    let mut a = server.connect();
    let mut b = server.connect();
    request(&mut a, json!({"id":1,"op":"subscribe","keys":["a/sample"]}));
    request(&mut b, json!({"id":1,"op":"subscribe","keys":["b/sample"]}));
    server
        .service
        .apply_event(AggregatorEvent::DataLost {
            port_id: "p".into(),
            loss_epoch: 1,
        })
        .unwrap();
    assert_eq!(receive(&mut a)["error"], "observation_data_lost");
    publish(&server, "q", "b/sample", Value::Integer(9));
    assert_eq!(receive(&mut b)["value"], 9);
    server
        .service
        .apply_event(AggregatorEvent::PortStopped {
            port_id: "q".into(),
            reason: StopReason::Shutdown,
        })
        .unwrap();
    assert_eq!(receive(&mut b)["error"], "observation_stream_closed");
}

#[test]
fn concurrent_pending_set_has_one_final_ack_after_independent_ping() {
    let server = Running::new();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    *server.gate.lock().unwrap() = Some(Gate {
        entered: entered_tx,
        resume: resume_rx,
    });
    let mut client = server.connect();
    client
        .send(Message::Text(
            json!({"id":1,"op":"set","key":"a/count","value":13})
                .to_string()
                .into(),
        ))
        .unwrap();
    entered_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(
        request(&mut client, json!({"id":2,"op":"ping"})),
        json!({"id":2,"status":"ok"})
    );
    resume_tx.send(()).unwrap();
    assert_eq!(receive(&mut client), json!({"id":1,"status":"ok"}));
    assert_eq!(
        request(&mut client, json!({"id":3,"op":"ping"})),
        json!({"id":3,"status":"ok"})
    );
}

#[test]
fn websocket_started_set_timeout_stays_outcome_unknown_without_late_reply() {
    let server = Running::new();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    *server.gate.lock().unwrap() = Some(Gate {
        entered: entered_tx,
        resume: resume_rx,
    });
    let mut client = server.connect();
    client
        .send(Message::Text(
            json!({"id":1,"op":"set","key":"a/count","value":13})
                .to_string()
                .into(),
        ))
        .unwrap();
    entered_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(
        receive(&mut client),
        json!({"id":1,"status":"error","error":"outcome_unknown"})
    );
    resume_tx.send(()).unwrap();
    // An on-demand get waits behind the released write and observes its value.
    assert_eq!(
        request(&mut client, json!({"id":2,"op":"get","key":"a/count"}))["value"],
        13
    );
    assert_eq!(
        request(&mut client, json!({"id":3,"op":"ping"})),
        json!({"id":3,"status":"ok"})
    );
}

#[test]
fn concurrent_shared_limit_counts_tcp_ws_and_releases_disconnected_slots() {
    let server = Running::new();
    let mut tcp_clients = Vec::new();
    for _ in 0..20 {
        let mut client = server.tcp();
        assert_eq!(
            tcp_request(&mut client, json!({"id":1,"op":"hello"}))["version"],
            1
        );
        tcp_clients.push(client);
    }
    let mut ws_clients: Vec<_> = (0..12).map(|_| server.connect()).collect();
    assert!(connect(server.ws, PATH, Some(SUBPROTOCOL), None).is_err());
    let mut leaving = tcp_clients.pop().unwrap();
    leaving.get_mut().shutdown(Shutdown::Write).unwrap();
    // EOF confirms the server has released its socket and permit, not a delay.
    assert_eq!(leaving.read_line(&mut String::new()).unwrap(), 0);
    ws_clients.push(server.connect());
    assert_eq!(
        request(ws_clients.last_mut().unwrap(), json!({"id":1,"op":"ping"}))["status"],
        "ok"
    );
    assert!(connect(server.ws, PATH, Some(SUBPROTOCOL), None).is_err());
}

#[test]
fn failed_handshakes_release_slots_and_upgrade_has_a_deadline() {
    let server = Running::new();
    for _ in 0..40 {
        assert!(connect(server.ws, "/wrong", Some(SUBPROTOCOL), None).is_err());
    }
    let mut idle = TcpStream::connect(server.ws).unwrap();
    idle.set_read_timeout(Some(WAIT)).unwrap();
    idle.write_all(b"GET /application/v1 HTTP/1.1\r\n").unwrap();
    let began = Instant::now();
    assert_eq!(idle.read(&mut [0]).unwrap(), 0);
    assert!(began.elapsed() < lab_server::websocket::HANDSHAKE_TIMEOUT + Duration::from_secs(2));
    let mut client = server.connect();
    assert_eq!(
        request(&mut client, json!({"id":1,"op":"ping"}))["status"],
        "ok"
    );
}

#[test]
fn concurrent_shutdown_bounds_idle_ws_and_unfinished_upgrades_and_releases_listeners() {
    let mut server = Running::new();
    let mut tcp = server.tcp();
    tcp_request(&mut tcp, json!({"id":1,"op":"hello"}));
    let mut ws = server.connect();
    request(&mut ws, json!({"id":1,"op":"hello"}));
    let mut upgrades = Vec::new();
    for _ in 0..30 {
        let mut stream = TcpStream::connect(server.ws).unwrap();
        stream
            .write_all(b"GET /application/v1 HTTP/1.1\r\n")
            .unwrap();
        upgrades.push(stream);
    }
    // All 32 slots are occupied; no extra session can be admitted.
    assert!(connect(server.ws, PATH, Some(SUBPROTOCOL), None).is_err());
    let began = Instant::now();
    server.stop(); // WS peer deliberately does not read/respond during shutdown
    assert!(began.elapsed() < lab_server::websocket::CLOSE_TIMEOUT + Duration::from_secs(2));
    let Message::Close(Some(close)) = ws.read().unwrap() else {
        panic!("expected server Close")
    };
    assert_eq!(close.code, CloseCode::Away);
    assert_eq!(tcp.read_line(&mut String::new()).unwrap(), 0);
    TcpListener::bind(server.tcp).unwrap();
    TcpListener::bind(server.ws).unwrap();
}

#[test]
fn websocket_bind_failure_happens_before_opening_mock_equipment() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = configuration();
    config.websocket.as_mut().unwrap().bind = Some(occupied.local_addr().unwrap());
    let polls = Arc::new(AtomicU64::new(0));
    let error = start_with(
        &config,
        |_| {
            Ok(DriverSetup {
                driver: Box::new(MockDriver::new(polls.clone(), Arc::new(Mutex::new(None)))),
                post_open_delay: Duration::ZERO,
            })
        },
        |_, _| -> io::Result<MemoryIo> { panic!("equipment opened before WS bind") },
    )
    .err()
    .unwrap();
    assert!(error.downcast_ref::<io::Error>().is_some());
}

#[test]
fn concurrent_mock_polling_reaches_tcp_ws_and_sqlite_identically() {
    let database = db::Database::new();
    let mut config = configuration();
    config.recording = Some(lab_server::config::RecordingConfig {
        audit_enabled: false,
        audit_queue_capacity: None,
        enabled: true,
        path: Some(database.0.clone()),
        queue_capacity: Some(1024),
    });
    let mut keys = Vec::new();
    for device in &mut config.devices {
        for parameter in ["sample", "temperature", "flag"] {
            device.poll_periods_ms.insert(parameter.into(), 20);
            keys.push(format!("{}/{parameter}", device.id));
        }
    }
    let mut server = Running::with_config(config);
    let mut ws = server.connect();
    let mut tcp = server.tcp();
    let subscribe = json!({"id":1,"op":"subscribe","keys":keys});
    assert_eq!(request(&mut ws, subscribe.clone())["status"], "ok");
    assert_eq!(tcp_request(&mut tcp, subscribe)["status"], "ok");
    // Compare an interval strictly after BOTH activation ACKs. This is an
    // observation boundary, not a sleep or a scheduling assumption.
    let cutoff = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 1;
    let mut ws_events = Vec::new();
    let mut tcp_events = Vec::new();
    while ws_events.len() < 18 {
        let event = receive(&mut ws);
        assert_eq!(event["event"], "measurement");
        if event["completed_at_unix_ms"].as_u64().unwrap() >= cutoff {
            ws_events.push(event);
        }
    }
    while tcp_events.len() < 18 {
        let event = tcp_receive(&mut tcp);
        assert_eq!(event["event"], "measurement");
        if event["completed_at_unix_ms"].as_u64().unwrap() >= cutoff {
            tcp_events.push(event);
        }
    }
    assert_eq!(ws_events, tcp_events); // includes FIFO, values, units, keys and times
    drop(ws);
    drop(tcp);
    server.stop();
    let sql = database.connect();
    for event in ws_events {
        let key = event["key"].as_str().unwrap();
        let time = event["completed_at_unix_ms"].as_i64().unwrap();
        let mut rows = sql.prepare("SELECT value_type, integer_value, real_value, boolean_value, unit FROM measurements WHERE global_key=? AND completed_at_ns/1000000=?").unwrap();
        let values: Vec<Json> = rows
            .query_map(rusqlite::params![key, time], |row| {
                let kind: String = row.get(0)?;
                let value = match kind.as_str() {
                    "integer" => json!(row.get::<_, i64>(1)?),
                    "float" => json!(row.get::<_, f64>(2)?),
                    "boolean" => json!(row.get::<_, bool>(3)?),
                    other => panic!("unexpected stored type {other}"),
                };
                assert_eq!(
                    kind,
                    match key.split_once('/').unwrap().1 {
                        "sample" => "integer",
                        "temperature" => "float",
                        "flag" => "boolean",
                        _ => unreachable!(),
                    }
                );
                assert_eq!(row.get::<_, String>(4)?, event["unit"].as_str().unwrap());
                Ok(value)
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(values, vec![event["value"].clone()]); // exactly once in SQLite
    }
    assert_eq!(
        db::scalar(&sql, "SELECT recorder_incomplete FROM sessions"),
        0
    );
    assert_eq!(
        db::scalar(&sql, "SELECT COUNT(*) FROM measurements") as u64,
        server.polls.load(Ordering::SeqCst)
    );
}

#[test]
fn concurrent_sqlite_records_without_tcp_or_ws_subscribers_and_drains_on_stop() {
    let database = db::Database::new();
    let mut config = configuration();
    config.recording = Some(lab_server::config::RecordingConfig {
        audit_enabled: false,
        audit_queue_capacity: None,
        enabled: true,
        path: Some(database.0.clone()),
        queue_capacity: Some(1024),
    });
    for device in &mut config.devices {
        device.poll_periods_ms.insert("sample".into(), 5);
    }
    let mut server = Running::with_config(config);
    // Connected but not subscribed. Do not answer the server's Close, forcing
    // the full grace interval while the two real mock workers keep polling.
    let mut idle_ws = server.connect();
    assert_eq!(
        request(&mut idle_ws, json!({"id":1,"op":"hello"}))["version"],
        1
    );
    let deadline = Instant::now() + WAIT;
    while server.polls.load(Ordering::SeqCst) < 12 {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    server.stop();
    assert!(matches!(idle_ws.read().unwrap(), Message::Close(_)));
    let sql = database.connect();
    assert_eq!(
        db::scalar(&sql, "SELECT COUNT(*) FROM measurements") as u64,
        server.polls.load(Ordering::SeqCst)
    );
    assert_eq!(
        db::scalar(&sql, "SELECT COUNT(DISTINCT global_key) FROM measurements"),
        6
    );
    assert_eq!(
        db::scalar(
            &sql,
            "SELECT COUNT(*) FROM sessions WHERE ended_at_ns IS NOT NULL AND recorder_incomplete=0 AND recorder_dropped_events='0'"
        ),
        1
    );
    assert_eq!(
        db::scalar(
            &sql,
            "SELECT COUNT(*) FROM events WHERE event_type='PortStopped'"
        ),
        2
    );
    assert_eq!(
        db::scalar(
            &sql,
            "SELECT COUNT(*) FROM events WHERE event_type IN ('DataLost','RecorderDataLost')"
        ),
        0
    );
    assert_eq!(
        sql.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
}

// Exercise identical requests over real TCP and WS sockets on one DeviceService.
enum ActionClient {
    Tcp(BufReader<TcpStream>),
    Ws(Box<WebSocket<TcpStream>>),
}
impl ActionClient {
    fn new(server: &Running, ws: bool) -> Self {
        if ws {
            Self::Ws(Box::new(server.connect()))
        } else {
            Self::Tcp(server.tcp())
        }
    }
    fn send(&mut self, value: Json) {
        match self {
            Self::Tcp(client) => writeln!(client.get_mut(), "{value}").unwrap(),
            Self::Ws(client) => client
                .send(Message::Text(value.to_string().into()))
                .unwrap(),
        }
    }
    fn receive(&mut self) -> Json {
        match self {
            Self::Tcp(client) => tcp_receive(client),
            Self::Ws(client) => receive(client),
        }
    }
    fn request(&mut self, value: Json) -> Json {
        self.send(value);
        self.receive()
    }
    fn disconnect(&mut self) {
        match self {
            Self::Tcp(client) => client.get_mut().shutdown(Shutdown::Both).unwrap(),
            Self::Ws(client) => client.get_mut().shutdown(Shutdown::Both).unwrap(),
        }
    }
}

#[test]
fn actions_catalog_commands_ids_and_subscriptions_match_tcp_and_ws() {
    let server = Running::new();
    let mut tcp = ActionClient::new(&server, false);
    let mut ws = ActionClient::new(&server, true);
    let catalog = tcp.request(json!({"id":1,"op":"describe"}));
    assert_eq!(catalog, ws.request(json!({"id":1,"op":"describe"})));
    assert_eq!(catalog["parameters"].as_array().unwrap().len(), 12);
    assert_eq!(
        catalog["actions"],
        json!([
            {"key":"a/decrement","description":"Decrease count once"},
            {"key":"b/decrement","description":"Decrease count once"}
        ])
    );
    for client in [&mut tcp, &mut ws] {
        assert_eq!(
            client.request(json!({"id":2,"op":"set","key":"a/count","value":10}))["status"],
            "ok"
        );
        assert_eq!(
            client.request(json!({"id":3,"op":"invoke_action","key":"a/decrement"})),
            json!({"id":3,"status":"ok"})
        );
        for id in [3, 2] {
            assert_eq!(
                client.request(json!({"id":id,"op":"invoke_action","key":"a/decrement"})),
                json!({"status":"error","error":"duplicate_id"})
            );
        }
        assert_eq!(
            client.request(json!({"id":4,"op":"get","key":"a/count"}))["value"],
            9
        );
        for (id, key) in [(5, "missing/decrement"), (6, "a/missing")] {
            assert_eq!(
                client.request(json!({"id":id,"op":"invoke_action","key":key})),
                json!({"id":id,"status":"error","error":"unknown_key"})
            );
        }
        assert_eq!(
            client.request(json!({"id":7,"op":"invoke_action"}))["error"],
            "invalid_key"
        );
        assert_eq!(
            client.request(json!({"id":8,"op":"subscribe","keys":["a/sample"]}))["status"],
            "ok"
        );
    }
    tcp.send(json!({"id":9,"op":"invoke_action","key":"a/decrement"}));
    ws.send(json!({"id":9,"op":"invoke_action","key":"a/decrement"}));
    assert_eq!(tcp.receive(), json!({"id":9,"status":"ok"}));
    assert_eq!(ws.receive(), json!({"id":9,"status":"ok"}));
    publish(&server, "p", "a/sample", Value::Integer(42));
    assert_eq!(tcp.receive(), ws.receive());
    assert_eq!(
        tcp.request(json!({"id":10,"op":"get","key":"a/count"}))["value"],
        7
    );
}

#[test]
fn describe_sends_identical_utf8_bodies_over_tcp_and_websocket() {
    let server = Running::new();
    let mut tcp = server.tcp();
    let mut ws = server.connect();
    let request = r#"{"id":18446744073709551615,"op":"describe"}"#;
    writeln!(tcp.get_mut(), "{request}").unwrap();
    ws.send(Message::Text(request.into())).unwrap();

    let mut wire = String::new();
    tcp.read_line(&mut wire).unwrap();
    let Message::Text(message) = ws.read().unwrap() else {
        panic!("expected describe text");
    };
    assert_eq!(wire.strip_suffix('\n').unwrap(), message.as_str());
    assert!(!message.contains('\n'));
    let reply: Json = serde_json::from_str(&message).unwrap();
    assert_eq!(reply["id"], u64::MAX);
    assert_eq!(reply["status"], "ok");
}

#[test]
fn actions_timeout_disconnect_and_other_port_progress_on_both_transports() {
    for use_ws in [false, true] {
        let database = db::Database::new();
        let mut config = configuration();
        config.recording = Some(lab_server::config::RecordingConfig {
            enabled: false,
            audit_enabled: true,
            audit_queue_capacity: None,
            path: Some(database.0.clone()),
            queue_capacity: None,
        });
        let mut server = Running::with_config(config);
        let mut client = ActionClient::new(&server, use_ws);
        let mut peer = ActionClient::new(&server, !use_ws);
        assert_eq!(
            client.request(json!({"id":1,"op":"set","key":"a/count","value":10}))["status"],
            "ok"
        );
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        *server.gate.lock().unwrap() = Some(Gate {
            entered: entered_tx,
            resume: resume_rx,
        });
        client.send(json!({"id":2,"op":"invoke_action","key":"a/decrement"}));
        entered_rx.recv_timeout(WAIT).unwrap();
        // Another port and transport remain usable while a's action is in flight.
        assert_eq!(
            peer.request(json!({"id":1,"op":"invoke_action","key":"b/decrement"})),
            json!({"id":1,"status":"ok"})
        );
        assert_eq!(
            client.receive(),
            json!({"id":2,"status":"error","error":"outcome_unknown"})
        );
        resume_tx.send(()).unwrap();
        assert_eq!(
            client.request(json!({"id":3,"op":"get","key":"a/count"}))["value"],
            9
        );
        assert_eq!(
            client.request(json!({"id":4,"op":"ping"})),
            json!({"id":4,"status":"ok"})
        );

        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        *server.gate.lock().unwrap() = Some(Gate {
            entered: entered_tx,
            resume: resume_rx,
        });
        client.send(json!({"id":5,"op":"invoke_action","key":"a/decrement"}));
        entered_rx.recv_timeout(WAIT).unwrap();
        client.disconnect();
        drop(client);
        resume_tx.send(()).unwrap();
        // Read is queued after the disconnected client's action, proving that it
        // completed exactly once even though its response could not be delivered.
        assert_eq!(
            peer.request(json!({"id":2,"op":"get","key":"a/count"}))["value"],
            8
        );
        drop(peer);
        server.stop();
        let c = database.connect();
        assert_eq!(
            db::scalar(
                &c,
                "SELECT count(*) FROM audit_events WHERE kind='completed' AND json_extract(context_json,'$.request_id')='5' AND json_extract(details_json,'$.status')='ok'"
            ),
            1
        );
        assert_eq!(
            db::scalar(
                &c,
                "SELECT count(*) FROM audit_events WHERE kind='started' AND json_extract(context_json,'$.request_id')='5'"
            ),
            1
        );
        assert_eq!(
            db::scalar(
                &c,
                "SELECT count(*) FROM audit_events WHERE kind='cancelled'"
            ),
            0
        );
        assert_eq!(
            db::scalar(
                &c,
                "SELECT count(*) FROM audit_events r JOIN audit_events d ON r.operation_id=d.operation_id AND r.session_id=d.session_id WHERE r.kind='response' AND json_extract(r.details_json,'$.error')='outcome_unknown' AND d.kind='completed' AND d.sequence>r.sequence"
            ),
            1
        );
    }
}

#[test]
fn component_binding_is_shared_by_tcp_peers_and_websocket_at_one_revision() {
    let server = Running::new();
    let mut first = ActionClient::new(&server, false);
    let mut second = ActionClient::new(&server, false);
    let mut ws = ActionClient::new(&server, true);
    let c = json!({"name":"loop","type_id":"pid","inputs":{"input":"a/sample"},"parameters":{},"max_age_ms":10000});
    let created=first.request(json!({"id":1,"op":"components","command":{"action":"create","configuration":c,"expected_revision":0}}));
    assert!(created["data"]["instances"][0]["binding"].is_null());
    for (id, revision, target) in [(2, 1, "a/count"), (3, 2, "b/level")] {
        let bound=first.request(json!({"id":id,"op":"components","command":{"action":"bind","name":"loop","target":target,"command_timeout_ms":777,"expected_revision":revision}}));
        assert_eq!(bound["status"], "ok");
        for peer in [&mut second, &mut ws] {
            let list = peer.request(json!({"id":id,"op":"components","command":{"action":"list"}}));
            assert_eq!(list["data"], bound["data"]);
            assert_eq!(
                list["data"]["instances"][0]["binding"],
                json!({"target":target,"command_timeout_ms":777})
            );
        }
    }
}

#[test]
fn server_status_has_one_tcp_ws_contract_and_tracks_client_slots_and_shutdown() {
    let mut config = configuration();
    config.ports.clear();
    config.devices.clear();
    let mut server = Running::with_config(config);
    let mut tcp = server.tcp();
    let mut ws = server.connect();
    assert_eq!(
        tcp_request(&mut tcp, json!({"id":1,"op":"ping"}))["status"],
        "ok"
    );
    assert_eq!(
        request(&mut ws, json!({"id":1,"op":"ping"}))["status"],
        "ok"
    );
    let mut first = tcp_request(&mut tcp, json!({"id":2,"op":"server_status"}));
    let mut second = request(&mut ws, json!({"id":2,"op":"server_status"}));
    assert_eq!(first["status"], "ok");
    assert_eq!(first["data"]["server"]["active_clients"], 2);
    assert_eq!(first["data"]["server"]["state"], "running");
    assert_eq!(
        first["data"]["server"]["listeners"]["tcp"]["state"],
        "accepting"
    );
    assert_eq!(
        first["data"]["server"]["listeners"]["websocket"]["state"],
        "accepting"
    );
    assert_eq!(first["data"]["recorder"]["enabled"], false);
    assert_eq!(first["data"]["ports"], json!([]));
    assert_eq!(first["data"]["devices"], json!([]));
    assert!(
        second["data"]["server"]["uptime_ms"].as_u64().unwrap()
            >= first["data"]["server"]["uptime_ms"].as_u64().unwrap()
    );
    first["data"]["server"]
        .as_object_mut()
        .unwrap()
        .remove("uptime_ms");
    second["data"]["server"]
        .as_object_mut()
        .unwrap()
        .remove("uptime_ms");
    assert_eq!(first, second);
    drop(tcp);
    let deadline = Instant::now() + WAIT;
    let mut id = 3;
    loop {
        let status = request(&mut ws, json!({"id":id,"op":"server_status"}));
        if status["data"]["server"]["active_clients"] == 1 {
            break;
        }
        assert!(Instant::now() < deadline);
        id += 1;
    }
    drop(ws);
    server.stop();
    let status = server.service.diagnostics().unwrap();
    assert_eq!(status["server"]["state"], "stopped");
    assert_eq!(status["server"]["active_clients"], 0);
    assert_eq!(status["server"]["listeners"]["tcp"]["state"], "closed");
    assert_eq!(
        status["server"]["listeners"]["websocket"]["state"],
        "closed"
    );
}

#[test]
fn parameter_set_and_pid_setpoint_use_existing_tcp_ws_measurement_contract() {
    for use_ws in [false, true] {
        let server = Running::new();
        let mut editor = ActionClient::new(&server, use_ws);
        let mut subscriber = ActionClient::new(&server, !use_ws);
        let c = json!({"name":"loop","type_id":"pid","inputs":{"input":"a/temperature"},"parameters":{"setpoint":20.},"max_age_ms":10000});
        assert_eq!(editor.request(json!({"id":1,"op":"components","command":{"action":"create","configuration":c,"expected_revision":0}}))["status"], "ok");
        let key = "processing/loop/setpoint";
        let catalog = editor.request(json!({"id":2,"op":"describe"}));
        let description = catalog["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["key"] == key)
            .unwrap();
        assert_eq!(description["unit"], "degC");
        assert_eq!(description["writable"], false);
        assert_eq!(
            subscriber
                .request(json!({"id":1,"op":"subscribe","keys":[key,"processing/loop/output"]}))["status"],
            "ok"
        );
        let handle = server
            .service
            .registry()
            .port("p")
            .unwrap()
            .handle()
            .unwrap();
        let stamp = |sequence| {
            server
                .service
                .apply_event(AggregatorEvent::Measurement {
                    port_id: "p".into(),
                    global_key: "a/temperature".into(),
                    observation: Observation {
                        source: "temperature".into(),
                        unit: "degC".into(),
                        completed_at: SystemTime::UNIX_EPOCH + Duration::from_secs(sequence),
                        metadata: Some(lab_server::model::SourceMetadata {
                            source_instance: handle.source_instance(),
                            sequence,
                            generation: 0,
                            acquired_at: Instant::now(),
                            elapsed: Duration::from_millis(sequence),
                        }),
                        reading: Ok(Value::Float(10.)),
                    },
                })
                .unwrap();
        };
        for (sequence, value) in [(100, 20.), (101, 35.), (102, 35.)] {
            if sequence == 101 {
                // One request, with no preceding list or client revision read.
                let changed = editor.request(json!({"id":4,"op":"components","command":{"action":"parameter_set","name":"loop","parameter":"setpoint","value":35.}}));
                assert_eq!(changed["data"]["revision"], 2);
            }
            if sequence == 102 {
                assert_eq!(editor.request(json!({"id":6,"op":"components","command":{"action":"bind","name":"loop","target":"a/level","command_timeout_ms":1000,"expected_revision":2}}))["status"], "ok");
                assert_eq!(editor.request(json!({"id":7,"op":"components","command":{"action":"state","name":"loop","state":"auto","expected_revision":3}}))["status"], "ok");
            }
            stamp(sequence);
            let events = [subscriber.receive(), subscriber.receive()];
            assert!(events.iter().all(
                |e| e["event"] == "measurement" && e["completed_at_unix_ms"] == sequence * 1000
            ));
            let setpoint = events.iter().find(|e| e["key"] == key).unwrap();
            assert_eq!(setpoint["value"], value);
            assert_eq!(setpoint["unit"], "degC");
            let get = editor.request(
                json!({"id":match sequence { 100 => 3, 101 => 5, _ => 8 },"op":"get","key":key}),
            );
            assert_eq!(get["value"], value);
            assert_eq!(get["unit"], "degC");
            assert_eq!(get["completed_at_unix_ms"], sequence * 1000);
        }
    }
}

#[test]
fn same_port_rewire_closes_old_tcp_and_ws_sessions_and_new_session_receives_new_graph() {
    for use_ws in [false, true] {
        let server = Running::new();
        let mut editor = ActionClient::new(&server, !use_ws);
        let mut old = ActionClient::new(&server, use_ws);
        let config = |input| json!({"name":"smooth","type_id":"ema","inputs":{"input":input},"parameters":{},"max_age_ms":10000});
        assert_eq!(editor.request(json!({"id":1,"op":"components","command":{"action":"create","configuration":config("a/sample"),"expected_revision":0}}))["status"],"ok");
        assert_eq!(
            old.request(json!({"id":1,"op":"subscribe","keys":["processing/smooth/value"]}))["status"],
            "ok"
        );
        let stamp = |sequence, source: &str, value| {
            let handle = server
                .service
                .registry()
                .port("p")
                .unwrap()
                .handle()
                .unwrap();
            server
                .service
                .apply_event(AggregatorEvent::Measurement {
                    port_id: "p".into(),
                    global_key: format!("a/{source}"),
                    observation: Observation {
                        source: source.into(),
                        unit: String::new(),
                        completed_at: SystemTime::now(),
                        metadata: Some(lab_server::model::SourceMetadata {
                            source_instance: handle.source_instance(),
                            sequence,
                            generation: 0,
                            acquired_at: Instant::now(),
                            elapsed: Duration::from_millis(sequence),
                        }),
                        reading: Ok(value),
                    },
                })
                .unwrap();
        };
        stamp(100, "sample", Value::Integer(10));
        assert_eq!(old.receive()["value"], 10.);
        assert_eq!(editor.request(json!({"id":2,"op":"components","command":{"action":"configure","configuration":config("a/temperature"),"expected_revision":1}}))["status"],"ok");
        assert_eq!(old.receive()["error"], "observation_stream_closed");
        let mut new = ActionClient::new(&server, use_ws);
        assert_eq!(
            new.request(json!({"id":1,"op":"subscribe","keys":["processing/smooth/value"]}))["status"],
            "ok"
        );
        stamp(101, "temperature", Value::Float(90.));
        assert_eq!(new.receive()["value"], 90.);
    }
}

#[test]
fn websocket_and_tcp_audit_keep_connections_distinct() {
    let database = db::Database::new();
    let mut config = configuration();
    config.recording = Some(lab_server::config::RecordingConfig {
        enabled: false,
        audit_enabled: true,
        audit_queue_capacity: None,
        path: Some(database.0.clone()),
        queue_capacity: None,
    });
    let mut server = Running::with_config(config);
    let mut ws = server.connect();
    let mut tcp = server.tcp();
    for (id, value) in [(1, true), (2, false)] {
        let cmd = json!({"id":id,"op":"set","key":"a/enabled","value":value});
        assert_eq!(request(&mut ws, cmd.clone())["status"], "ok");
        assert_eq!(tcp_request(&mut tcp, cmd)["status"], "ok");
    }
    drop(ws);
    drop(tcp);
    server.stop();
    let c = database.connect();
    for source in ["tcp", "websocket"] {
        let count:i64=c.query_row("SELECT count(*) FROM audit_events WHERE kind='completed' AND json_extract(context_json,'$.source')=?",[source],|r|r.get(0)).unwrap();
        assert_eq!(count, 2);
    }
    assert_eq!(
        db::scalar(
            &c,
            "SELECT count(DISTINCT json_extract(context_json,'$.connection_id')) FROM audit_events"
        ),
        2
    );
    assert_eq!(
        db::scalar(&c, "SELECT count(DISTINCT operation_id) FROM audit_events"),
        4
    );
    assert_eq!(db::scalar(&c, "SELECT count(*) FROM measurements"), 0);
}

#[test]
fn tcp_and_websocket_preserve_strict_ids_and_audit_invalid_mutation_frames() {
    let database = db::Database::new();
    let mut config = configuration();
    config.recording = Some(lab_server::config::RecordingConfig {
        enabled: false,
        audit_enabled: true,
        audit_queue_capacity: None,
        path: Some(database.0.clone()),
        queue_capacity: None,
    });
    let mut server = Running::with_config(config);
    let mut tcp = server.tcp();
    let mut ws = server.connect();
    let mut assert_replies = |frame: &str, expected: &Json| {
        writeln!(tcp.get_mut(), "{frame}").unwrap();
        ws.send(Message::Text(frame.into())).unwrap();
        assert_eq!(&tcp_receive(&mut tcp), expected, "TCP {frame}");
        assert_eq!(&receive(&mut ws), expected, "WebSocket {frame}");
    };
    let high_id = 9_007_199_254_740_993_u64;
    let duplicate_key = json!({"status":"error","error":"duplicate_key"});
    let invalid_mutations = [
        (
            r#"{"id":18446744073709551614,"id":18446744073709551615,"op":"set","key":"a/enabled","value":false}"#,
            Json::Null,
            duplicate_key.clone(),
        ),
        (
            r#"{"id":18446744073709551615,"op":"set","key":"a/enabled","extra":[{"n":1,"n":2}],"value":false}"#,
            Json::Null,
            duplicate_key,
        ),
        (
            r#" {"id":9007199254740993,"op":"set","key":"a/enabled","value":null} "#,
            json!(high_id.to_string()),
            json!({"id":high_id,"status":"error","error":"invalid_value"}),
        ),
    ];
    for (frame, _, reply) in &invalid_mutations {
        assert_replies(frame, reply);
    }
    for id in ["18446744073709551616", "-1", "0", "1.0", "\"9\""] {
        assert_replies(
            &format!(r#"{{"id":{id},"op":"ping"}}"#),
            &json!({"status":"error","error":"invalid_id"}),
        );
    }
    let duplicate = json!({"status":"error","error":"duplicate_id"});
    for id in [high_id, high_id - 1] {
        assert_replies(&format!(r#"{{"id":{id},"op":"ping"}}"#), &duplicate);
    }
    let max_ping = r#"{"id":18446744073709551615,"op":"ping"}"#;
    assert_replies(max_ping, &json!({"id":u64::MAX,"status":"ok"}));
    assert_replies(max_ping, &duplicate);
    drop(tcp);
    drop(ws);
    server.stop();

    let sql = database.connect();
    let mut query = sql
        .prepare(
            "SELECT kind, context_json, details_json FROM audit_events
         WHERE json_extract(context_json,'$.source')=? ORDER BY id",
        )
        .unwrap();
    let mut connection_ids = Vec::new();
    for source in ["tcp", "websocket"] {
        let events = query
            .query_map([source], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    serde_json::from_str::<Json>(&row.get::<_, String>(1)?).unwrap(),
                    serde_json::from_str::<Json>(&row.get::<_, String>(2)?).unwrap(),
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(events.len(), 2 * invalid_mutations.len());
        let connection_id = events[0].1["connection_id"].as_str().unwrap();
        let (pairs, _) = events.as_chunks::<2>();
        for (pair, (frame, id, reply)) in pairs.iter().zip(&invalid_mutations) {
            assert_eq!(pair[0].0, "rejected");
            assert_eq!(pair[1].0, "response");
            for (_, context, details) in pair {
                assert_eq!(context["source"], source);
                assert_eq!(context["connection_id"], connection_id);
                assert_eq!(&context["request_id"], id);
                assert_eq!(context["invalid_frame"], *frame);
                assert_eq!(
                    context["request"],
                    serde_json::from_str::<Json>(frame).unwrap()
                );
                assert_eq!(details, reply);
            }
        }
        connection_ids.push(connection_id.to_owned());
    }
    assert_ne!(connection_ids[0], connection_ids[1]);
    assert_eq!(
        db::scalar(&sql, "SELECT count(*) FROM audit_events"),
        (4 * invalid_mutations.len()) as i64
    );
}

#[test]
fn shutdown_rejects_tcp_and_websocket_mutations_but_keeps_reads_available() {
    use lab_server::processing::Management;

    let database = db::Database::new();
    let mut config = configuration();
    config.recording = Some(lab_server::config::RecordingConfig {
        enabled: true,
        audit_enabled: true,
        audit_queue_capacity: None,
        path: Some(database.0.clone()),
        queue_capacity: None,
    });
    let mut server = Running::with_config(config);
    let mut tcp = ActionClient::new(&server, false);
    let mut ws = ActionClient::new(&server, true);
    let state = |state| json!({"action":"state","name":"loop","state":state,"expected_revision":3});
    let configuration = json!({"name":"loop","type_id":"pid","inputs":{"input":"a/sample"},"parameters":{},"max_age_ms":60000});
    let commands = [
        json!({"action":"create","configuration":configuration,"expected_revision":0}),
        json!({"action":"bind","name":"loop","target":"a/count","command_timeout_ms":1000,"expected_revision":1}),
        json!({"action":"state","name":"loop","state":"auto","expected_revision":2}),
    ];
    for (index, command) in commands.into_iter().enumerate() {
        let reply = tcp.request(json!({"id":index+1,"op":"components","command":command}));
        assert_eq!(reply["status"], "ok", "{reply}");
    }
    assert_eq!(
        ws.request(json!({"id":1,"op":"components","command":{"action":"outputs"}}))["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|slot| slot["key"] == "a/count")
            .unwrap()["mode"],
        "auto"
    );

    server.service.stop_controls();
    server.service.stop_controls();
    let manage = |command| {
        server
            .service
            .manage(serde_json::from_value::<Management>(command).unwrap())
    };
    let stopped = manage(json!({"action":"list"})).unwrap();
    assert_eq!(stopped["instances"][0]["state"], "fault");
    assert_eq!(stopped["instances"][0]["fault"], "shutdown");
    assert_eq!(manage(state("shadow")).unwrap_err(), "server_stopping");
    assert_eq!(manage(state("auto")).unwrap_err(), "server_stopping");
    for client in [&mut tcp, &mut ws] {
        for (index, mut command) in [
            json!({"op":"components","command":state("shadow")}),
            json!({"op":"components","command":state("auto")}),
            json!({"op":"components","command":{"action":"parameter_set","name":"loop","parameter":"setpoint","value":25.0}}),
            json!({"op":"set","key":"a/count","value":42}),
            json!({"op":"invoke_action","key":"a/decrement"}),
        ].into_iter().enumerate() {
            let id = index + 10;
            command["id"] = json!(id);
            assert_eq!(client.request(command), json!({"id":id,"status":"error","error":"server_stopping"}));
        }
        assert_eq!(
            client.request(json!({"id":15,"op":"components","command":{"action":"list"}}))["data"],
            stopped
        );
        assert_eq!(client.request(json!({"id":16,"op":"ping"}))["status"], "ok");
        assert_eq!(
            client.request(json!({"id":17,"op":"get","key":"a/count"}))["value"],
            i64::MAX
        );
    }
    let outputs = manage(json!({"action":"outputs"})).unwrap();
    let output = outputs
        .as_array()
        .unwrap()
        .iter()
        .find(|slot| slot["key"] == "a/count")
        .unwrap();
    assert_eq!(output["mode"], "manual");
    assert_eq!(output["in_flight"], 0);

    tcp.disconnect();
    ws.disconnect();
    server.stop();
    let connection = database.connect();
    for source in ["tcp", "websocket"] {
        for (kind, expected) in [
            ("rejected", 5),
            ("response", 5),
            ("accepted", 0),
            ("started", 0),
        ] {
            let count: i64 = connection
                .query_row(
                    "SELECT count(*) FROM audit_events
                 WHERE kind = ? AND json_extract(context_json, '$.source') = ?
                 AND CAST(json_extract(context_json, '$.request_id') AS INTEGER) BETWEEN 10 AND 14",
                    [kind, source],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, expected, "{source} {kind}");
        }
    }
    assert_eq!(
        db::scalar(
            &connection,
            "SELECT count(*) FROM audit_events WHERE kind IN ('started', 'completed')"
        ),
        0
    );
    assert!(db::scalar(&connection, "SELECT count(*) FROM measurements") > 0);
    assert_eq!(
        db::scalar(
            &connection,
            "SELECT count(*) FROM sessions WHERE ended_at_ns IS NOT NULL AND audit_incomplete=0"
        ),
        1
    );
}
