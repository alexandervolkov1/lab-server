use super::*;
use lab_server::config::RecordingConfig;
use lab_server::driver::PortState;
use std::sync::mpsc;
#[path = "../support/recording_db.rs"]
mod db;
use db::{Database, scalar};

fn enable(config: &mut ServerConfig, db: &Database) {
    config.recording = Some(RecordingConfig {
        audit_enabled: false,
        audit_queue_capacity: None,
        enabled: true,
        path: Some(db.0.clone()),
        queue_capacity: None,
    });
}
fn wait_for(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !predicate() {
        assert!(Instant::now() < deadline, "condition not reached");
        thread::yield_now();
    }
}

#[test]
fn sqlite_open_failure_precedes_hardware_and_releases_listener() {
    let db = Database::new();
    let mut config = config(1, &[("a", "fake_a", 0)]);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    config.tcp.bind = listener.local_addr().unwrap();
    drop(listener);
    enable(&mut config, &db);
    config.recording.as_mut().unwrap().path = Some(db.0.join("missing/measurements.sqlite"));
    let mut opens = 0;
    let result = start_with(&config, factory, |_, _| -> io::Result<FakeIo> {
        opens += 1;
        unreachable!()
    });
    let error = result.err().expect("opening must fail");
    assert!(error.to_string().contains("SQLite open"), "{error}");
    assert_eq!(opens, 0);
    TcpListener::bind(config.tcp.bind).unwrap();
    assert!(!db.0.exists());
}

#[test]
fn incompatible_audit_schema_releases_listener_without_opening_hardware() {
    use lab_server::recorder::Recorder;

    let db = Database::new();
    let session = Recorder::open(&db.0, 8)
        .unwrap()
        .shutdown()
        .unwrap()
        .session_id;
    let c = db.connect();
    c.execute_batch("INSERT INTO measurements(session_id,port_id,global_key,local_source,completed_at_ns,unit,value_type,integer_value) VALUES (1,'p','a/value','value',42,'','integer',17);
         INSERT INTO audit_events(session_id,operation_id,sequence,registered_at_ns,kind,context_json,details_json) VALUES (1,'1',1,42,'accepted','{}','{}');
         ALTER TABLE audit_events RENAME COLUMN kind TO historical_kind;").unwrap();

    let mut cfg = config(1, &[("a", "fake_a", 0)]);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    cfg.tcp.bind = listener.local_addr().unwrap();
    drop(listener);
    enable(&mut cfg, &db);
    cfg.recording.as_mut().unwrap().audit_enabled = true;
    let mut opens = 0;
    let result = start_with(&cfg, factory, |_, _| {
        opens += 1;
        Ok(FakeIo {
            input: Cursor::new(vec![]),
            probe: Arc::new(PortProbe::default()),
        })
    });
    let error = result.err().expect("bad schema must prevent startup");
    assert!(error.to_string().contains("audit_events.kind"), "{error}");
    assert_eq!(opens, 0);
    TcpListener::bind(cfg.tcp.bind).unwrap();
    assert_eq!(scalar(&c, "SELECT count(*) FROM sessions"), 1);
    assert_eq!(
        scalar(&c, "SELECT id FROM sessions WHERE ended_at_ns IS NOT NULL"),
        session
    );
    assert_eq!(scalar(&c, "SELECT integer_value FROM measurements"), 17);
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM audit_events WHERE historical_kind='accepted'"
        ),
        1
    );
    assert_eq!(scalar(&c, "PRAGMA user_version"), 3);
}

#[test]
fn disabled_recording_does_not_open_even_an_invalid_path() {
    let db = Database::new();
    let mut config = config(1, &[("a", "fake_a", 0)]);
    enable(&mut config, &db);
    let recording = config.recording.as_mut().unwrap();
    recording.enabled = false;
    recording.path = Some(db.0.join("missing/file.sqlite"));
    let (running, _) = launch(&config, &[0]);
    assert_eq!(
        Client::new(running.addr).request(json!({"op":"hello"}))["version"],
        1
    );
    drop(running);
    assert!(!db.0.exists());
}

#[test]
fn unavailable_ports_keep_tcp_and_database_and_restart_adds_session() {
    let db = Database::new();
    let mut config = config(1, &[("a", "fake_a", 0)]);
    enable(&mut config, &db);
    for _ in 0..2 {
        let (running, _) = launch(&config, &[0]);
        let addr = running.addr;
        let mut client = Client::new(addr);
        assert_eq!(client.request(json!({"op":"hello"}))["version"], 1);
        assert_eq!(
            client.request(json!({"op":"get","key":"a/value"}))["error"],
            "runtime_unavailable"
        );
        assert!(db.0.exists());
        drop(running);
        TcpListener::bind(addr).unwrap();
    }
    let c = db.connect();
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM sessions WHERE ended_at_ns IS NOT NULL"
        ),
        2
    );
    assert_eq!(scalar(&c, "SELECT count(*) FROM measurements"), 0);
}

// Each actual driver operation has a channel rendezvous. Tests decide when it
// completes; no sleeps are used to guess worker progress or subscription races.
struct Operation {
    device: String,
    key: String,
    reply: mpsc::Sender<Result<Value, DriverError>>,
}
struct ControlledDriver {
    id: String,
    operations: mpsc::Sender<Operation>,
    typed: bool,
}
impl Driver for ControlledDriver {
    fn parameters(&self) -> Vec<ParameterDescription> {
        let keys: &[&str] = if self.typed {
            &["integer", "float", "boolean", "error"]
        } else {
            &["sample"]
        };
        keys.iter()
            .map(|key| ParameterDescription {
                id: (*key).into(),
                unit: "unit".into(),
                writable: false,
                spec: match *key {
                    "float" => Spec::Float {
                        min: -10.0,
                        max: 10.0,
                    },
                    "boolean" => Spec::Boolean,
                    _ => Spec::Integer {
                        min: i64::MIN,
                        max: i64::MAX,
                    },
                },
                default_poll_period: Some(Duration::from_millis(1)),
            })
            .collect()
    }
    fn read(&mut self, key: &str, _: &mut dyn DeviceIo) -> Result<Value, DriverError> {
        let (reply, response) = mpsc::channel();
        self.operations
            .send(Operation {
                device: self.id.clone(),
                key: key.into(),
                reply,
            })
            .unwrap();
        response.recv_timeout(WAIT).unwrap()
    }
    fn write(&mut self, _: &str, _: &Value, _: &mut dyn DeviceIo) -> Result<(), DriverError> {
        unreachable!()
    }
}
fn controlled(config: &ServerConfig, typed: bool) -> (StartedServer, mpsc::Receiver<Operation>) {
    let (send, receive) = mpsc::channel();
    let server = start_with(
        config,
        |device| {
            Ok(DriverSetup {
                driver: Box::new(ControlledDriver {
                    id: device.id.clone(),
                    operations: send.clone(),
                    typed,
                }),
                post_open_delay: Duration::ZERO,
            })
        },
        |_, _| Ok(BufReader::new(Cursor::new(Vec::<u8>::new()))),
    )
    .unwrap();
    (server, receive)
}
fn reply_value(op: Operation) -> (String, String) {
    let value = match op.key.as_str() {
        "float" => Ok(Value::Float(1.25)),
        "boolean" => Ok(Value::Boolean(true)),
        "error" => Err(DriverError::new("sensor error", PortState::Synchronized)),
        _ => Ok(Value::Integer(i64::MAX)),
    };
    op.reply.send(value).unwrap();
    (op.device, op.key)
}

#[test]
fn concurrent_typed_measurements_without_clients_for_single_shared_and_independent_ports() {
    for (ports, devices) in [
        (1, vec![("a", "fake_a", 0)]),
        (1, vec![("a", "fake_a", 0), ("b", "fake_b", 0)]),
        (2, vec![("a", "fake_a", 0), ("b", "fake_b", 1)]),
    ] {
        let db = Database::new();
        let mut config = config(ports, &devices);
        enable(&mut config, &db);
        let (server, operations) = controlled(&config, true);
        let backend = server.backend().clone();
        let running = Running::new(server);
        let mut seen = std::collections::HashSet::new();
        while seen.len() < devices.len() * 4 {
            seen.insert(reply_value(operations.recv_timeout(WAIT).unwrap()));
        }
        running.stop.store(true, Ordering::Release);
        // Wait for each worker's shutdown request, then release its current call.
        wait_for(|| {
            config.ports.iter().all(|p| {
                backend
                    .registry()
                    .port(&p.id)
                    .unwrap()
                    .handle()
                    .unwrap()
                    .stop_reason()
                    .is_some()
            })
        });
        loop {
            match operations.recv_timeout(WAIT) {
                Ok(op) => {
                    reply_value(op);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(error) => panic!("workers did not finish: {error}"),
            }
        }
        drop(running);
        let c = db.connect();
        assert_eq!(
            scalar(&c, "SELECT count(DISTINCT global_key) FROM measurements"),
            (devices.len() * 4) as i64
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM measurements WHERE global_key != substr(global_key,1,instr(global_key,'/')) || local_source"
            ),
            0
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT min(integer_value) FROM measurements WHERE value_type='integer'"
            ),
            i64::MAX
        );
        assert_eq!(
            c.query_row(
                "SELECT min(real_value) FROM measurements WHERE value_type='float'",
                [],
                |r| r.get::<_, f64>(0)
            )
            .unwrap(),
            1.25
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT min(boolean_value) FROM measurements WHERE value_type='boolean'"
            ),
            1
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT count(DISTINCT global_key) FROM measurements WHERE read_error='sensor error'"
            ),
            devices.len() as i64
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM events WHERE event_type='PortStopped' AND json_extract(details_json,'$.reason')='Shutdown'"
            ),
            ports as i64
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM sessions WHERE ended_at_ns IS NOT NULL"
            ),
            1
        );
    }
}

#[test]
fn concurrent_tcp_subscription_unsubscribe_and_last_inflight_observation_reach_sqlite() {
    let db = Database::new();
    let mut config = config(1, &[("a", "fake_a", 0)]);
    enable(&mut config, &db);
    let (server, operations) = controlled(&config, false);
    let backend = server.backend().clone();
    let running = Running::new(server);
    let mut client = Client::new(running.addr);
    assert_eq!(
        client.request(json!({"op":"subscribe","key":"a/sample"}))["status"],
        "ok"
    );
    let first = operations.recv_timeout(WAIT).unwrap();
    first.reply.send(Ok(Value::Integer(42))).unwrap();
    assert_eq!(client.event("a/sample")["value"], 42);
    let last = operations.recv_timeout(WAIT).unwrap();
    assert_eq!(
        client.request(json!({"op":"unsubscribe","keys":["a/sample"]}))["status"],
        "ok"
    );
    running.stop.store(true, Ordering::Release);
    wait_for(|| {
        backend
            .registry()
            .port("p0")
            .unwrap()
            .handle()
            .unwrap()
            .stop_reason()
            .is_some()
    });
    last.reply.send(Ok(Value::Integer(43))).unwrap();
    let addr = running.addr;
    drop(running);
    TcpListener::bind(addr).unwrap();
    let c = db.connect();
    let values: Vec<i64> = c
        .prepare("SELECT integer_value FROM measurements ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(values, [42, 43]);
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM events WHERE event_type='PortStopped' AND json_extract(details_json,'$.reason')='Shutdown'"
        ),
        1
    );
}

#[test]
fn concurrent_port_failure_does_not_stop_neighbor_recording() {
    let db = Database::new();
    let mut config = config(2, &[("a", "fake_a", 0), ("b", "fake_b", 1)]);
    enable(&mut config, &db);
    let (server, operations) = controlled(&config, false);
    let backend = server.backend().clone();
    let running = Running::new(server);
    let mut initial = vec![
        operations.recv_timeout(WAIT).unwrap(),
        operations.recv_timeout(WAIT).unwrap(),
    ];
    let bad = initial.remove(initial.iter().position(|op| op.device == "a").unwrap());
    bad.reply
        .send(Err(DriverError::new("unplugged", PortState::Disconnected)))
        .unwrap();
    wait_for(|| {
        backend
            .registry()
            .port("p0")
            .unwrap()
            .handle()
            .unwrap()
            .stop_reason()
            .is_some()
    });
    initial
        .pop()
        .unwrap()
        .reply
        .send(Ok(Value::Integer(77)))
        .unwrap();
    let last = operations.recv_timeout(WAIT).unwrap();
    assert_eq!(last.device, "b");
    running.stop.store(true, Ordering::Release);
    wait_for(|| {
        backend
            .registry()
            .port("p1")
            .unwrap()
            .handle()
            .unwrap()
            .stop_reason()
            .is_some()
    });
    last.reply.send(Ok(Value::Integer(78))).unwrap();
    drop(running);
    let c = db.connect();
    assert_eq!(
        scalar(&c, "SELECT count(*) FROM measurements WHERE port_id='p1'"),
        2
    );
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM measurements WHERE read_error='unplugged'"
        ),
        1
    );
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM events WHERE event_type='PortStopped'"
        ),
        2
    );
}

#[test]
fn audit_only_open_failure_precedes_equipment() {
    let db = Database::new();
    let mut cfg = config(1, &[("a", "fake_a", 0)]);
    enable(&mut cfg, &db);
    let r = cfg.recording.as_mut().unwrap();
    r.enabled = false;
    r.audit_enabled = true;
    r.path = Some(db.0.join("missing/audit.sqlite"));
    assert!(
        start_with(&cfg, factory, |_, _| -> io::Result<FakeIo> {
            panic!("must fail before equipment")
        })
        .is_err()
    );
}
#[test]
fn independent_audit_and_measurement_modes() {
    for (measurements, audit) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = Database::new();
        let mut cfg = config(1, &[("a", "fake_a", 0)]);
        enable(&mut cfg, &db);
        let r = cfg.recording.as_mut().unwrap();
        r.enabled = measurements;
        r.audit_enabled = audit;
        let (running, _) = launch(&cfg, &[0]);
        let mut client = Client::new(running.addr);
        assert_eq!(
            client.request(json!({"op":"set","key":"missing/value","value":1}))["status"],
            "error"
        );
        drop(client);
        drop(running);
        assert_eq!(db.0.exists(), measurements || audit);
        if measurements || audit {
            let c = db.connect();
            assert_eq!(
                scalar(&c, "SELECT measurements_enabled FROM sessions"),
                i64::from(measurements)
            );
            assert_eq!(
                scalar(&c, "SELECT audit_enabled FROM sessions"),
                i64::from(audit)
            );
            assert_eq!(
                scalar(&c, "SELECT count(*) FROM audit_events"),
                if audit { 2 } else { 0 }
            );
            assert_eq!(scalar(&c, "SELECT audit_incomplete FROM sessions"), 0);
        }
    }
}

#[test]
fn arduino_profile_records_measurements_and_manual_command_audit() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/arduino.toml");
    let mut config = ServerConfig::load(path).unwrap();
    config.tcp.bind.set_port(0);
    let database = Database::new();
    let recording = config.recording.as_mut().unwrap();
    assert!(recording.enabled && recording.audit_enabled);
    assert_eq!(
        recording.path.as_deref(),
        Some(std::path::Path::new("arduino.sqlite3"))
    );
    recording.path = Some(database.0.clone());

    let probe = Arc::new(PortProbe::default());
    let server = start_with(&config, create_driver, |_, _| {
        Ok(FakeIo {
            input: Cursor::default(),
            probe: probe.clone(),
        })
    })
    .unwrap();
    let running = Running::new(server);
    let mut client = Client::new(running.addr);
    let graph = client.request(json!({"op":"components","command":{"action":"list"}}));
    let instances = graph["data"]["instances"].as_array().unwrap();
    for (name, state) in [("loop", "shadow"), ("smooth", "running")] {
        let instance = instances
            .iter()
            .find(|instance| instance["configuration"]["name"] == name)
            .unwrap();
        assert_eq!(instance["state"], state);
    }
    let outputs = client.request(json!({"op":"components","command":{"action":"outputs"}}));
    let power = outputs["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|output| output["key"] == "furnace1/power")
        .unwrap();
    assert_eq!(power["mode"], "manual");
    assert!(power["owner"].is_null());

    let keys = ["furnace1/sample_temperature", "processing/loop/output"];
    assert_eq!(
        client.request(json!({"op":"subscribe","keys":keys}))["status"],
        "ok"
    );
    assert_eq!(client.event(keys[0])["value"].as_f64(), Some(17.0));
    assert_eq!(client.event(keys[1])["status"], "ok");
    assert_eq!(
        client.request(json!({"op":"set","key":"furnace1/power","value":30}))["status"],
        "ok"
    );
    drop(client);
    drop(running);

    let calls = probe.calls.lock().unwrap();
    let writes: Vec<_> = calls.iter().filter(|call| call.contains(" set ")).collect();
    assert_eq!(writes.len(), 1);
    assert!(writes[0].ends_with(" set power 30\n"));
    let conn = database.connect();
    assert_eq!(
        scalar(
            &conn,
            "SELECT count(*) FROM sessions WHERE ended_at_ns IS NOT NULL AND measurements_enabled=1 AND audit_enabled=1"
        ),
        1
    );
    assert!(
        scalar(
            &conn,
            "SELECT count(*) FROM measurements WHERE global_key='furnace1/sample_temperature' AND real_value=17"
        ) > 0
    );
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM audit_events a JOIN audit_events b USING (session_id, operation_id)
            WHERE a.kind='started' AND json_extract(a.context_json, '$.request.op')='set'
            AND b.kind='completed' AND json_extract(b.details_json, '$.status')='ok'"),
        1
    );
}
