# lab-server architecture

[Developer index](README.md#разработчику) · [Data flow](docs/architecture.md#путь-команды-и-наблюдения) ·
[Extension examples](docs/extensions.md) · [Test setup](docs/architecture.md#автоматические-проверки)

## Service boundary

lab-server is the local instrument runtime. It owns device I/O, measurement polling and
subscriptions, signal processing, control arbitration, experiment persistence, and optional SQLite
recording. lab-plot owns plots, the Steel REPL, and scripts. Scripts use the same TCP or WebSocket session as the client.
[User guide](docs/user-guide.md)

## Ports, devices, and transactions

Each opened port has one `PortWorker` thread and one exclusively owned `DeviceIo`. Each
`DeviceInstance` has its own driver and catalog. Several compatible instances can share a physical
port, with common UART settings and independently configured addresses or channels. A driver borrows
the stream for the complete transaction. This prevents interleaved requests and keeps response
ownership unambiguous. Independent ports progress concurrently. The worker alternates ready
commands and due polls and skips missed periods. A slow transaction delays its own port.
[Worker](src/port_worker.rs) · [Driver contract](src/driver.rs)

Physical drivers are Arduino, METAKON 5X3, RRG-12, and Erstevak. Each virtual port hosts one model
and one device. ThermalPlant uses an in-memory transport and the same worker, catalog, polling, and
control paths for hardware-free integration tests. Nonzero `bus_silence_ms` paces all sends on a
physical port, including exchanges within a driver. It measures from the last byte read or consumed
on the host, or the last successful send return if no bytes have arrived since. Existing driver
pauses count toward the interval. The wait occupies the worker. Wire timing and compatibility
require bench evidence. [Virtual transport](src/virtual_device.rs) ·
[Bus pacing](src/driver/bus_silence.rs)

## Requests, transport, and failures

TCP reads newline-delimited JSON. Optional WebSocket carries the same JSON application messages as
text at `/application/v1` with subprotocol `lab-server.application.v1`. Each connection has one
client thread and a common `Session` implementation for parsing, request dispatch, subscriptions,
pending completions, and responses. A shared client limit includes WebSocket upgrades. Pending
requests and output buffers are bounded. [Session](src/session.rs) · [Protocol](docs/protocol.md)

`DeviceRegistry` maps `device_id/local_name` keys to device and port metadata and retains catalogs
for unavailable ports. `DeviceService` serves the latest polled or derived value from the cache. An
on-demand read, set, or device action routes through `CommandRouter` and a bounded `PortHandle`
queue. Admission is nonblocking. Full and unavailable ports surface as `runtime_busy` and
`runtime_unavailable`. The session collects results from one-slot reply channels.
[Registry](src/device_registry.rs) · [Router](src/command_router.rs)

An error with a known transaction boundary can leave the port usable. A desynchronized or
disconnected stream stops the worker and rejects queued commands. Continuing could hand a late
response to another device driver. Other ports and listeners can continue. The client command
deadline includes queue time and is distinct from serial I/O timeout. `SetExecution` makes start and
expiry mutually exclusive for mutations. `runtime_timeout` for a mutation means it never began. A
started mutation with a driver error, expired wait, or lost reply yields `outcome_unknown`, even if
the stream itself is synchronized. A ready result takes precedence over expiry. A late result
produces no second client response. The worker retains the port until synchronous I/O returns. Never
retry an uncertain write or action automatically. [Pending](src/pending.rs)

## Measurements, loss, and processing

Each worker offers periodic observations to a bounded queue. On overflow it drops the new sample and
increments a saturating per-port loss epoch. This keeps poll and command execution independent of
subscriber or disk speed. The server loop drains the aggregator in bounded round-robin turns,
preserving FIFO within each port. `DataLost` can coalesce losses and cannot locate the gap within
the delivered samples. A stopped source's queued prefix precedes its terminal event.
[Aggregator](src/observation_aggregator.rs)

Fanout filters keys before each bounded client queue. Loss on a source port terminates sessions
subscribed to that port when loss occurred, including via derived-signal lineage. A personal
overflow affects only its own session. `observation_data_lost` is sticky across unsubscribe and
resubscribe, and clients reconnect to establish a new stream. Output backpressure can prevent
delivery of the terminal error. Worker publication and subscription changes share a short per-port
boundary, with multiple ports locked in ID order. This makes loss attribution independent of
notification delay. The boundary is outside driver and socket I/O. [Fanout](src/fanout.rs)

`DeviceService` uses a shared gate to serialize network dispatch, measurement application, watchdog
checks, and graph mutations against the cache and fanout. The `Engine` owns the revisioned graph,
instances, histories, and component states. The service offers raw events to recording before
processing. Source instance, sequence, and generation determine whether a sample can feed the graph.
Old queued samples can still be recorded. Derived nodes run in deterministic dependency order and
carry the union of their inputs' port lineage. The oldest contributing sample governs freshness.
Loss or stale inputs invalidate affected results and control eligibility. Rewiring invalidates
affected histories and closes affected subscriptions. EMA smooths using monotonic sample intervals.
PID computes a bounded output proposal from time-stamped inputs. The service handles proposals and
publishes derived results under the same gate. [Service](src/service.rs) ·
[Continuity](src/continuity.rs) · [Processing internals](docs/processing-architecture.md)

Registered type descriptors expose the parameter policies `live` and `requires_manual`.
Both configuration commands validate the complete configuration and compare effective values.
Auto permits changes only to `live` parameters. The Engine validates the graph, stages the
component replacement through `reconfigure`, and commits it with one revision increment under
the service gate. A parameter update preserves subscriptions and existing observations. The
replacement uses the new parameters on the next calculation and preserves mathematical state
according to the component contract.

## Output authority

- **Manual** is the output's unowned state, in which valid client writes can be admitted. **Shadow**
  is a PID state that computes without claiming the output or sending writes. **Auto** requires a
  deliberate transition from Shadow, fresh inputs, and a binding to a writable numeric target. It
  acquires exclusive ownership for that controller incarnation. Binding alone sends no write.
- The server uses Managed workers and one shared `Authority` for writable global keys. A permit must
  match that authority and the worker's exact scope, one key for set or all writable keys of the
  device for an action. Even an action with an empty scope needs a permit. Standalone workers are an
  explicit Rust composition option.
- Immediately before calling the driver, the worker checks the deadline, ownership generations,
  active operations, and applicable source continuity. Ownership changes invalidate queued permits.
  This closes the race between a handover or input loss and a queued write. A started mutation keeps
  its outputs busy until it completes. A controller has at most one pending write. An uncertain
  outcome latches the affected output against Auto until restart, even after late completion.
  Explicit manual writes can still be admitted once the output is unowned and idle.
- A live parameter update preserves the Auto state, controller incarnation, binding, owner,
  authority generation, and pending write. An earlier proposal can execute after the update.
  The update creates no immediate proposal and provides no guarantee of bumpless transfer.
- Leaving Auto or faulting releases ownership. Recovery requires an explicit return to Shadow and
  fresh inputs before Auto. A release, fault, or shutdown sends no automatic safe value. ACK
  establishes protocol-level completion. Physical state and plant interlocks remain the operator's
  responsibility.

[Authority](src/output.rs) · [Control service](src/service/control.rs) ·
[Managed workers](docs/managed-ports.md)

## Startup, experiments, and SQLite

The main TOML configures listeners, ports, devices, poll overrides, and optional processing and
recording. Startup validates catalogs, graph, bindings, and response budgets before opening
resources, then binds listeners and opens any enabled recorder before opening equipment. A failed
physical open leaves its catalog visible with unavailable runtime status. Processing is inline or
loaded from a versioned external TOML resolved relative to the main file when the path is relative.
Only an external experiment supports explicit Save. Save captures configurations, bindings, and
revision under the gate, stages and syncs a same-directory temporary file outside it, then checks
the revision and atomically replaces the target under the gate. External edits are outside the
revision check. Runtime history and controller modes are excluded. Reload starts PID in Shadow.
[Startup](src/startup.rs) · [Config](src/config.rs) · [Save](src/service/experiment.rs)

Measurement and control audit recording can be enabled independently. A single SQLite writer owns
the connection and batches transactions in a WAL database using schema v3. Bounded, separate queues
protect runtime progress. Queue losses are tracked out of band, with incompleteness persisted when
the writer can commit. Audit correlates command admission, driver completion, and any pending
outcome, including late completion. It provides diagnostic evidence with explicit loss and failure
limits. [Recorder](src/recorder.rs) · [Audit guarantees](docs/audit.md)

Ctrl+C sets a stop flag. Shutdown closes control admission, revokes queued permits, closes clients
while draining observations, stops workers, drains their final events, joins them, then finalizes
recording. Synchronous driver I/O must return for its thread to finish. There is no automatic serial
reconnect. TCP and WebSocket bind to loopback, with no client authentication or built-in TLS.
WebSocket checks a supplied Origin against its allowlist. Managed permits enforce internal output
arbitration among trusted callers. [Shutdown](docs/architecture.md#запуск-и-завершение) ·
[WebSocket](docs/protocol.md#websocket)
