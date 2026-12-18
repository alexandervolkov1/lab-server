# lab-server roadmap

## Implemented and covered by automated tests

- Windows and Linux (Arch in WSL2) build and run with the same configuration schema and protocol.
  Debug and release tests, TCP/WS measurements from the virtual plant, SQLite recording and Save
  passed on both platforms. A Linux pseudo-terminal test exercises the real serial opener with an
  Arduino emulator; Windows serial I/O was checked with a com0com pair. Physical USB and RS-485
  behavior still requires bench checks. [Build and launch](docs/user-guide.md#сборка-и-запуск)
  · [Serial ports and WSL2](docs/user-guide.md#последовательные-порты)
- Processing supports descriptor-defined live parameter updates in Auto. TCP and WebSocket expose
  the policies and share the same atomic configuration path. Automated checks cover state
  preservation, pending writes, and Save and reload after hot configuration.
  [Processing API](docs/processing-api.md) · [Service tests](tests/processing_service.rs)
- TCP and WebSocket share protocol v1, subscription loss handling and Processing. Tests cover
  EMA/PID, Authority and controller faults, a ThermalPlant experiment through startup and both
  transports, and SQLite measurement and audit paths.
  [Authority and faults](tests/processing_service.rs) · [Virtual integration](tests/virtual_devices.rs)
  · [Audit tests](tests/audit.rs)
- The METAKON 513/523/533 driver implements register reads and opt-in writes with ACK and readback.
  Emulator tests cover catalog and TCP subscriptions, shared-port timing, readback, uncertain
  writes, and port stop on framing errors.
  [Driver](docs/metakon-driver.md) · [Tests](tests/metakon.rs)
- RRG-12 implements seven read-only Modbus RTU registers, with periodic `flow_percent` by default.
  Erstevak MTM9D-KF25 implements preliminary read-only Thyracont V1 pressure in mbar. Tests use
  emulated byte streams to check decoding, errors, and mixed-protocol sequencing, including
  startup's port-wide pacing and METAKON readback. [RRG-12](docs/rrg12-driver.md) ·
  [Erstevak](docs/erstevak-driver.md) · [Mixed-port tests](tests/rs485_drivers.rs)

## Physical bench checks

The emulator results cover host behavior. Wire timing, firmware behavior, and equipment
compatibility need bench evidence.

1. Run the METAKON read-only bench procedure. Confirm model, UART, address/channel, scale, type and
   Boolean flags, frame timing, and adapter echo. [Bench procedure](docs/metakon-hardware-test.md)
2. Validate RRG-12 and Erstevak individually. For RRG-12, confirm its operating mode, actual UART
   settings, signed flow scaling and status registers. For Erstevak, confirm addressed V1 on the
   installed hardware and firmware revision, check error replies, and compare pressure with an
   independent reading. [RRG-12 checks](docs/rrg12-driver.md) ·
   [Erstevak checks](docs/erstevak-driver.md#адресный-обмен-v1)
3. Validate the shared line in read-only mode. The template uses three METAKON and one RRG-12, with
   candidate 9600/8N1 and `bus_silence_ms = 20`. RRG-12 documentation lists factory 19200. Confirm
   actual settings, addressing, wiring, adapter turnaround, and foreign-frame behavior on the wire.
   Include Erstevak only after confirming its protocol and common settings.
   [Template](examples/rs485-readonly.toml) ·
   [Bench checks](docs/erstevak-driver.md#что-остаётся-проверить-на-шине)

Use bench results to establish which instrument revisions and settings can share a bus. Any
driver or configuration changes arising from the results require discussion.

## Deferred

- METAKON output and nonvolatile-memory testing requires separate authorization after read-only
  checks.
  [Write test procedure](docs/metakon-hardware-test.md#проверка-записи-по-отдельному-разрешению)
- RRG-12 control writes remain outside the current driver. Discuss scope after confirming
  revision-specific write semantics. [RRG-12 limitations](docs/rrg12-driver.md#карта-и-обмен)

## Open technical questions

- Whether the installed Erstevak supports V1 and whether all instruments can coexist on one bus
  depend on firmware and bench evidence. Host-side spacing cannot establish that foreign frames are
  ignored.
- The RRG-12 manual has conflicting power-restore bit descriptions and a write example that
  conflicts with its text. Resolve these before considering write support.
  [Register and exchange notes](docs/rrg12-driver.md#карта-и-обмен)
