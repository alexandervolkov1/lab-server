# Working on lab-server

## Scope and decisions

- Read [ARCHITECTURE.md](ARCHITECTURE.md) and [ROADMAP.md](ROADMAP.md) before changing behavior.
  Inspect the relevant implementation and tests. They are the source of truth for current behavior.
  Flag discrepancies between them and the documentation.
- Discuss architectural decisions with the user and obtain explicit approval before implementation.
  Explain the affected contracts and trade-offs when a task calls for such a decision. Keep changes
  within the assigned task and leave unrelated refactors and architectural changes out.
- The agent implements the assigned work, writes the relevant tests, runs verification, and reports
  results and remaining uncertainties. State which checks used mocks or simulation and which, if
  any, used physical instruments.

## Git workflow

- Use a separate branch for significant changes. Start from the requested base, normally the current
  `master`, and preserve existing user work.
- Commit and publish branches when the user directs those actions. Merge into `master` only with
  explicit permission. Prefer a fast-forward merge when possible.
- Force-push requires explicit permission. Keep the change set focused and verify the diff before
  committing or publishing.

## Implementation and verification

- Preserve public protocol semantics across TCP and WebSocket. Follow the invariants in
  `ARCHITECTURE.md`, including port ownership, transaction boundaries, measurement-loss signaling,
  and output authority.
- Include a regression test with every bug fix. Exercise the affected public or integration path
  where practical. Use injected I/O and virtual models for automated checks. Treat hardware behavior
  and timing on the wire as separate verification.
- Run targeted checks and `cargo test --locked` as appropriate. Set `CARGO_TARGET_DIR` to an
  absolute build directory for the test run. SQLite test fixtures allocate temporary databases
  there. [Test setup](docs/audit.md#проверки)
- Update the relevant documentation when behavior changes. Update `ARCHITECTURE.md` when architecture
  changes and `ROADMAP.md` when a development stage ends or priorities change. Editing this file
  requires explicit user permission.

## Documentation entry points

- [Configuration and instruments](docs/user-guide.md#файлы-конфигурации-и-приборы) and
  [startup and shutdown](docs/architecture.md#запуск-и-завершение).
- [Protocol v1 commands](docs/protocol.md#команды),
  [errors and limits](docs/protocol.md#ошибки-и-ограничения), and
  [WebSocket](docs/protocol.md#websocket).
- [Processing API and revisions](docs/processing-api.md#конфигурация-и-ревизии),
  [output control](docs/processing-api.md#управление-выходами), and
  [worker authorization](docs/managed-ports.md).
- [Diagnostics](docs/server-status.md),
  [SQLite queue and guarantees](docs/architecture.md#очередь-транзакции-и-гарантии), and
  [audit under loss or failure](docs/audit.md#неполнота-нагрузка-и-отказ).
