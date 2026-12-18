# lab-server · проверка оборудования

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

## Write restrictions

- METAKON output and nonvolatile-memory testing requires separate authorization after read-only
  checks.
  [Write test procedure](docs/metakon-hardware-test.md#проверка-записи-по-отдельному-разрешению)
- RRG-12 control writes remain outside the current driver. Discuss scope after confirming
  revision-specific write semantics. [RRG-12 limitations](docs/rrg12-driver.md#карта-и-обмен)

The RRG-12 manual has conflicting power-restore bit descriptions and a write example that
conflicts with its text. Resolve these before considering write support.
