# lab-server

Локальный сервер измерений, обработки сигналов и управления лабораторными приборами.
Клиенты подключаются по TCP или WebSocket. Графики, Steel REPL и сценарии остаются на стороне lab-plot.
Сервер принимает команды сценариев как обычные TCP-запросы.

- Физические приборы Arduino и МЕТАКОН 513/523/533, предварительные драйверы РРГ-12
  и Erstevak MTM9D-KF25, виртуальный ThermalPlant.
- Каталог сигналов, чтение, запись, подписки и диагностика состояния.
- Компоненты EMA и PID, привязка контроллера к выходу и горячая настройка параметров
  с политикой `live` в Auto.
- Внешний TOML эксперимента с явной командой Save, необязательная запись измерений и аудита в SQLite.

## Arduino с EMA и PID

Проверьте COM-порт и параметры линии в [конфигурации Arduino](examples/arduino.toml).
Запустите сервер из корня репозитория.

~~~powershell
.\start-arduino.ps1
~~~

TCP слушает `127.0.0.1:7240`. EMA запускается в Running, PID в Shadow,
выход остаётся в Manual. Измерения и аудит команд записываются в
`arduino.sqlite3` в корне lab-server. Для запуска с локальной копией профиля
передайте её путь через `-Config`. Из CMD доступен `start-arduino.cmd`.

Из корня lab-plot запустите клиент.

~~~powershell
cargo run --locked --release -- --preload-script scripts/arduino-experiment.scm
~~~

В REPL выполните `(initialize!)`, проверьте показания, затем явно включите
**Auto mode** и нажмите **Start experiment**. Эксперимент использует четыре
модуля lab-plot. `config.scm` задаёт адрес и ключи, `common.scm` обслуживает
подключение и подписки, `model.scm` предоставляет явные операции Designer,
а `interface.scm` создаёт графики и Controls.

## Виртуальная печь и Save

~~~powershell
cargo run --locked --release -- --config examples/virtual-plant.toml
~~~

ThermalPlant предоставляет три температуры и мощность. TCP слушает
`127.0.0.1:7240`, WebSocket — `127.0.0.1:7241`. Измерения и аудит пишутся
в `virtual-plant.sqlite3` в рабочем каталоге. Клиент запускается той же командой.

Для проверки Save используйте копию [профиля с внешним TOML](examples/virtual-plant-external.toml)
вместе с каталогом `experiments`. Профиль пишет в `virtual-plant-external.sqlite3`.
[Конфигурация для WebSocket smoke](examples/websocket.toml) запускает оба
транспорта с пустым каталогом.

## Другие физические приборы

Для МЕТАКОН используйте [шаблон чтения](examples/metakon-readonly.toml).
Укажите фактический COM-порт, скорость, адрес и канал. Автоматические тесты драйвера
используют эмулятор. Подключение и поведение прибора проверяются отдельно.
[Инструкция проверки на физическом приборе](docs/metakon-hardware-test.md).

Для трёх МЕТАКОН и РРГ-12 есть [шаблон общей RS-485 для чтения](examples/rs485-readonly.toml)
с `bus_silence_ms = 20` на физическом порту. Фактические настройки и совместимость устройств
нужно подтвердить до подключения. РРГ-12 читает регистры по Modbus RTU. Erstevak читает давление
в mbar по Thyracont V1, поддержку которого нужно сверить с ревизией MTM9D-KF25.
[РРГ-12](docs/rrg12-driver.md) · [Erstevak и проверка общей шины](docs/erstevak-driver.md)

## Автоматические проверки

Из корня lab-server выполните проверки без физического оборудования.

~~~powershell
$env:CARGO_TARGET_DIR = Join-Path (Get-Location) 'target'
$env:RUST_TEST_THREADS = '2'
cargo fmt --check
cargo check --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo test --locked --release
~~~

## Документация

- [Краткое руководство пользователя](docs/user-guide.md)
- [TCP и WebSocket](docs/protocol.md) · [API компонентов](docs/processing-api.md)
- [Архитектура и SQLite](docs/architecture.md) · [Архитектура Processing](docs/processing-architecture.md)
- [Диагностика](docs/server-status.md) · [Аудит](docs/audit.md) · [Драйвер МЕТАКОН](docs/metakon-driver.md)

## Ограничения

TCP и WebSocket доступны только через loopback, клиентской авторизации нет.
COM-порты не переподключаются автоматически. ACK подтверждает результат команды по протоколу прибора.
Фактическое состояние проверяйте отдельно, а `outcome_unknown` не повторяйте автоматически.

Завершайте сервер через `Ctrl+C` и дождитесь выхода процесса. Автоматической записи безопасной
мощности при остановке нет. После запуска сохранённого эксперимента PID снова в Shadow.
