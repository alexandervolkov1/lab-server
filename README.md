# lab-server

Локальный сервер измерений, обработки сигналов и управления лабораторными приборами.
Сервер опрашивает приборы, выполняет EMA и PID и по выбору записывает измерения и аудит в SQLite.
Графики, REPL и сценарии Steel доступны в [lab-plot](https://github.com/alexandervolkov1/lab-plot). [Справочник Steel](https://github.com/alexandervolkov1/lab-plot/blob/main/docs/steel-api.md)

## Быстрый запуск без оборудования

1. Установите [инструменты сборки](docs/user-guide.md#сборка-и-запуск) для Windows или Linux.
2. Из корня lab-server запустите виртуальную печь в PowerShell или Bash.

~~~sh
cargo run --locked --release -- --config examples/virtual-plant.toml
~~~

3. Оставьте сервер запущенным. Во втором терминале [получите измерение по TCP](docs/user-guide.md#подключение-и-команды)
   или откройте [пример WebSocket](docs/protocol.md#websocket). Ожидается событие `measurement`
   с ключом `furnace1/sample_temperature` и единицей `degC`.
4. Завершите сервер через `Ctrl+C` и дождитесь выхода. База `virtual-plant.sqlite3` остаётся
   в рабочем каталоге.

[Профиль печи](examples/virtual-plant.toml) слушает `127.0.0.1:7240` (TCP) и `127.0.0.1:7241` (WS).
PID начинает в Shadow, выход остаётся в Manual. Сервер не записывает безопасную мощность
при отключении клиента или остановке.

## Пользователю

| Задача | Справочник |
| --- | --- |
| Выбрать профиль, задать порт и опрос | [Руководство и TOML](docs/user-guide.md) · [Linux и USB в WSL2](docs/user-guide.md#последовательные-порты) |
| Подключить прибор | [Arduino](docs/user-guide.md#подключение-arduino) · [МЕТАКОН](docs/metakon-driver.md) · [Проверка МЕТАКОН](docs/metakon-hardware-test.md) · [РРГ-12](docs/rrg12-driver.md) · [Erstevak и общая шина](docs/erstevak-driver.md) |
| Получить данные из своего клиента | [Протокол v1](docs/protocol.md) · [Команды](docs/protocol.md#команды) · [Ошибки](docs/protocol.md#ошибки-и-ограничения) |
| Настроить EMA, PID и Save | [Пример с ревизиями](docs/user-guide.md#компоненты-и-ревизии) · [API компонентов](docs/processing-api.md) |
| Выяснить причину сбоя, проверить запись | [Диагностика](docs/server-status.md) · [Измерения в SQLite](docs/audit.md#проверка-записи) · [Журнал операций](docs/audit.md) |

## Разработчику

- [Архитектура и границы сервисов](ARCHITECTURE.md) · [Запуск, порты и SQLite](docs/architecture.md) · [Сессия TCP/WS](docs/architecture.md#общее-ядро-сессии)
- [Ядро обработки](docs/processing-architecture.md) · [Разрешения на запись](docs/managed-ports.md)
- [Добавление драйвера, модели, фильтра и контроллера](docs/extensions.md) · [Автоматические проверки](docs/architecture.md#автоматические-проверки)
- [Границы стендовых проверок](ROADMAP.md) · [Правила разработки](AGENTS.md)
