# Руководство пользователя lab-server

lab-server принимает измерения от приборов, выполняет граф обработки и обслуживает локальных клиентов.
Графики, Steel REPL и сценарии находятся на стороне lab-plot. Сценарии используют тот же протокол TCP или WebSocket, что и другие клиенты.

[Карта справочника](../README.md#пользователю) · [Приборы и TOML](#файлы-конфигурации-и-приборы) ·
[Первое измерение](#подключение-и-команды) · [Настройка графа](#компоненты-и-ревизии) · [Ошибки и остановка](#sqlite-ошибки-и-завершение)

## Сборка и запуск

Нужны актуальный стабильный Rust с Cargo, Git (для зависимости `thermal-plant-model` по фиксированной
ревизии) и компилятор C для встроенной SQLite. Установка Rust через [rustup](https://rustup.rs/).

**Windows.** Для toolchain MSVC установите Visual Studio Build Tools с компонентами C++ и Windows SDK.

**Linux.** Помимо компилятора C нужен `pkg-config` и библиотека libudev с файлами разработки для
`serialport`. Например, в Arch Linux (в том числе WSL2):

~~~bash
sudo pacman -Syu --needed base-devel git rustup systemd-libs
rustup default stable
~~~

При входе под root в Arch WSL команду `pacman` выполняйте без `sudo`. Если в свежем образе
Arch отсутствует связка ключей pacman, сначала инициализируйте её командами
`pacman-key --init` и `pacman-key --populate archlinux` от root. На Debian/Ubuntu
соответствующие системные пакеты — `build-essential`, `git`, `pkg-config`, `libudev-dev`.
SQLite собирается из исходников, установка её системной библиотеки для сборки не требуется.

При сборке из общего каталога Windows в WSL2 сначала задайте `CARGO_TARGET_DIR` на файловой
системе Linux по [инструкции для Bash](architecture.md#автоматические-проверки).

Из корня репозитория в PowerShell или Bash:

~~~sh
cargo build --locked
cargo build --locked --release
cargo run --locked --release -- --config examples/virtual-plant.toml
~~~

Для запуска уже собранного сервера используйте `.\target\release\lab-server.exe --config examples/virtual-plant.toml`
под Windows или `./target/release/lab-server --config examples/virtual-plant.toml` под Linux, если
не переопределён каталог Cargo. Для debug замените `release` на `debug` в пути.
При стандартном автоматическом монтировании WSL2 диск Windows D: доступен в `/mnt/d`.
Для рабочей базы SQLite рекомендуется файловая система Linux. При общем репозитории укажите
абсолютный путь базы в локальной копии TOML. Git нормализует окончания строк через
`.gitattributes`; для файлов CMD предусмотрен CRLF.

Аргумент `--config` обязателен. Путь с пробелами заключайте в кавычки.
Сервер печатает фактические адреса TCP и включённого WebSocket при запуске. В указанном виртуальном
профиле это порты 7240/7241; после запуска можно [получить измерения](#подключение-и-команды).

| Конфигурация | Назначение |
| --- | --- |
| [virtual-plant-external.toml](../examples/virtual-plant-external.toml) | ThermalPlant, внешний граф EMA/PID, SQLite и аудит |
| [virtual-plant.toml](../examples/virtual-plant.toml) | ThermalPlant и встроенные компоненты |
| [arduino.toml](../examples/arduino.toml) | Физическая Arduino с EMA, PID, записью измерений и аудитом |
| [metakon-readonly.toml](../examples/metakon-readonly.toml) | Первый запуск МЕТАКОН в режиме чтения |
| [rs485-readonly.toml](../examples/rs485-readonly.toml) | Три МЕТАКОН и РРГ-12 на общей RS-485, только чтение |
| [websocket.toml](../examples/websocket.toml) | Проверка обоих транспортов с пустым каталогом |

## Файлы конфигурации и приборы

Минимальный профиль с одним виртуальным прибором и TCP. Сохраните его как `plant.local.toml`
и выполните `cargo run --locked --release -- --config plant.local.toml`. Для этого варианта
доступна [проверка Python](#подключение-и-команды). Граф обработки, WebSocket и запись отключены.

~~~toml
[tcp]
bind = "127.0.0.1:7240"

[[virtual_ports]]
id = "sim"
model = "thermal_plant"

[[devices]]
id = "furnace1"
driver = "virtual"
port = "sim"
[devices.poll_periods_ms]
sample_temperature = 1000
~~~

| Секция или поле | Что задать |
| --- | --- |
| `[tcp]` | Обязательный `bind`, числовой loopback-адрес и порт 0–65535. Порт 0 выбирает ОС |
| `[websocket]` | `enabled`, при включении также `bind`. Проверка `allowed_origins` и формат адреса описаны в [протоколе](protocol.md#websocket) |
| `[[ports]]` | Уникальные `id` и физическое имя `name`. Для приборов на одной линии используйте один порт |
| UART в `[[ports]]` | `baud` и `timeout_ms` положительные, `data_bits` 5–8, `stop_bits` 1 или 2, `parity` одно из `none`, `odd`, `even`, `flow_control` одно из `none`, `software`, `hardware` |
| `[[virtual_ports]]` | `id` из того же пространства имён, `model`, при необходимости `[virtual_ports.options]`. Ровно один прибор на модель |
| `[[devices]]` | Уникальный `id` без `/`, `driver` и `port` со ссылкой на `id` порта. Пустой каталог задаётся через `devices = []` **до** первой секции |
| `[devices.options]` | Настройки физического драйвера. У виртуального прибора задайте параметры в самой модели |
| `[devices.poll_periods_ms]` | Локальные имена сигналов и положительные целые периоды в мс. Пропущенные сигналы сохраняют настройки драйвера. Отключить опрос нулём нельзя |
| `[processing]` | [Встроенный граф или внешний файл](#граф-обработки) |
| `[recording]` | [Измерения и аудит SQLite](audit.md#настройка) |

Имена сравниваются с учётом регистра. Ключ сигнала имеет форму `device_id/local_parameter`,
например `furnace1/sample_temperature`. Неизвестные поля основной схемы отклоняются.

В `[[ports]]` можно указать `bus_silence_ms = 20`. Перед каждым следующим запросом сервер
дожидается остатка интервала от последнего байта, полученного драйвером. Пауза общая для всех
приборов, включая последовательные запросы внутри драйвера. Если кадр ответа отсутствует,
отсчёт начинается после возврата операции отправки. Отсутствующее поле или `0` отключает
дополнительную паузу. Настройки UART общие для всех приборов на этом порту.
[Границы программной проверки RS-485](erstevak-driver.md#совместная-rs-485)

- **Arduino.** Проверьте имя последовательного порта и параметры линии. Шаблон использует 57600 бод и пустые `options`. [Запуск Arduino](#подключение-arduino)
- **МЕТАКОН.** Проверьте последовательный порт, скорость, адрес, канал с отсчётом от нуля, масштаб и единицы.
  Оставьте `write_enabled = false` для проверки чтения. Автоматические тесты используют
  эмулятор. Подключение и поведение прибора требуют отдельной проверки.
  [Драйвер МЕТАКОН](metakon-driver.md) · [Инструкция проверки на физическом приборе](metakon-hardware-test.md).
- **РРГ-12 (`rrg12`).** Укажите `address` в `devices.options` и подтвердите режим РРГ и
  UART. `flow_percent` читается по Modbus RTU и выражен в процентах полной шкалы.
  [Руководство драйвера РРГ-12](rrg12-driver.md)
- **Erstevak MTM9D-KF25 (`erstevak`).** Укажите в `devices.options` целочисленный
  адрес `address`. Драйвер читает `pressure` в mbar. Подтвердите Thyracont V1 на вашей ревизии.
  [Руководство драйвера Erstevak](erstevak-driver.md)
- **ThermalPlant.** В `[[virtual_ports]]` задайте `model = "thermal_plant"` и при необходимости `seed`
  в `[virtual_ports.options]`. Привяжите один прибор с `driver = "virtual"`. Модель выдаёт
  `heater_temperature`, `sample_temperature` и `room_temperature` в °C и принимает целое `power` от 0 до 100%.
  Начальная мощность модели — 0%.

Ошибка конфигурации прерывает запуск. При недоступном физическом порте сервер может запуститься,
сохранив прибор в каталоге. Автоматического переподключения последовательных портов нет. Устраните причину и явно перезапустите сервер.

### Подключение Arduino

Скопируйте [конфигурацию Arduino](../examples/arduino.toml) в `arduino.local.toml` в корне проекта.
В копии настройте имя [последовательного порта](#последовательные-порты) и UART.
Команда запуска одинакова для PowerShell и Bash:

~~~sh
cargo run --locked --release -- --config arduino.local.toml
~~~

Под Windows доступны также `.\start-arduino.ps1 -Config arduino.local.toml` и
`start-arduino.cmd -Config arduino.local.toml` (для CMD нужен PowerShell 7, `pwsh`).
Без аргументов они используют исходный профиль с `COM3`.

В профиле TCP слушает `127.0.0.1:7240`, измерения и аудит записываются в `arduino.sqlite3`
в текущем рабочем каталоге. При запуске через Windows-скрипт это корень lab-server.

До управления проверьте `describe` и реальные измерения. Для работы через графический клиент
см. [инструкции lab-plot](https://github.com/alexandervolkov1/lab-plot).
Действия [Arduino Designer](protocol.md#arduino-designer) зависят от прошивки.

### Граф обработки

Граф Processing можно объявить в `[[processing.components]]` либо вынести в отдельный файл.

~~~toml
[processing]
file = "experiments/thermal-loop.toml"
~~~

Относительный путь отсчитывается от каталога основного TOML. Абсолютный путь тоже допустим.
Внешний файл содержит `schema_version = 1` и массив `[[components]]`, а привязку задаёт `[components.binding]`.
Пример с обоими компонентами есть в [thermal-loop.toml](../examples/experiments/thermal-loop.toml).
Сочетание `file` и встроенных компонентов отклоняется. Для эксперимента, который вы будете сохранять,
скопируйте основной TOML вместе с подкаталогом `experiments` в рабочий каталог опыта.

## Последовательные порты

Формат TOML общий для обеих ОС. Замените `name` в `[[ports]]` на имя порта своей системы,
а остальные параметры сверяйте с прибором. Например, `name = "COM3"` под Windows или
`name = "/dev/ttyACM0"` под Linux. Несколько приборов на одной линии должны ссылаться на один `id`
порта. Не задавайте один физический порт под разными именами или символьными ссылками.

Под Linux USB-UART/RS-485 обычно появляется как `/dev/ttyUSB0`, Arduino с CDC ACM — как
`/dev/ttyACM0`, встроенный UART — как `/dev/ttyS0`. Найдите своё устройство:

~~~bash
ls -l /dev/ttyUSB* /dev/ttyACM* /dev/ttyS* /dev/serial/by-id/ 2>/dev/null
id
~~~

Если есть ссылка `/dev/serial/by-id/...`, её можно использовать в `name` для стабильного выбора
устройства при изменении номера tty. Проверьте владельца, группу и права конкретного файла `/dev`.
В Arch типичная группа последовательных портов — `uucp`, в Debian/Ubuntu — `dialout`.
Добавьте своего обычного пользователя в фактическую группу устройства, например в Arch:

~~~bash
sudo usermod -aG uucp "$USER"
~~~

После изменения группы войдите в систему заново и проверьте `id`. Закройте другие программы,
использующие порт. После запуска проверьте `server_status` и stderr, а затем получение измерений.
Состояние `available` означает, что worker работает, и само по себе не подтверждает связь с прибором.

### USB в WSL2

Порт `COM3` из Windows не является Linux-портом WSL2. Для USB-прибора или USB-адаптера
используйте [usbipd-win](https://learn.microsoft.com/windows/wsl/connect-usb) версии 5 или новее.
Откройте сеанс WSL2, установите usbipd-win на Windows и найдите BUSID нужного устройства:

~~~powershell
usbipd list
# Пример BUSID 4-4. Следующая команда требует прав администратора.
usbipd bind --busid 4-4
# Можно выполнить из обычного PowerShell, пока WSL2 запущен.
usbipd attach --wsl --busid 4-4
~~~

В WSL2 проверьте `lsusb` (в Arch пакет `usbutils`) и появление Linux-порта по командам выше.
Потребуются поддерживаемый ядром драйвер USB-UART и доступ к файлу устройства. Если USB виден,
а tty отсутствует, проверьте `dmesg` и поддержку конкретного адаптера ядром WSL2.
Во время подключения через USB/IP устройство недоступно Windows. После завершения работы
сервера освободите устройство в PowerShell (`usbipd detach --busid 4-4`).
После отключения USB или остановки WSL потребуется повторное подключение. Запускайте сервер и клиент
в одной ОС для проверки loopback-соединения. Обмен с физическим USB-устройством через WSL2
остаётся стендовой проверкой.

## Подключение и команды

TCP использует UTF-8 NDJSON. Отправляйте один JSON-объект на строку с LF, допускается CRLF.
Для WebSocket включите `[websocket]` с `enabled = true` и `bind`. Подключайтесь к
`ws://127.0.0.1:7241/application/v1` с подпротоколом `lab-server.application.v1`.
Передавайте один JSON на текстовое сообщение. Лимит входного сообщения — 16 КиБ.
Оба транспорта слушают только числовые loopback-адреса и работают без клиентской авторизации и TLS.
Если клиент передаёт `Origin`, он должен совпасть с записью `allowed_origins`. `Origin` не удостоверяет клиента.

С запущенным `examples/virtual-plant.toml` откройте второй терминал. Следующий небольшой
скрипт Python 3 (стандартная библиотека) одинаков для Windows и Linux. Сохраните его как
`check_measurement.py` и запустите `python check_measurement.py` (`python3` при необходимости).
Он отправляет `hello`, оформляет подписку и получает первое новое измерение.

~~~python
import json
import socket

with socket.create_connection(("127.0.0.1", 7240), timeout=5) as conn:
    with conn.makefile("r", encoding="utf-8") as reader:
        for request in (
            {"id": 1, "op": "hello"},
            {"id": 2, "op": "subscribe", "keys": ["furnace1/sample_temperature"]},
        ):
            conn.sendall((json.dumps(request) + "\n").encode("utf-8"))
            reply = json.loads(reader.readline())
            assert reply["id"] == request["id"] and reply["status"] == "ok", reply
            print(reply)
        sample = json.loads(reader.readline())
        assert sample["event"] == "measurement" and sample["status"] == "ok", sample
        assert sample["key"] == "furnace1/sample_temperature", sample
        print(sample)
~~~

Для аналогичной проверки WebSocket используйте [пример клиента](protocol.md#websocket).

Каждый запрос содержит `op` и положительный целый `id` в диапазоне `u64`. ID строго растут в рамках соединения.
Сопоставляйте ответы по `id`. События подписок приходят отдельно без `id`.

Получите каталог параметров и действий через `describe`, состояние сервера через `server_status`.
Список операций с форматами запросов и результатов приведён в [протоколе v1](protocol.md#команды).

`get` периодического сигнала читает кеш. Для сигнала без опроса сервер запрашивает прибор.
На подписку доступны опрашиваемые сигналы и опубликованные выходы Processing. После ACK поступают новые
наблюдения. `completed_at_unix_ms` — время завершения измерения, в миллисекундах Unix.

Перед записью сверьте `writable`, `type`, `min` и `max` через `describe` и соблюдайте
[правила передачи значений](protocol.md#каталог-и-значения). ACK подтверждает успешное
завершение транзакции по контракту драйвера.
Физический эффект отдельно проверяет оператор. Используйте `invoke_action` только для действий из каталога,
с учётом последствий для прибора. [Полный протокол](protocol.md) · [Диагностика](server-status.md)

## Компоненты и ревизии

Для управления графом передавайте `op = "components"` и объект `command` с полем `action`.
Операции и поля конфигурации описаны в [API компонентов](processing-api.md).
Успешная мутация возвращает снимок с новой `revision`. Используйте её для следующего
`expected_revision`. Если клиент получил `revision_conflict` или ревизии страниц различаются,
перечитайте `list` и проверьте, применима ли правка. Save использует текущую ревизию без её увеличения.

Запустите сервер с локальной копией `examples/virtual-plant-external.toml` и каталога `experiments`.
Свежий граф начинает с `revision = 3`. После запуска запросы можно отправить в таком порядке.

~~~json
{"id":10,"op":"components","command":{"action":"list"}}
{"id":11,"op":"components","command":{"action":"create","configuration":{"name":"smooth2","type_id":"ema","inputs":{"input":"furnace1/sample_temperature"},"parameters":{"tau":2.0},"max_age_ms":5000},"expected_revision":3}}
{"id":12,"op":"components","command":{"action":"parameter_set","name":"loop","parameter":"setpoint","value":45.0,"expected_revision":4}}
{"id":13,"op":"components","command":{"action":"save"}}
~~~

После успеха ожидайте `{"id":13,"status":"ok","data":{"revision":5}}`.
Save заменяет внешний файл, сохраняет граф, параметры и привязки. Режим Auto и историю вычислений
он не сохраняет. Для встроенной конфигурации возвращается `no_experiment_file`. Сервер не отслеживает
автоматически правки файла, внесённые другим процессом. [Полный API компонентов](processing-api.md)

### EMA, PID и выходы

EMA в Running сглаживает вход с постоянной времени `tau` в секундах. Выход примера — `processing/smooth/value`.
PID в Shadow рассчитывает предложение `processing/loop/output`, сохраняя выход Manual. Уставка
видна как `processing/loop/setpoint` в единицах входа. Сервер проверяет параметры и зависимости
графа при запуске и при изменениях конфигурации.

Auto включайте явным `state` только при готовом свежем входе и проверенной привязке к числовому
`writable`-выходу. Для пробы пользуйтесь ThermalPlant. В Auto данный выход принадлежит контроллеру,
и ручной `set` получает `output_owned`. В Auto можно менять параметры с политикой `live`
из `types`. Для PID это setpoint, kp, ki и kd. Новые значения используются при следующем
вычислении, а ранее поставленная запись может выполниться со старым значением.
Для изменения входов, `max_age_ms` или параметров `requires_manual` сначала верните
контроллер в Shadow.
При Fault выясните причину, верните PID в Shadow и дождитесь свежего входа перед возможным Auto.
Shadow, освобождение выхода и остановка сервера не гарантируют нулевой физической мощности.

После Save с ревизией 5 дождитесь свежего входа. На ThermalPlant отправьте запрос 14.
Убедитесь, что ответ успешен и ревизия равна 6. Затем отправьте запрос 15 для остановки PID.

~~~json
{"id":14,"op":"components","command":{"action":"state","name":"loop","state":"auto","expected_revision":5}}
{"id":15,"op":"components","command":{"action":"state","name":"loop","state":"stopped","expected_revision":6}}
~~~

## SQLite, ошибки и завершение

При [включённой записи](audit.md#настройка) каждый запуск создаёт сеанс. Таблица `measurements` хранит исходные и производные измерения,
`audit_events` — команды и результаты, включая Save. Для проверки состояния записи и счётчиков потерь используйте
`server_status`, а после остановки проверьте итоговые сообщения Recorder. [Проверить запись](audit.md#проверка-записи) · [Примеры SQL для аудита](audit.md#примеры-просмотра)

| Ответ | Что проверить |
| --- | --- |
| `no_data` | Дождитесь первого успешного опроса или вычисления |
| `unknown_key`, `not_subscribable` | Проверьте ключ, каталог и период опроса |
| `runtime_unavailable` | Посмотрите состояние порта в `server_status` и stderr |
| `runtime_busy`, `too_many_pending` | Уменьшите нагрузку и дождитесь ответов на уже принятые запросы |
| `runtime_timeout` | Для `set` и `invoke_action` исполнение не началось в отведённый срок |
| `outcome_unknown` | Исход записи или действия неизвестен. Проверьте фактическое состояние и не повторяйте автоматически |
| `observation_data_lost`, `observation_stream_closed` | Откройте новое соединение и подпишитесь заново. Потерянные измерения не восстанавливаются |
| `revision_conflict`, `experiment_write_failed` | Перечитайте снимок или проверьте возможность записи внешнего файла |

Перед остановкой приведите реальную установку в безопасное состояние по её штатной процедуре.
Сервер не выполняет автоматическую запись безопасной мощности. Нажмите `Ctrl+C` в консоли
и дождитесь выхода процесса и закрытия SQLite. При включённой записи проверьте итог и признак
`incomplete`. При следующем запуске PID создаётся в Shadow, выход остаётся Manual.
