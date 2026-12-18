# Как расширить lab-server

[Разработчику](../README.md#разработчику) · [Устройство порта](architecture.md#portworker) ·
[Граф обработки](processing-architecture.md) · [Проверки](architecture.md#автоматические-проверки)

| Что нужно добавить | Интерфейс | Где подключить в составе сервера |
| --- | --- | --- |
| [Прибор с собственным протоколом](#драйвер) | `Driver` | [startup::create_driver](../src/startup.rs) |
| [Источник в памяти](#виртуальная-модель) | `VirtualModel` | [virtual_device::create_model](../src/virtual_device.rs) |
| [Производный сигнал](#фильтр) | `ComponentFactory` и `Component`, `Kind::Filter` | [processing::builtins](../src/processing.rs) |
| [Регулятор](#контроллер) | Те же интерфейсы, `Kind::Controller` и `proposal` | [processing::builtins](../src/processing.rs) |

Имена ниже учебные. Фабрики входят в сборку. Добавление имени в TOML само по себе
их не регистрирует. В lab-plot новые ключи доступны через `lab/describe`,
типы компонентов через `lab/component-types`.

## Как запустить примеры

1. В отдельной рабочей копии создайте `tests/extension_demo.rs`. Скопируйте в него
   **все пять блоков Rust** по порядку. Первый содержит общие импорты.
2. Задайте [каталог сборки](architecture.md#автоматические-проверки).
   Из корня lab-server выполните `cargo test --locked --test extension_demo`.
3. Ожидаются три успешных теста. Последний проверяет фильтр и контроллер вместе.
   Сокеты и последовательные порты не открываются. Регистрация в штатных фабриках
   для этого запуска не нужна.

## Драйвер

Учебный прибор отвечает на байт `R` ровно двумя байтами — `R` и значением 0…255.
Каталог содержит локальное имя `level`. Префикс прибора добавит сервер.
В тесте `Wire` проверяет сам запрос и подставляет ответ.

```rust
use lab_server::driver::{DeviceIo, Driver, DriverError, PortState};
use lab_server::model::{Observation, ParameterDescription, SourceMetadata, Spec, Value};
use lab_server::processing::*;
use lab_server::virtual_device::{VirtualDeviceIo, VirtualDriver, VirtualModel};
use std::io::{self, BufRead, Cursor, Read};
use std::time::{Duration, Instant, SystemTime};

struct Meter;

impl Driver for Meter {
    fn parameters(&self) -> Vec<ParameterDescription> {
        vec![ParameterDescription {
            id: "level".into(), unit: "count".into(), writable: false,
            spec: Spec::Integer { min: 0, max: 255 },
            default_poll_period: Some(Duration::from_secs(1)),
        }]
    }

    fn read(&mut self, key: &str, io: &mut dyn DeviceIo) -> Result<Value, DriverError> {
        if key != "level" {
            return Err(DriverError::new("unknown key", PortState::Synchronized));
        }
        io.send(b"R")?;
        let mut frame = [0; 2];
        io.read_exact(&mut frame)?;
        if frame[0] != b'R' {
            return Err(DriverError::new("unexpected reply", PortState::Desynchronized));
        }
        Ok(Value::Integer(i64::from(frame[1])))
    }

    fn write(&mut self, _: &str, _: &Value, _: &mut dyn DeviceIo) -> Result<(), DriverError> {
        Err(DriverError::new("read only", PortState::Synchronized))
    }
}

struct Wire(Cursor<[u8; 2]>);
impl Read for Wire {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> { self.0.read(buf) }
}
impl BufRead for Wire {
    fn fill_buf(&mut self) -> io::Result<&[u8]> { self.0.fill_buf() }
    fn consume(&mut self, n: usize) { self.0.consume(n) }
}
impl DeviceIo for Wire {
    fn send(&mut self, request: &[u8]) -> io::Result<()> {
        assert_eq!(request, b"R");
        Ok(())
    }
}

#[test]
fn meter_frames() {
    let mut wire = Wire(Cursor::new([b'R', 42]));
    assert_eq!(Meter.read("level", &mut wire).unwrap(), Value::Integer(42));
    let mut bad = Wire(Cursor::new([b'X', 42]));
    let error = Meter.read("level", &mut bad).unwrap_err();
    assert_eq!(error.port_state, PortState::Desynchronized);
}
```

1. Вынесите реализацию в `src/driver/meter.rs`, объявите модуль в [driver.rs](../src/driver.rs).
   Сделайте тип видимым из startup. Реальный драйвер проверяет полный кадр, адрес,
   длину и контрольную сумму согласно протоколу. На общей шине используйте переданный `DeviceIo`.
2. В `create_driver` разберите `device.options` до I/O. Для `"meter"` отклоните
   непустые настройки и верните `Ok(DriverSetup { driver: Box::new(Meter), post_open_delay: Duration::ZERO })`.
   Подключите прибор через `[[devices]]` с `driver = "meter"` и существующим физическим `port`.
3. Через `startup::start_with` проверьте `describe`, подписку, обрыв и таймаут.
   Возвращайте `Synchronized` только при доказанной границе транзакции.
   [Ошибки порта](architecture.md#portworker) · [Тесты общей шины](../tests/rs485_drivers.rs) ·
   [Готовый обмен Modbus RTU](rrg12-driver.md#rust-api-drivermodbus_rtu)

## Виртуальная модель

У счётчика шаг 100 мс. Часы в тесте показывают 350 мс от начала моделирования.
До чтения транспорт выполняет три полных шага. Повторное чтение в тот же момент
не продвигает модель.

```rust
struct Counter(i64);

impl VirtualModel for Counter {
    fn parameters(&self) -> Vec<ParameterDescription> {
        vec![ParameterDescription {
            id: "ticks".into(), unit: "count".into(), writable: false,
            spec: Spec::Integer { min: 0, max: i64::MAX },
            default_poll_period: Some(Duration::from_secs(1)),
        }]
    }
    fn read(&self, key: &str) -> Result<Value, String> {
        if key != "ticks" { return Err("unknown key".into()); }
        Ok(Value::Integer(self.0))
    }
    fn write(&mut self, _: &str, _: Value) -> Result<(), String> {
        Err("read only".into())
    }
    fn step_period(&self) -> Duration { Duration::from_millis(100) }
    fn advance(&mut self, steps: u32) { self.0 = self.0.saturating_add(i64::from(steps)); }
}

#[test]
fn model_clock() {
    let model = Counter(0);
    let mut driver = VirtualDriver::new(&model);
    let mut io = VirtualDeviceIo::with_clock(Box::new(model), || Duration::from_millis(350)).unwrap();
    for _ in 0..2 {
        assert_eq!(driver.read("ticks", &mut io).unwrap(), Value::Integer(3));
    }
}
```

1. Подключите модуль рядом с [thermal_plant.rs](../src/virtual_device/thermal_plant.rs).
   В `create_model` обработайте `"counter"`, проверьте `options` и верните `Ok(Box::new(Counter(0)))`.
   Шаг должен быть положительным. Если надо наверстать более 600 шагов за транзакцию,
   транспорт останавливает источник.
2. В [минимальном TOML](user-guide.md#файлы-конфигурации-и-приборы) замените `model` на `"counter"`,
   `devices.id` на `"clock"` и `sample_temperature` на `ticks`. Сохраните `driver = "virtual"`.
3. Проверьте подписку на `clock/ticks`. Для изменяемой модели проверьте, что завершённые
   шаги используют прежние входы до применения записи. [Тесты транспорта](../src/virtual_device/tests.rs)

## Фильтр

`mean2` публикует среднее двух последних отсчётов. После сброса первый отсчёт
проходит без усреднения. `unit: None` наследует единицу входа.
`reconfigure` готовит замену без изменения действующего экземпляра.

```rust
struct MeanFactory;
#[derive(Clone)]
struct Mean(Option<f64>);

impl ComponentFactory for MeanFactory {
    fn describe(&self) -> TypeDescription {
        TypeDescription {
            type_id: "mean2".into(), kind: Kind::Filter,
            inputs: vec!["input".into()],
            outputs: vec![Output { name: "value".into(), unit: None }],
            parameters: vec![], proposal: None,
        }
    }
    fn create(&self, _: &Parameters) -> Result<Box<dyn Component>, String> {
        Ok(Box::new(Mean(None)))
    }
}
impl Component for Mean {
    fn process(&mut self, inputs: &Inputs) -> Result<Calculation, String> {
        let x = number(inputs, "input")?;
        let y = self.0.map_or(x, |old| old.midpoint(x));
        self.0 = Some(x);
        Ok([("value".into(), y)].into())
    }
    fn reset(&mut self) { self.0 = None; }
    fn reconfigure(&self, _: &Parameters) -> Result<Box<dyn Component>, String> {
        Ok(Box::new(self.clone()))
    }
}
```

## Контроллер

`relay` выдаёт 100 при температуре ниже порога и 0 в остальных случаях.
Это учебное правило без гистерезиса. Параметр `threshold` получает политику
`requires_manual` по умолчанию. Выход `power` указан в `proposal`. В Shadow значение
публикуется, а предложения на запись нет.

```rust
struct RelayFactory;
struct Relay(f64);

impl ComponentFactory for RelayFactory {
    fn describe(&self) -> TypeDescription {
        TypeDescription {
            type_id: "relay".into(), kind: Kind::Controller,
            inputs: vec!["input".into()],
            outputs: vec![Output { name: "power".into(), unit: Some("%".into()) }],
            parameters: vec![float_parameter("threshold", 25.0, 0.0, 100.0, "degC")],
            proposal: Some("power".into()),
        }
    }
    fn create(&self, p: &Parameters) -> Result<Box<dyn Component>, String> {
        let threshold = p.get("threshold").and_then(|v| v.as_f64()).ok_or("threshold")?;
        Ok(Box::new(Relay(threshold)))
    }
}
impl Component for Relay {
    fn process(&mut self, inputs: &Inputs) -> Result<Calculation, String> {
        let power = if number(inputs, "input")? < self.0 { 100.0 } else { 0.0 };
        Ok([("power".into(), power)].into())
    }
    fn reset(&mut self) {}
    fn reconfigure(&self, p: &Parameters) -> Result<Box<dyn Component>, String> {
        RelayFactory.create(p)
    }
}
```

## Регистрация и проверка графа

Тест передаёт 20 и 30 °C. На втором шаге среднее достигает порога ровно при 25 °C.
Проверяются оба значения и отсутствие команд в Shadow.

```rust
#[test]
fn shadow_graph() {
    let mut types = builtins();
    types.register(MeanFactory).unwrap();
    types.register(RelayFactory).unwrap();
    let raw = ParameterDescription {
        id: "sim/temp".into(), unit: "degC".into(), writable: false,
        spec: Spec::Float { min: 0.0, max: 100.0 },
        default_poll_period: Some(Duration::from_secs(1)),
    };
    let mut graph = Engine::new(types, [(raw.id.clone(), raw)].into());
    for (name, kind, key) in [("avg", "mean2", "sim/temp"), ("ctl", "relay", "processing/avg/value")] {
        graph.create(Configuration {
            name: name.into(), type_id: kind.into(),
            inputs: [("input".into(), key.into())].into(),
            parameters: Parameters::new(), max_age_ms: 5000,
        }, graph.revision).unwrap();
    }
    let start = Instant::now();
    for (n, temp, mean, power) in [(1, 20.0, 20.0, 100.0), (2, 30.0, 25.0, 0.0)] {
        let elapsed = Duration::from_secs(n);
        let at = start + elapsed;
        let values = graph.process("sim/temp".into(), Observation {
            source: "temp".into(), unit: "degC".into(), reading: Ok(Value::Float(temp)),
            completed_at: SystemTime::UNIX_EPOCH + elapsed,
            metadata: Some(SourceMetadata {
                source_instance: 1, sequence: n, generation: 0, acquired_at: at, elapsed,
            }),
        }, at);
        assert_eq!(values.len(), 2);
        assert_eq!(values[0].observation.reading, Ok(Value::Float(mean)));
        assert_eq!(values[1].key, "processing/ctl/power");
        assert_eq!(values[1].observation.reading, Ok(Value::Float(power)));
        assert!(values[1].proposal.is_none());
        assert_eq!(graph.state("ctl").unwrap().0, State::Shadow);
    }
}
```

1. Для поставки добавьте модули в `src/processing/`. Объявите их в `processing.rs`
   и зарегистрируйте фабрики в `builtins()` по образцу EMA и PID. Проверяйте зависимые
   ограничения и при создании, и при перенастройке.
2. Проверьте `components/types`. В [профиле печи](../examples/virtual-plant.toml)
   для пробы замените оба блока `[[processing.components]]` следующими. Пример
   требует сборки с зарегистрированными фабриками.

```toml
[[processing.components]]
name = "avg"
type_id = "mean2"
inputs = { input = "furnace1/sample_temperature" }
max_age_ms = 5000

[[processing.components]]
name = "ctl"
type_id = "relay"
inputs = { input = "processing/avg/value" }
parameters = { threshold = 25.0 }
max_age_ms = 5000
```

3. Подпишитесь на `processing/avg/value` и `processing/ctl/power`. Проверяйте
   соответствие единиц при выборе входа. Граф проверяет числовой тип, смысл
   физической величины задаёт автор эксперимента.
4. Отдельно испытайте ошибочный и просроченный вход, сброс истории, замену параметров,
   потерю источника и отказ записи. `process` возвращает ровно объявленные конечные
   числовые выходы, без I/O. Для проверки Auto на виртуальной печи используйте
   [привязку и смену состояния через сервис](processing-api.md#управление-выходами).
   За владение и допуск отвечает [Managed worker](managed-ports.md).
   [Тесты графа](../tests/processing.rs) · [Тесты сервиса](../tests/processing_service.rs)
