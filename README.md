# am43blind — мост AM43 BLE → MQTT

Асинхронный мост для рулонных штор/приводов **AM43** (BLE, сервис `fe50`, характеристика
`fe51`) в **MQTT** с автообнаружением в Home Assistant. Работает на `asyncio` + `bleak`,
рассчитан на постоянную работу под `systemd`.

Написан для домашнего роутера/панели (Raspberry Pi), где на одном BLE-адаптере живёт
несколько сервисов, поэтому доступ к адаптеру сериализован общим локом.

## Состав

| Файл | Назначение |
|------|------------|
| `am43.py` | Драйвер привода `AM43Blind`: подключение по `bleak`, сборка кадров (`0x9a`+id+len+data+xor), разбор уведомлений (позиция `0xa7`, батарея `0xa2`, свет `0xaa`), ретраи/таймауты, общий `_adapter_lock`. |
| `am43blind.py` | Служба-мост: MQTT (gmqtt) с LWT/availability, HA discovery, циклы опроса, приём команд. |
| `settings.conf` | Конфиг (НЕ в git — содержит MAC-адреса). См. пример ниже. |

## Архитектура опроса

- **poll_loop** — позиция и батарея каждые `POLL_INTERVAL` (120 с) через лёгкий `getStatus()`
  (без команды света `0xaa`). Устаревшие значения не публикуются: если позиция не пришла —
  опрос считается неуспешным, растёт счётчик отказов.
- **light_loop** — освещённость через `getLight()`, **только если у устройства включён
  `read_light`** (см. ниже). Свет читается лишь когда привод простоял ≥ `LIGHT_SETTLE` (300 с),
  чтобы привязанный к ходу мотора отсчёт АЦП не уходил наружу и не замыкал петлю в солнечных
  автоматиках. Если `read_light` не включён ни у кого — цикл не запускается вовсе.
- **Отказоустойчивость**: MQTT Last-Will (`<topic>/availability` → `offline`), per-device
  `asyncio.Lock`, при `MAX_CONSEC_FAILURES` отказах подряд — чистый выход (код 1) на рестарт
  службой.

## Параметр `read_light`

Чтение и публикация яркости включаются **только** явным флагом `"read_light": true` у
конкретного устройства в `settings.conf` (по умолчанию выключено). При выключенном свете:
команда `0xaa` не отправляется, стартовый опрос идёт `getStatus()` (без света), `light_loop`
не запускается, а discovery-сенсор света снимается пустым retained-payload (сущность в HA
удаляется). Причина: встроенный в AM43 датчик света грубый; точную освещённость даёт
отдельный датчик.

## MQTT-топики (на устройство, база — `topic` + MAC из конфига)

| Топик | Направление | Payload |
|-------|-------------|---------|
| `<base>/position` | из моста | 0–100 (%) |
| `<base>/battery` | из моста | 0–100 (%) |
| `<base>/light` | из моста | 0–100 (%), только при `read_light` |
| `<base>/set_position` | в мост | 0–100 |
| `<base>/set` | в мост | `OPEN` / `CLOSE` |
| `<BRIDGE_ID>/availability` | из моста | `online` / `offline` (LWT) |

HA discovery публикуется в `homeassistant/cover/<uid>/config` и (при `read_light`)
`homeassistant/sensor/<uid>_light/config`.

## Конфиг `settings.conf` (пример)

```json
{
  "mqtt_host": "192.168.0.1",
  "devices": {
    "AA:BB:CC:DD:EE:01": {
      "name": "Living room",
      "direction": "clockwise",
      "topic": "home/covers/",
      "read_light": false
    }
  }
}
```

- `direction` — `clockwise` или иное (инвертирует отсчёт позиции).
- `topic` — префикс; фактическая база топиков = `topic` + MAC.
- `read_light` — включить чтение/публикацию яркости (по умолчанию `false`).
- опционально `log_file` — путь к логу (по умолчанию `am43cover.log`).

## Запуск

```bash
python3 -m venv .            # окружение прямо в каталоге
./bin/pip install bleak bleak-retry-connector gmqtt uvloop
./bin/python am43blind.py -c settings.conf
```

Тюнинг интервалов/ретраев — константы в начале `am43blind.py`
(`POLL_INTERVAL`, `LIGHT_SETTLE`, `MOTOR_DELAY`, `MAX_CONSEC_FAILURES` и др.).

### systemd (пример)

```ini
[Unit]
Description=am43 blinds
After=network-online.target bluetooth.target

[Service]
WorkingDirectory=/home/pi/venv/am43/
ExecStart=/home/pi/venv/am43/bin/python /home/pi/venv/am43/am43blind.py -c /home/pi/venv/am43/settings.conf
Restart=always
RestartSec=15

[Install]
WantedBy=multi-user.target
```
