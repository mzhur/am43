# =============================================================================
#  AM43 BLE blind -> MQTT bridge (исправленная версия, v2)
#
#  Архитектура опроса:
#   * poll_loop  — позиция/батарея. Лёгкий запрос getStatus() (без команды
#                  света 0xaa). Публикует только реально обновлённые поля и
#                  считает опрос неуспешным, если позиция не пришла (stale не
#                  публикуется). position == 0 — валидная закрытая штора.
#   * light_loop — освещённость отдельным циклом через getLight(). Читает и
#                  публикует свет ТОЛЬКО когда привод простоял >= LIGHT_SETTLE,
#                  поэтому отсчёт АЦП, привязанный к ходу мотора, наружу не идёт
#                  и не замыкает петлю в солнечных автоматиках HA.
#
#  Прочее: MQTT LWT/availability, per-device asyncio.Lock, безопасный разбор
#  payload. Стойкий отказ BLE завершает мост для перезапуска systemd.
#  Повторный отказ BLE вскоре после такого перезапуска перезагружает панель.
# =============================================================================

import asyncio, logging, signal, json, argparse, sys, uvloop, time
from gmqtt import Client as MQTTClient, Message
from am43 import AM43Blind
from datetime import datetime
from pathlib import Path
import subprocess

LOG_LEVEL = logging.INFO
exit_status = 0
ble_failed = False

# --- настраиваемые параметры -------------------------------------------------
MOTOR_DELAY         = 40    # сек ожидания завершения хода мотора перед чтением
COMMAND_RETRIES     = 3     # попыток BLE-подключения на команду
POLL_RETRIES        = 3     # попыток BLE-подключения на опрос
POLL_INTERVAL       = 120   # сек между циклами опроса позиции/батареи
LIGHT_POLL_INTERVAL = 120   # сек между циклами опроса света
LIGHT_SETTLE        = 300   # сек тишины привода, прежде чем читать/публиковать свет
MAX_CONSEC_FAILURES = 10    # подряд отказов на устройство -> выход на рестарт
BLE_REBOOT_WINDOW = 70 * 60  # сек после перезапуска из-за отказа BLE
BLE_RESTART_MARKER = Path("/run/am43blind-ble-restart")
# -----------------------------------------------------------------------------


def createParser():
    parser = argparse.ArgumentParser()
    parser.add_argument('-c', '--config', default='settings.conf')
    return parser


parser = createParser()

with open(parser.parse_args().config, encoding="utf-8") as f:
    CONFIG = json.load(f)

if CONFIG.get('mqtt_host') is None:
    sys.exit("В конфигурационном файле не обнаружен адрес MQTT сервера")

asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

f_name = CONFIG.get('log_file') or "am43cover.log"
try:
    logging.basicConfig(filename=f_name, filemode='a', level=LOG_LEVEL, encoding='utf-8')
except Exception:
    with open(f_name, 'w') as f:
        f.write(f_name)
    logging.basicConfig(filename=f_name, filemode='a', level=LOG_LEVEL, encoding='utf-8')
log = logging.getLogger()

STOP = asyncio.Event()


def ask_exit(*args):
    log.info(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Start exiting by user request\n")
    STOP.set()


def err_exit(*args):
    global exit_status
    exit_status = 1
    ask_exit()


# --- MQTT с Last-Will: при падении моста брокер сам опубликует "offline" -------
BRIDGE_ID = "am43blindserver"
AVAILABILITY_TOPIC = f"{BRIDGE_ID}/availability"
PAYLOAD_ONLINE = "online"
PAYLOAD_OFFLINE = "offline"

_will = Message(AVAILABILITY_TOPIC, PAYLOAD_OFFLINE, qos=1, retain=True)
mqtt = MQTTClient(BRIDGE_ID, will_message=_will)

AM43_COVERS = {}          # mac -> AM43Blind
LOCKS = {}                # mac -> asyncio.Lock (сериализация доступа к BLE на устройство)
PENDING_TARGETS = {}      # mac -> последняя ожидающая команда движения
STOP_REQUESTS = {}        # mac -> asyncio.Event запроса остановки привода
ACTIVE_COMMANDS = set()   # приводы, для которых уже запущена обработка команд
last_move = {}            # mac -> time.monotonic() последней команды движения
READ_LIGHT = {}           # mac -> bool: читать/публиковать яркость (по умолчанию False)


def with_availability(config_json: str) -> str:
    """Добавляет availability-топик в discovery-конфиг, чтобы HA понимал офлайн."""
    cfg = json.loads(config_json)
    cfg['availability_topic'] = AVAILABILITY_TOPIC
    cfg['payload_available'] = PAYLOAD_ONLINE
    cfg['payload_not_available'] = PAYLOAD_OFFLINE
    return json.dumps(cfg)


def publish_position_battery(cover, refreshed=None):
    """Публикует позицию и батарею. Если передан refreshed (set обновлённых
    полей), батарея публикуется только когда реально обновилась."""
    if cover.position is not None:
        mqtt.publish(cover.topic + '/position', int(cover.position), qos=1, retain=True)
    if cover.battery is not None and (refreshed is None or 'battery' in refreshed):
        mqtt.publish(cover.topic + '/battery', int(cover.battery), qos=1, retain=True)


def publish_light(cover):
    if cover.light is not None:
        mqtt.publish(cover.topic + '/light', int(cover.light), qos=1, retain=True)


async def _execute_cover_command(cover, mac, target):
    stopping = target is None
    action = 'STOP' if stopping else f'target={target}'
    try:
        if stopping:
            success = await cover.stop(max_attempts=COMMAND_RETRIES)
        else:
            success = await cover.setPosition(target, max_attempts=COMMAND_RETRIES)
    except ConnectionError as e:
        log.error(f'Cannot connect to {mac} for {action} after {COMMAND_RETRIES} attempts: {e}')
        return
    if not success:
        log.warning(f'Command write failed for {mac} ({action})')
        return

    last_move[mac] = time.monotonic()
    if stopping:
        log.info(f'STOP sent to {mac}')
    else:
        log.info(f'Command sent to {mac} ({action}), waiting {MOTOR_DELAY}s for motor')
        try:
            await asyncio.wait_for(STOP_REQUESTS[mac].wait(), timeout=MOTOR_DELAY)
        except asyncio.TimeoutError:
            pass
        if STOP_REQUESTS[mac].is_set():
            return

    try:
        refreshed = await cover.getStatus(max_attempts=COMMAND_RETRIES)
    except ConnectionError:
        log.warning(f'Could not read status after command for {mac} ({action})')
        return
    if stopping and 'position' not in refreshed:
        log.warning(f'Position not refreshed after STOP for {mac}')
        return
    publish_position_battery(cover, refreshed)
    log.info(f'{mac}: position={cover.position}, battery={cover.battery}, refreshed={sorted(refreshed)}')


async def _submit_cover_command(cover, mac, target):
    stop_requested = STOP_REQUESTS[mac]
    if target is None:
        PENDING_TARGETS.pop(mac, None)
        stop_requested.set()
    else:
        PENDING_TARGETS[mac] = target

    if mac in ACTIVE_COMMANDS:
        return

    ACTIVE_COMMANDS.add(mac)
    try:
        while not STOP.is_set() and (stop_requested.is_set() or mac in PENDING_TARGETS):
            async with LOCKS[mac]:
                if STOP.is_set():
                    break
                if not stop_requested.is_set():
                    target = PENDING_TARGETS.pop(mac)
                    await _execute_cover_command(cover, mac, target)
                # Остановка, прервавшая ожидание мотора, выполняется до передачи блокировки опросу.
                if stop_requested.is_set() and not STOP.is_set():
                    stop_requested.clear()
                    await _execute_cover_command(cover, mac, None)
    finally:
        PENDING_TARGETS.pop(mac, None)
        stop_requested.clear()
        ACTIVE_COMMANDS.remove(mac)


async def on_message(client, topic, payload, qos, properties):
    text = payload.decode('utf-8', errors='ignore') if isinstance(payload, (bytes, bytearray)) else str(payload)
    log.info(f'[RECV] TOPIC: {topic} PAYLOAD: {text!r} QOS: {qos}')
    # Снимок словаря: init_loop может ещё добавлять устройства, а во время
    # await внутри обработки команды размер dict изменится -> RuntimeError.
    for mac, cover in list(AM43_COVERS.items()):
        if topic == cover.topic + '/set_position':
            try:
                target = int(text)
            except ValueError:
                log.warning(f'Bad set_position payload for {mac}: {text!r}')
                return 0
            await _submit_cover_command(cover, mac, target)
        elif topic == cover.topic + '/set':
            cmd = text.strip().upper()
            if cmd == 'OPEN':
                await _submit_cover_command(cover, mac, 100)
            elif cmd == 'CLOSE':
                await _submit_cover_command(cover, mac, 0)
            elif cmd == 'STOP':
                await _submit_cover_command(cover, mac, None)
            else:
                log.warning(f'Unknown set command for {mac}: {cmd!r}')
    return 0


def on_connect(client, flags, rc, properties):
    log.info('MQTT connected')
    client.publish(AVAILABILITY_TOPIC, PAYLOAD_ONLINE, qos=1, retain=True)
    # Переподписка на случай реконнекта (на первом connect список ещё пуст —
    # тогда подписки оформляются в init_loop после инициализации устройств).
    for mac, cover in list(AM43_COVERS.items()):
        client.subscribe(cover.topic + '/set_position', qos=1)
        client.subscribe(cover.topic + '/set', qos=1)


mqtt.on_message = on_message
mqtt.on_connect = on_connect
mqtt.on_disconnect = err_exit


def take_ble_restart_marker():
    """Возвращает время запуска после отказа BLE. /run очищается при загрузке панели."""
    try:
        BLE_RESTART_MARKER.unlink()
    except FileNotFoundError:
        return None
    except OSError as error:
        log.error("Cannot consume BLE restart marker: %s", error)
        return None
    return time.monotonic()


async def recover_after_ble_failure(ble_restart_started_at):
    # Если перезагрузка не запустится, systemd снова запустит мост.
    try:
        BLE_RESTART_MARKER.touch(mode=0o600)
    except OSError as error:
        log.error("Cannot record BLE failure for service restart: %s", error)
        return

    if ble_restart_started_at is None:
        return
    elapsed = time.monotonic() - ble_restart_started_at
    if elapsed > BLE_REBOOT_WINDOW:
        return

    log.error("BLE failed again %.1f minutes after restart, requesting panel reboot", elapsed / 60)
    try:
        await asyncio.to_thread(
            subprocess.run, ["/usr/bin/systemctl", "--no-block", "reboot"], check=True, timeout=5
        )
    except (OSError, subprocess.SubprocessError) as error:
        log.error("Could not request panel reboot: %s", error)


async def poll_loop():
    """Опрос позиции/батареи. Для успешного опроса нужен свежий ответ о позиции."""
    global exit_status, ble_failed
    failures = {mac: 0 for mac in AM43_COVERS}
    while not STOP.is_set():
        for mac, cover in AM43_COVERS.items():
            if STOP.is_set():
                break
            async with LOCKS[mac]:
                try:
                    refreshed = await cover.getStatus(max_attempts=POLL_RETRIES)
                except ConnectionError:
                    reason = "BLE connect failed"
                else:
                    if 'position' in refreshed:
                        failures[mac] = 0
                        publish_position_battery(cover, refreshed)
                        continue
                    reason = "Position not refreshed"

                if STOP.is_set():
                    break
                failures[mac] += 1
                log.warning("%s for %s (%d/%d)", reason, mac, failures[mac], MAX_CONSEC_FAILURES)
                if failures[mac] >= MAX_CONSEC_FAILURES:
                    log.error("%s: giving up after %d BLE failures, exiting for service restart",
                              mac, MAX_CONSEC_FAILURES)
                    exit_status = 1
                    ble_failed = True
                    STOP.set()

        try:
            await asyncio.wait_for(STOP.wait(), timeout=POLL_INTERVAL)
        except asyncio.TimeoutError:
            pass


async def light_loop():
    """Отдельный цикл опроса света через getLight(). Читает свет только если
    привод простоял >= LIGHT_SETTLE, поэтому привязанный к движению отсчёт
    наружу не публикуется. Сбои света некритичны — просто пропускаем."""
    while not STOP.is_set():
        for mac, cover in AM43_COVERS.items():
            if STOP.is_set():
                break
            if not READ_LIGHT.get(mac):
                continue   # чтение яркости выключено для этого устройства
            idle = time.monotonic() - last_move.get(mac, 0.0)
            if idle <= LIGHT_SETTLE:
                log.debug(f'{mac}: light skip (idle {int(idle)}s < {LIGHT_SETTLE}s)')
                continue
            async with LOCKS[mac]:
                # Повторная проверка: вдруг команда пришла, пока ждали блокировку.
                if (time.monotonic() - last_move.get(mac, 0.0)) <= LIGHT_SETTLE:
                    continue
                try:
                    ok = await cover.getLight(max_attempts=POLL_RETRIES)
                except ConnectionError:
                    log.warning(f'{mac}: light read connect failed')
                    continue
            if ok:
                publish_light(cover)
                log.debug(f'{mac}: light={int(cover.light)} published (idle {int(idle)}s)')
            else:
                log.debug(f'{mac}: light not refreshed, keeping last value')

        try:
            await asyncio.wait_for(STOP.wait(), timeout=LIGHT_POLL_INTERVAL)
        except asyncio.TimeoutError:
            pass


async def init_loop(loop):
    ble_restart_started_at = take_ble_restart_marker()
    await mqtt.connect(CONFIG['mqtt_host'])

    for device in CONFIG['devices']:
        cover = AM43Blind(device,
                          CONFIG['devices'][device]['name'],
                          CONFIG['devices'][device]['direction'],
                          CONFIG['devices'][device]['topic'])
        AM43_COVERS[device] = cover
        LOCKS[device] = asyncio.Lock()
        STOP_REQUESTS[device] = asyncio.Event()
        last_move[device] = 0.0   # ещё не двигали -> свет можно прочитать сразу
        # Чтение/публикация яркости — ТОЛЬКО если явно задано параметром read_light: true
        # в settings.conf у конкретного устройства (по умолчанию выключено). При выключенном
        # свете стартовый опрос идёт getStatus() (без команды 0xaa), light_loop не запускается,
        # discovery-сенсор света не публикуется, а ранее retained-конфиг снимается.
        read_light = bool(CONFIG['devices'][device].get('read_light', False))
        READ_LIGHT[device] = read_light

        log.info(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Device: {cover.to_json()} (read_light={read_light})\n")

        # Discovery с availability-топиком
        mqtt.publish(f"homeassistant/cover/{cover.unique_id()}/config",
                     with_availability(cover.to_json()), retain=True)

        light_cfg_topic = f"homeassistant/sensor/{cover.unique_id()}_light/config"
        if read_light:
            light_discovery = with_availability(json.dumps({
                'name': f'{cover.name} light',
                'unique_id': f'{cover.unique_id()}_light',
                'state_topic': cover.topic + '/light',
                'unit_of_measurement': '%',
                'icon': 'mdi:brightness-percent'
            }))
            mqtt.publish(light_cfg_topic, light_discovery, retain=True)
        else:
            # Снимаем возможный ранее опубликованный discovery-сенсор света (пустой retained
            # payload удаляет сущность в HA), чтобы не оставался осиротевший датчик яркости.
            mqtt.publish(light_cfg_topic, b'', retain=True)

        # Датчик заряда (2026-09-23): с device_class battery штора попадает в общее
        # Telegram-уведомление о низком заряде (HA sensor.low_battery_devices).
        mqtt.publish(f"homeassistant/sensor/{cover.unique_id()}_battery/config",
                     with_availability(json.dumps({
                         'name': f'Штора {cover.name}: батарея',
                         'unique_id': f'{cover.unique_id()}_battery',
                         'state_topic': cover.topic + '/battery',
                         'device_class': 'battery',
                         'unit_of_measurement': '%',
                         'state_class': 'measurement',
                         'entity_category': 'diagnostic',
                     })), retain=True)

        # Стартовое чтение состояния. С read_light — полный getPosition (battery+position+light,
        # шлёт 0xaa); без него — облегчённый getStatus (battery+position), яркость не читаем вовсе.
        try:
            if read_light:
                refreshed = await cover.getPosition(max_attempts=POLL_RETRIES)
            else:
                refreshed = await cover.getStatus(max_attempts=POLL_RETRIES)
        except ConnectionError:
            refreshed = set()
            log.warning(f'Start read for {device}: connection failed')
        log.info(f'Start position for {device}: {cover.position}, refreshed={sorted(refreshed)}')
        if 'position' in refreshed:
            publish_position_battery(cover, refreshed)
        else:
            log.warning(f'Start position for {device}: dont answered')
        if read_light and 'light' in refreshed:   # на старте привод простоял -> можно отдать свет сразу
            publish_light(cover)

        await asyncio.sleep(5)

    # Подписываемся на командные топики ТОЛЬКО после того, как ВСЕ устройства
    # добавлены в AM43_COVERS. Иначе входящая команда начнёт итерировать словарь,
    # который init_loop ещё наполняет -> RuntimeError: dictionary changed size.
    for cover in list(AM43_COVERS.values()):
        mqtt.subscribe(cover.topic + '/set_position', qos=1)
        mqtt.subscribe(cover.topic + '/set', qos=1)

    tasks = [asyncio.create_task(poll_loop())]
    if any(READ_LIGHT.values()):
        tasks.append(asyncio.create_task(light_loop()))
    else:
        log.info('light_loop не запущен: ни у одного устройства не включён read_light')

    await STOP.wait()
    for t in tasks:
        t.cancel()

    if ble_failed:
        await recover_after_ble_failure(ble_restart_started_at)

    # Корректно объявляем офлайн перед штатным отключением.
    try:
        mqtt.publish(AVAILABILITY_TOPIC, PAYLOAD_OFFLINE, qos=1, retain=True)
        await mqtt.disconnect()
    except Exception as e:
        log.warning(f'Error during shutdown: {e}')

    sys.exit(1 if exit_status > 0 else 0)


if __name__ == '__main__':
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.add_signal_handler(signal.SIGINT, ask_exit)
    loop.add_signal_handler(signal.SIGTERM, ask_exit)
    loop.run_until_complete(init_loop(loop))
