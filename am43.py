from bleak import BleakClient
import asyncio, logging, json
from datetime import datetime
from binascii import crc32

CHAR_UUID = "0000fe51-0000-1000-8000-00805f9b34fb"


def _ts():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')


class AM43Blind():
    IdMove = 0x0d
    IdStop = 0x0a
    IdBattery = 0xa2
    IdLight = 0xaa
    IdPosition = 0xa7
    IdPosition2 = 0xa8
    IdPosition3 = 0xa9

    START_BYTE = 0x9a
    DEFAULT_MAX_ATTEMPTS = 3          # раньше max_attempts=None => бесконечный реконнект
    NOTIFY_TIMEOUT = 10               # сек ожидания ответа на каждый запрос
    RECONNECT_DELAY = 5               # сек между попытками подключения
    INPROGRESS_RETRY_DELAY = 1.0      # короткий повтор при org.bluez InProgress
    BLE_SETTLE_DELAY = 1.5            # сек паузы после disconnect (даём BlueZ доразорвать)
    CONNECT_TIMEOUT = 45              # сек на одну попытку connect() целиком (скан + подключение + сервисы).
                                      # Внутренние таймауты bleak (10-30 с) не покрывают D-Bus-вызовы к bluetoothd
                                      # (StartDiscovery/StopDiscovery/Connect без ответа) — 2026-10-08 такой вызов
                                      # завис навсегда и остановил мост целиком.
    CONNECT_CANCEL_GRACE = 10         # сек ждать, пока отменённый connect() доразорвёт соединение

    _adapter_lock = asyncio.Lock()    # один адаптер -> одно подключение за раз (на все экземпляры)

    def __init__(self, mac, name, direction='clockwise', topic='homeassistant/covers/') -> None:
        self.mac = mac
        self.direction = direction != 'clockwise'
        self.position = None
        self.battery = None
        self.light = None
        self.name = name
        self.log = logging.getLogger()
        self.topic = topic + mac

    # ------------------------------------------------------------------ utils
    def _build_message(self, id, data):
        msg = bytearray([self.START_BYTE, id, len(data)]) + bytearray(data)
        csum = 0
        for x in msg:
            csum ^= x
        msg += bytearray([csum])
        return msg

    def _valid_frame(self, data) -> bool:
        """Проверка целостности входящего кадра: стартовый байт, согласованность
        поля длины и XOR-контрольная сумма (последний байт). Битые пакеты, дающие
        ложные значения света/позиции, отсекаются здесь."""
        try:
            # Минимально валидный кадр = [0x9a, id, 0x00, csum] = 4 байта (payload длины 0).
            if data is None or len(data) < 4:
                return False
            if data[0] != self.START_BYTE:
                return False
            # кадр: [0x9a, id, payload_len, *payload, csum]
            if len(data) != 3 + data[2] + 1:
                return False
            csum = 0
            for b in data[:-1]:
                csum ^= b
            return csum == data[-1]
        except (IndexError, TypeError):
            return False

    async def _safe_disconnect(self, client):
        """Отключение без исключений + пауза, чтобы BlueZ успел доразорвать
        соединение до следующего подключения (иначе org.bluez InProgress)."""
        try:
            await client.disconnect()
        except Exception as e:
            self.log.debug(f"{_ts()} - Disconnect error for {self.mac}: {type(e).__name__}: {e}")
        self.log.debug(f"{_ts()} - Disconnected from device {self.mac}")
        await asyncio.sleep(self.BLE_SETTLE_DELAY)

    # --------------------------------------------------------------- position
    async def getPosition(self, max_attempts=None):
        """Полный опрос: батарея + позиция + свет.
        Возвращает set имён реально обновлённых полей, например {'position', 'light'}."""
        async with self._adapter_lock:
            return await self._read(('battery', 'position', 'light'), max_attempts)

    async def getStatus(self, max_attempts=None):
        """Облегчённый опрос: только батарея + позиция, без команды света (0xaa).
        Возвращает set обновлённых полей ({'position', 'battery'})."""
        async with self._adapter_lock:
            return await self._read(('battery', 'position'), max_attempts)

    async def getLight(self, max_attempts=None):
        """Читает ТОЛЬКО уровень освещённости (команда 0xaa), независимо от позиции.
        Возвращает True, если значение обновилось. ConnectionError при сбое связи."""
        async with self._adapter_lock:
            return 'light' in await self._read(('light',), max_attempts)

    # Соответствие имя поля -> id команды запроса
    def _field_cmd(self, field):
        return {'battery': self.IdBattery,
                'position': self.IdPosition,
                'light': self.IdLight}[field]

    async def _read(self, fields, max_attempts=None):
        """Подключается, запрашивает указанные поля (каждое — своей командой) и
        возвращает set реально обновлённых. Пустой set -> подключились, но ответа
        не было (старые значения не тронуты). ConnectionError при сбое подключения."""
        client = await self._connect_device(max_attempts)
        self.log.debug(f"{_ts()} - Connected to device {self.mac} (read {sorted(fields)})")
        refreshed = set()
        events = {f: asyncio.Event() for f in fields}
        try:
            def notification_handler(sender, data):
                if not self._valid_frame(data):
                    self.log.warning(f"{_ts()} - Dropped bad frame from {self.mac}: "
                                     f"{bytes(data).hex() if data is not None else None}")
                    return
                cmd = data[1]
                if cmd == self.IdBattery and len(data) > 7:
                    self.battery = data[7]
                    if 'battery' in events:
                        events['battery'].set()
                elif cmd == self.IdPosition and len(data) > 5:
                    raw = data[5] if self.direction else 100 - data[5]
                    self.position = max(0, min(100, raw))
                    if 'position' in events:
                        events['position'].set()
                elif cmd == self.IdLight and len(data) > 4:
                    # датчик отдаёт 1 байт (0..~9); шкала *12.5 даёт ступени 0..112.5.
                    # Клиппим в 0..100 (значение публикуется в HA как проценты).
                    self.light = min(100.0, data[4] * 12.5)
                    if 'light' in events:
                        events['light'].set()
                else:
                    # Валидный, но необрабатываемый/незапрошенный кадр (например, 0xa8 —
                    # служебное уведомление привода о движении). Игнорируем без шума.
                    self.log.debug(f"{_ts()} - Ignored frame 0x{cmd:02x} from {self.mac}: "
                                   f"{bytes(data).hex()}")

            await client.start_notify(CHAR_UUID, notification_handler)

            for field in fields:
                cmd_id = self._field_cmd(field)
                await client.write_gatt_char(CHAR_UUID, self._build_message(cmd_id, [0x01]), response=False)
                self.log.debug(f"{_ts()} - Sent request 0x{cmd_id:02x} ({field}) to {self.mac}")
                try:
                    await asyncio.wait_for(events[field].wait(), timeout=self.NOTIFY_TIMEOUT)
                    refreshed.add(field)
                    self.log.debug(f"{_ts()} - Got response for 0x{cmd_id:02x} from {self.mac}")
                except asyncio.TimeoutError:
                    self.log.warning(f"{_ts()} - Timeout waiting for 0x{cmd_id:02x} ({field}) from {self.mac}")

            await client.stop_notify(CHAR_UUID)
            return refreshed
        except Exception as e:
            self.log.warning(f"{_ts()} - Error reading from {self.mac}: {type(e).__name__}: {e}")
            return refreshed
        finally:
            await self._safe_disconnect(client)

    # --------------------------------------------------------------- motor control
    async def setPosition(self, position, max_attempts=DEFAULT_MAX_ATTEMPTS):
        position = max(0, min(100, int(position)))
        blind_command = position if self.direction else 100 - position
        async with self._adapter_lock:
            success = await self._write_motor_command(self.IdMove, blind_command, max_attempts)
            if success:
                self.position = position  # фактическую позицию подтвердит опрос
            return success

    async def stop(self, max_attempts=DEFAULT_MAX_ATTEMPTS):
        async with self._adapter_lock:
            return await self._write_motor_command(self.IdStop, 0xCC, max_attempts)

    async def _write_motor_command(self, command, value, max_attempts):
        client = await self._connect_device(max_attempts=max_attempts)
        self.log.debug(f"{_ts()} - Connected to device {self.mac}")
        try:
            frame = self._build_message(command, [value])
            await client.write_gatt_char(CHAR_UUID, frame, response=False)
            self.log.debug(f"{_ts()} - Sent motor command 0x{command:02x} to {self.mac}")
            return True
        except Exception as e:
            self.log.warning(
                f"{_ts()} - Failed to send motor command 0x{command:02x} to {self.mac}: {type(e).__name__}: {e}"
            )
            return False
        finally:
            await self._safe_disconnect(client)

    # --------------------------------------------------------------- connect
    async def _connect_with_timeout(self, client):
        """client.connect() с жёстким ограничением по времени. Отдельная задача, а не
        asyncio.wait_for: при отмене bleak сам шлёт BlueZ Disconnect/StopDiscovery без
        таймаута, и если bluetoothd не отвечает, wait_for ждал бы отмену вечно. Здесь
        на отмену даётся CONNECT_CANCEL_GRACE, после чего задача бросается, а попытка
        считается неудачной (TimeoutError -> обычный retry в _connect_device)."""
        task = asyncio.ensure_future(client.connect())
        done, _ = await asyncio.wait({task}, timeout=self.CONNECT_TIMEOUT)
        if task in done:
            return task.result()          # исключение connect() пробрасывается как раньше
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=self.CONNECT_CANCEL_GRACE)
        if task in done:
            if not task.cancelled():
                task.exception()          # забрать, чтобы не было "exception was never retrieved"
        else:
            self.log.warning(f"{_ts()} - connect() to {self.name} ignores cancel for "
                             f"{self.CONNECT_CANCEL_GRACE}s (bluetoothd not answering), abandoning task")
            task.add_done_callback(lambda t: t.cancelled() or t.exception())
        raise TimeoutError(f"connect() exceeded {self.CONNECT_TIMEOUT}s")

    async def _connect_device(self, max_attempts=None):
        # None теперь означает «использовать значение по умолчанию», а не «вечно».
        if max_attempts is None:
            max_attempts = self.DEFAULT_MAX_ATTEMPTS
        attempt = 0
        while True:
            attempt += 1
            try:
                self.log.debug(f"{_ts()} - Connecting to device {self.name} (attempt {attempt})")
                client = BleakClient(self.mac)
                await self._connect_with_timeout(client)
                return client
            except Exception as e:
                self.log.warning(f"{_ts()} - Failed to connect to {self.name} (attempt {attempt}): "
                                 f"{type(e).__name__}: {e}")
                if attempt >= max_attempts:
                    raise ConnectionError(
                        f"Failed to connect to {self.name} after {max_attempts} attempts") from e
                # InProgress — стек ещё разрывает прошлое соединение; ждём чуть-чуть и повторяем.
                delay = self.INPROGRESS_RETRY_DELAY if 'InProgress' in str(e) else self.RECONNECT_DELAY
                await asyncio.sleep(delay)

    # --------------------------------------------------------------- helpers
    def to_json(self):
        return json.dumps({'~': self.topic, 'name': self.name, 'unique_id': self.mac,
                           'cmd_t': '~/set', 'set_pos_t': '~/set_position', 'pos_t': '~/position'})

    def unique_id(self):
        return crc32(bytes(self.mac, encoding='utf-8'))
