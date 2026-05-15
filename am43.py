from bluepy import btle
import asyncio, logging, json
from datetime import datetime
from binascii import crc32

class AM43Delegate(btle.DefaultDelegate):
    def __init__(self, cover):
        self.cover = cover
        btle.DefaultDelegate.__init__(self)
    def handleNotification(self, cHandle, data):
        if (data[1] == self.cover.IdBattery):
            self.cover.battery = data[7]
        elif (data[1] == self.cover.IdPosition):
            if self.cover.direction:
                self.cover.position = data[5]
            else:
                self.cover.position = 100 - data[5]
        elif (data[1] == self.cover.IdLight):
            self.cover.light = data[4] * 12.5

class AM43Blind():
    IdMove = 0x0d  #not used in code yet
    IdStop = 0x0a
    IdBattery = 0xa2
    IdLight = 0xaa
    IdPosition = 0xa7
    IdPosition2 = 0xa8  #not used in code yet
    IdPosition3 = 0xa9  #not used in code yet
    
    def __init__(self, mac, name, direction = 'clockwise', topic='homeassistant/covers/') -> None:
        self.mac = mac
        if direction == 'clockwise':
            self.direction = False
        else:
            self.direction = True
        self.position = None    
        self.battery = None
        self.light = None
        self.name = name
        self.log = logging.getLogger()
        self.topic = topic + mac
        
    async def _write_message(self, characteristic, dev, id, data, bWaitForNotifications):
        # Construct message
        msg = bytearray({0x9a})
        msg += bytearray({id})
        msg += bytearray({len(data)})
        msg += bytearray(data)
        # Calculate checksum (xor)
        csum = 0
        for x in msg:
            csum = csum ^ x
        msg += bytearray({csum})
        while characteristic:
            result = characteristic.write(msg)
            if (result["rsp"][0] == "wr"):
                self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success send command to device {self.mac}\n")
                if (bWaitForNotifications):
                    if (dev.waitForNotifications(10)):
                        self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success get response from device {self.mac}\n")
                        return True
                    else:
                        return False
                else:
                    self.log.warning(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Don't wait response from device {self.mac}\n")
                    return True
            await asyncio.sleep(1)
        return False

    
    async def getPosition(self):
        dev = await self._conect_device()
        self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success connect to device {self.mac}\n")
        BlindsControlService = dev.getServiceByUUID("fe50")
        if BlindsControlService:
            BlindsControlServiceCharacteristic = BlindsControlService.getCharacteristics("fe51")[0]
        else:
            return 0
        if BlindsControlServiceCharacteristic.supportsRead():
            
            bSuccess = dev.setDelegate(AM43Delegate(self))
            bSuccess = await self._write_message(BlindsControlServiceCharacteristic, dev, self.IdBattery, [0x01], True)
            bSuccess = await self._write_message(BlindsControlServiceCharacteristic, dev, self.IdPosition, [0x01], True)
            bSuccess = await self._write_message(BlindsControlServiceCharacteristic, dev, self.IdLight, [0x01], True)
            dev.disconnect()
            self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success disconnect from device {self.mac}\n")
            return 1
        else:
            return 0
                      

    async def setPosition(self, position):
        dev = await self._conect_device()
        if self.direction:
            blind_command = position
        else:
            blind_command = 100 - position
        self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success connect to device {self.mac}\n")
        BlindsControlService = dev.getServiceByUUID("fe50")
        if BlindsControlService:
            BlindsControlServiceCharacteristic = BlindsControlService.getCharacteristics("fe51")[0]
            if BlindsControlServiceCharacteristic:
                bSuccess = await self._write_message(BlindsControlServiceCharacteristic, dev, self.IdMove, [blind_command], False)
                dev.disconnect()
                self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success disconnect to device {self.mac}\n")
                if bSuccess:
                    self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success return {self.mac}\n")
                    self.position = position
                    return True
                else:
                    self.log.warning(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Unsuccess return {self.mac}\n")
                    return False
        dev.disconnect()
        self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Success disconnect to device {self.mac}\n")
        
    async def _conect_device(self):
        attempt = 0
        while True:
           attempt += 1
           try:
                self.log.debug(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Connecting to device {self.name} (attempt {attempt})")
                return btle.Peripheral(self.mac)
           except Exception as e:
                self.log.warning(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - unsuccess connecting to device {self.name} (attempt {attempt}): {type(e).__name__}: {e}")
                await asyncio.sleep(5)

    def to_json(self):
        return json.dumps({'~': self.topic, 'name': self.name, 'unique_id': self.mac, 'cmd_t': '~/set', 'set_pos_t': '~/set_position', 'pos_t': '~/position'})
    def unique_id(self):
        return crc32(bytes(self.mac, encoding='utf-8'))