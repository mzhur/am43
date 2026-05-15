import asyncio, logging, signal, json, argparse, sys, uvloop, os
from encodings.utf_8 import encode
from gmqtt import Client as MQTTClient
from am43 import AM43Blind
from datetime import datetime

LOG_LEVEL = logging.INFO
exit_status = 0

#Создаем парсер конфигурации
def createParser ():
    parser = argparse.ArgumentParser()
    parser.add_argument ('-c', '--config', default='settings.conf')
    return parser
parser = createParser()

#Загружаем конфигурацию из файла
with open(parser.parse_args().config) as f:
        CONFIG = json.load(f)
#Если нет адреса mqtt, то и не запускаемся
if CONFIG.get('mqtt_host') is None:
    sys.exit("В конфигурационном файле не обнаружен адрес MQTT сервера")

#ускоряем asyncio
asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

#создаем log
if CONFIG.get('log_file') is None:
    f_name = "am43cover.log"
else:
    f_name = CONFIG['log_file']

try:
    logging.basicConfig(filename=f_name, filemode='a', level=LOG_LEVEL, encoding='utf-8')
except:
    with open(f_name,'w') as f:
        f.write(f_name)
    logging.basicConfig(filename=f_name, filemode='a', level=LOG_LEVEL, encoding='utf-8')
log = logging.getLogger()

#установим сигнал, чтобы корректно выйти
STOP = asyncio.Event()

def ask_exit(*args):
    log.info(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Start exitin by user request\n")
    STOP.set()

def err_exit(*args):
    exit_status = 1
    ask_exit()

#Здесь обрабатываем входящие запросы mqtt
async def on_message(client, topic, payload, qos, properties):
    log.info('[RECV MSG {}] TOPIC: {} PAYLOAD: {} QOS: {} PROPERTIES: {}'
                 .format(client._client_id, topic, payload, qos, properties))
    for mac in AM43_COVERS:
        if AM43_COVERS[mac].topic + '/set_position' == topic:
            log.info(f'Setting position data {int(payload)}')
            if await AM43_COVERS[mac].setPosition(int(payload)):
                log.info(f'Success, curent position data {AM43_COVERS[mac].position}')
            else:
                log.info(f'Unsuccess, curent position data {AM43_COVERS[mac].position}')
            mqtt.publish(AM43_COVERS[mac].topic + '/position', AM43_COVERS[mac].position, qos=1)
        elif AM43_COVERS[mac].topic + '/set' == topic:
            if str(payload, encoding='utf-8') == 'OPEN':
                if await AM43_COVERS[mac].setPosition(100):
                    log.info(f'Success, curent position data {AM43_COVERS[mac].position}')
                else:
                    log.info(f'Unsuccess, curent position data {AM43_COVERS[mac].position}')
            elif str(payload, encoding='utf-8') == 'CLOSE':
                if await AM43_COVERS[mac].setPosition(0):
                    log.info(f'Success, curent position data {AM43_COVERS[mac].position}')
                else:
                    log.info(f'Unsuccess, curent position data {AM43_COVERS[mac].position}')
            mqtt.publish(AM43_COVERS[mac].topic + '/position', AM43_COVERS[mac].position, qos=1)
            


    return 0                    


#Создадим объект mqtt сервера, зададим обработчик событий
mqtt = MQTTClient("am43blindserver")
mqtt.on_message = on_message
mqtt.on_disconnect = err_exit
#здесь будем хранить сущности каждой шторы из конфигурации
AM43_COVERS = {}

async def update_current_data(loop, mqtt):
    trying_count = 0
    while trying_count < 10:
        for device in AM43_COVERS:
            await asyncio.sleep(120)
            if await AM43_COVERS[device].getPosition() == 0:
                trying_count = trying_count + 1
                log.warning(f'Cant connect to bluetooth devices {device} {trying_count} times')
            else:
                trying_count = 0
                log.debug(f'test new function {device}: Position - {AM43_COVERS[device].position}, Battary {AM43_COVERS[device].battery}, Light {AM43_COVERS[device].light}')
                mqtt.publish(AM43_COVERS[device].topic + '/position', int(AM43_COVERS[device].position), retain=True)
                if AM43_COVERS[device].battery is not None:
                    mqtt.publish(AM43_COVERS[device].topic + '/battery', int(AM43_COVERS[device].battery), retain=True)
                if AM43_COVERS[device].light is not None:
                    mqtt.publish(AM43_COVERS[device].topic + '/light', int(AM43_COVERS[device].light), retain=True)
    log.info(f'Cant connect to bluetooth devices more 10 time.... exit')
    os.system('systemctl reboot -i')
    STOP.set()



async def init_loop(loop):
    await mqtt.connect(CONFIG['mqtt_host'])
    for device in CONFIG['devices']:
        AM43_COVERS[device] = AM43Blind(device, CONFIG['devices'][device]['name'], CONFIG['devices'][device]['direction'], CONFIG['devices'][device]['topic'])
        log.info(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Device: {AM43_COVERS[device].to_json()}\n")
        mqtt.publish(f"homeassistant/cover/{AM43_COVERS[device].unique_id()}/config", AM43_COVERS[device].to_json(), retain=True)
        # discovery для дополнительных сенсоров
        light_discovery = json.dumps({
            'name': f'{AM43_COVERS[device].name} light',
            'unique_id': f'{AM43_COVERS[device].unique_id()}_light',
            'state_topic': AM43_COVERS[device].topic + '/light',
            'unit_of_measurement': '%',
            'device_class': 'illuminance'
        })
        mqtt.publish(f"homeassistant/sensor/{AM43_COVERS[device].unique_id()}_light/config", light_discovery, retain=True)

        await AM43_COVERS[device].getPosition()
        log.info(f'Start position for {device}: {AM43_COVERS[device].position}')
        log.info(f'Battary charging for {device}: {AM43_COVERS[device].battery}')
        if AM43_COVERS[device].position is not None:
            mqtt.publish(AM43_COVERS[device].topic + '/position', int(AM43_COVERS[device].position), retain=True)
            if AM43_COVERS[device].battery is not None:
                mqtt.publish(AM43_COVERS[device].topic + '/battery', int(AM43_COVERS[device].battery), retain=True)
            if AM43_COVERS[device].light is not None:
                mqtt.publish(AM43_COVERS[device].topic + '/light', int(AM43_COVERS[device].light), retain=True)
        else:
            log.warning(f'Start position for {device}: dont answered')
        mqtt.subscribe(AM43_COVERS[device].topic + '/set_position', qos=1)
        mqtt.subscribe(AM43_COVERS[device].topic + '/set', qos=1)
        await asyncio.sleep(5)
    updater = asyncio.create_task(update_current_data(loop, mqtt))

    await STOP.wait()
    if exit_status > 0:
        sys.exit(1)
    else:
        await mqtt.disconnect()
        sys.exit(1)


if __name__ == '__main__':
    loop = asyncio.get_event_loop()
    loop.add_signal_handler(signal.SIGINT, ask_exit)
    loop.add_signal_handler(signal.SIGTERM, ask_exit)
    loop.run_until_complete(init_loop(loop,))
