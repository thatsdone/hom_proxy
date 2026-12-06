#!/usr/bin/env python3
#
# hom_device.py: A stupid simple proxy for servers behind firewalls
#
# Description:
#   hom_device.py connects to a hom_proxy instance actively and
#   forwards HTTP messages from the hom_proxy locally.
#
# License:
#   Apache License, Version 2.0
#
# History:
#   * 2026/08/04 v0.1 Initial version
#
# Author:
#   Masanori Itoh <masanori.itoh@gmail.com>
#
# Dependencies:
#   * paho-mqtt: https://pypi.org/project/paho-mqtt/
#
import argparse
import asyncio
import logging
import pickle
import socket
import sys
import threading
import time
import urllib

import httpx
import paho.mqtt.client as mqtt
import restapi

mqttc = None

hostname = socket.gethostname().lower()

def on_log(mqttc, userdata, level, string):
    if not 'PING' in string or args.verbose:
        logger.debug(f'{userdata} : {level} {string}')

# NOTE(thatsdone): assuming to use MQTTv5
def on_connect(client, userdata, flags, rc, props):
    logger.debug(f'{userdata} : {flags} {rc} {props}')
    msg = {}
    msg['command'] = 'set_status'
    msg['device'] = hostname
    msg['status'] = 'online'
    msg['timestamp'] = time.time()
    data = pickle.dumps(msg, protocol=pickle.HIGHEST_PROTOCOL)
    mqttc.publish('hom_server/control', data)


def on_disconnect(client, userdata, flags, rc, props):
    logger.debug(f'{userdata} : {flags} {rc} {props}')

def on_publish(client, userdata, mid, rc, props):
    logger.debug(f'{userdata} : {mid} {rc} {props}')

def on_subscribe(client, userdata, mid, rc, props):
    logger.debug(f'{userdata} : {rc} {props}')

def on_message(client, userdata, msg):
    data = pickle.loads(msg.payload)
    logger.debug(f'{userdata} : {msg.topic} {msg.mid} {msg.timestamp} {msg.retain} / {data}')
    
# FIXME(thatsdone): Callback API VERSION2 should have 4th argument.
def message(client, userdata, msg):
    logger.debug(f'{userdata} : {msg.topic} {msg.mid} {msg.timestamp} {msg.retain} / binary-msg.')

    if evloop and evloop.is_running():
        logger.debug('calling process_data_async()')
        asyncio.run_coroutine_threadsafe(process_data_async(msg), evloop)
    else:
        logger.error('evloop is inactive')
    # TODO: return 502 or 503?

evloop = None
def async_event_thread():
    logger.debug('Creating async event context')
    global evloop
    evloop = asyncio.new_event_loop()
    asyncio.set_event_loop(evloop)
    evloop.run_forever()

async def process_data_async(msg):
    data = pickle.loads(msg.payload)
    parsed_url = urllib.parse.urlparse(str(data['url']))
    queries = urllib.parse.parse_qsl(parsed_url.query)
    request_id = data['request_id']
    url = None
    method = data['method']
    if 'x-forwarded-for' in data['headers']:
        real_target = data['headers']['x-forwarded-for']
        if ':' in real_target:
            url = f'http://{real_target}{parsed_url.path}'
        else:
            # Normally, hom_proxy returns HTTP 502 for this case.
            logger.warning('x-forwarded-for does not contain port. Using 80')
            url = f'http://{real_target}{parsed_url.path}'
    else:
        url = f'http://127.0.0.1:{parsed_url.port}{parsed_url.path}'

    logger.debug(f"Executing: {method} {url}")
    if not data['method'] in ['GET', 'DELETE']:
        logger.warning('%s not supported (yet)')
        # but passthrough anyway

    response = {}
    response['status'] = -1
    response['response'] = None
    response['request_id'] = request_id

    client = httpx.AsyncClient()
    try:
        backend_resp = await client.request(
            method=data['method'],
            url=url,
            headers=data['headers'],
            #NOTE: urllib.parse returns 'query' for 'params' below.
            params=queries,
            data=data['body'],
            timeout=5.0
            )
        response['status'] = 0
        response['response'] = backend_resp
        logger.debug(f"{data['method']} {data['url']} {data['http_version']} {backend_resp.status_code}")

    except httpx.HTTPError as he:
        logger.error(f'HTTPError: {he}')

    topic = f'devices/{args.hostname}/response'
    data = pickle.dumps(response, protocol=pickle.HIGHEST_PROTOCOL)
    mqttc.publish(topic, data, args.qos)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='hom_device.py')
    parser.add_argument('--debug', action='store_true')
    parser.add_argument('--hostname', default=None)
    parser.add_argument('--mqtt_version', type=int, default=5)
    parser.add_argument('--mqtt_host', default=None)
    parser.add_argument('--mqtt_port', type=int, default=1883)
    parser.add_argument('--mqtt_user', default=None)
    parser.add_argument('--mqtt_pass', default=None)
    parser.add_argument('--topic', default=None)
    parser.add_argument('--qos', type=int, default=1)
    parser.add_argument('--timeout', type=int, default=60)
    parser.add_argument('--tls', action='store_true')
    parser.add_argument('--cacert', default=None)
    parser.add_argument('--cert', default=None)
    parser.add_argument('--key', default=None)
    parser.add_argument('--tls_secure', action='store_true')
    parser.add_argument('--admin_bind', default='0.0.0.0')
    parser.add_argument('--admin_port', default=18082)

    args = parser.parse_args()

    logging.basicConfig(
        level = "DEBUG" if args.debug else "INFO",
        format = '%(asctime)s.%(msecs)03d %(levelname)s: %(funcName)s: %(message)s',
        datefmt='%Y/%m/%d %H:%M:%S')
    logger = logging.getLogger(__name__)
    logging.getLogger('urllib3').setLevel(logging.WARNING)
    logging.getLogger('httpx').setLevel(logging.WARNING)
    logging.getLogger('httpcore').setLevel(logging.WARNING)
    logging.getLogger('asyncio').setLevel(logging.WARNING)

    async_th = threading.Thread(target=async_event_thread, daemon=True)
    async_th.start()

    if args.hostname:
        hostname = args.hostname

    topic = f'devices/{hostname}/request'
    topic_control = f'devices/{hostname}/control'

    logger.info(f'Using... mqtt_host: {args.mqtt_host} mqtt_port: {args.mqtt_port} mqtt_version: {args.mqtt_version} topic: {topic} qos: {args.qos}')

    if not args.mqtt_host:
        print('Specify at least --host')
        sys.exit()

    userdata = 'server'
    if args.mqtt_version == 3:
        mqttv = mqtt.MQTTv31
    else:
        mqttv = mqtt.MQTTv5

    mqttc = mqtt.Client(client_id=hostname,
                        protocol=mqttv, userdata=userdata,
                        callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    mqttc.on_message = on_message
    mqttc.on_connect = on_connect
    mqttc.on_disconnect = on_disconnect
    mqttc.on_publish = on_publish
    mqttc.on_subscribe = on_subscribe
    mqttc.on_log = on_log
    mqttc.message_callback_add(topic, message)

    if args.tls:
        if not args.cacert:
            print('Specify --cacert')
            sys.exit()
        mqttc.tls_set(ca_certs=args.cacert,
                      certfile=args.cert, keyfile=args.key)
        if not args.tls_secure:
            mqttc.tls_insecure_set(True)

    if args.mqtt_user and args.mqtt_pass:
        mqttc.username_pw_set(username=args.mqtt_user, password=args.mqtt_pass)

    mqttc.connect(args.mqtt_host, args.mqtt_port, args.timeout)

    logger.debug(f'Subscribing to {topic}')
    mqttc.subscribe(topic, args.qos)
    mqttc.subscribe(topic_control, args.qos)

    rest_th = threading.Thread(target=restapi.run_api_server,
                               args=(args.admin_bind, args.admin_port, ))
    rest_th.start()

    mqttc.loop_forever()
