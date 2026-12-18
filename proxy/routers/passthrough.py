#!/usr/bin/env python3
#
# hom: A simple Http Over MQTT proxy
#
# License:
#   Apache License, Version 2.0
# History:
#   * 2026/08/04 v0.1 Initial version
# Author:
#   Masanori Itoh <masanori.itoh@gmail.com>
# TODO:
#   * many
import asyncio
import logging
import pickle

from fastapi import APIRouter, HTTPException, Request, Response, status

router = APIRouter()

from shared import config, devices, pending_requests

logger = logging.getLogger('hom_server')

#async def passthrough(request: Request):
@router.api_route('/', methods=['GET', 'DELETE', 'POST', 'PUT'])
@router.api_route('/{proxy_path:path}', methods=['GET', 'DELETE', 'POST', 'PUT'])
async def passthrough(request: Request, proxy_path: str = ''):
    # If unknown device(hostname), return HTTP 502.
    if not request.url.hostname in devices or not devices[request.url.hostname] != 'online':
        return Response(
            status_code = status.HTTP_502_BAD_GATEWAY
        )
    # TODO: housekeeping of remote devices by looking up MQTT broker
    #       subscription status

    target_url = str(request.url)
    if 'x-forwarded-for' in request.headers:
        real_target = request.headers['x-forwarded-for']
        target_url = request.url.replace(netloc=real_target)
    logger.debug(f'target_url: {target_url}')
    request_id = request.state.request_id
    event = asyncio.Event()
    # create a map entry between the event and the request_id above
    pending_requests[request_id] = {
        'event': event,
        'response': None,
    }

    try:
        request_body = await request.body()
        forward_request = {
            'request_id': request_id,
            'method': request.method,
            'url': target_url,
            'http_version': '',
            'headers': request.headers,
            'body': request_body
            }
        data = pickle.dumps(forward_request)
        topic = f'devices/{request.url.hostname}/request' 
        request.state.mqttc.publish(topic, data, qos=1)
        try:
            await asyncio.wait_for(event.wait(), timeout=10.0)

            if pending_requests[request_id]['status'] != 0:
                return Response(
                    status_code = status.HTTP_502_BAD_GATEWAY
                )
            orig_headers = pending_requests[request_id]['response'].headers
            orig_headers.pop('content-length', None)
            orig_headers.pop('Content-Length', None)
            orig_headers.pop('content-encoding', None)
            orig_headers.pop('Content-Encoding', None)
            return Response(
                status_code=pending_requests[request_id]['response'].status_code,
                headers=orig_headers,
                content=pending_requests[request_id]['response'].text
            )
        except Exception:
           logger.exception('Unexpected errror while calling remote server')
           raise HTTPException(
               status_code = status.HTTP_503_SERVICE_UNAVAILABLE,
               detail='Service unavailable'
           )

    finally:
        pending_requests.pop(request_id, None)
