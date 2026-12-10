"""Durak Online: in-memory WebRTC signaling and public lobby directory."""
import asyncio
import json
import os
import re
import time
from collections import deque
from aiohttp import web, WSMsgType

ROOM = re.compile(r'durak-online-room-v11-([0-9]{6})\Z')
GUEST = re.compile(r'durak-online-(?:guest|list)-v11-[0-9a-f]{32}\Z')
MAX_CLIENTS = 1000
MAX_MESSAGE = 128 * 1024


def create_app():
    peers = {}
    rooms = {}
    app = web.Application(client_max_size=MAX_MESSAGE)

    async def health(request):
        return web.json_response({'ok': True, 'service': 'durak-online', 'protocol': 1})

    def public_rooms():
        return sorted((r for r in rooms.values() if r['public'] and r['players'] < r['capacity'] and not r['started']), key=lambda r: r['code'])[:200]

    async def send(ws, data):
        if ws.closed:
            return
        try:
            await asyncio.wait_for(ws.send_json(data), 3)
        except (ConnectionError, RuntimeError, asyncio.TimeoutError):
            await ws.close()

    async def signaling(request):
        ident = request.query.get('id', '')
        host = ROOM.fullmatch(ident)
        if not host and not GUEST.fullmatch(ident):
            raise web.HTTPBadRequest(text='Invalid peer ID')
        if len(peers) >= MAX_CLIENTS:
            raise web.HTTPServiceUnavailable(text='Server busy')
        ws = web.WebSocketResponse(heartbeat=25, max_msg_size=MAX_MESSAGE, compress=False)
        await ws.prepare(request)
        if ident in peers:
            await send(ws, {'type': 'ID-TAKEN'})
            await ws.close()
            return ws
        peers[ident] = ws
        rate = deque()
        await send(ws, {'type': 'OPEN'})
        try:
            async for msg in ws:
                if msg.type != WSMsgType.TEXT:
                    continue
                now = time.monotonic()
                while rate and now-rate[0] > 10:
                    rate.popleft()
                if len(rate) >= 80:
                    await ws.close(code=1008, message=b'Rate limit')
                    break
                rate.append(now)
                try:
                    m = json.loads(msg.data)
                except ValueError:
                    continue
                if not isinstance(m, dict):
                    continue
                kind = m.get('type')
                if kind == 'HEARTBEAT':
                    continue
                if kind == 'LIST':
                    await send(ws, {'type': 'ROOMS', 'rooms': public_rooms()})
                    continue
                if kind == 'ROOM' and host:
                    cap, count, variant = m.get('capacity'), m.get('players'), m.get('variant')
                    if type(cap) is not int or cap not in (2,3,4) or type(count) is not int or not 1 <= count <= cap or variant not in ('throw','transfer','both'):
                        continue
                    rooms[ident] = {'code': host.group(1), 'name': str(m.get('name') or 'Игрок')[:24], 'players': count, 'capacity': cap, 'variant': variant, 'public': m.get('public') is True, 'started': m.get('started') is True}
                    continue
                if kind not in ('OFFER','ANSWER','CANDIDATE','LEAVE'):
                    continue
                dst, payload = m.get('dst'), m.get('payload')
                if not isinstance(dst, str) or not isinstance(payload, dict) or dst == ident:
                    continue
                # Only guest-to-room or room-to-guest messages are allowed.
                if bool(host) == bool(ROOM.fullmatch(dst)) or not (ROOM.fullmatch(dst) or GUEST.fullmatch(dst)):
                    continue
                if kind == 'OFFER' and (host or (dst in rooms and (rooms[dst]['started'] or rooms[dst]['players'] >= rooms[dst]['capacity']))):
                    await send(ws, {'type': 'LEAVE', 'src': dst, 'payload': {'connectionId': payload.get('connectionId'), 'reason':'Комната заполнена или игра началась'}})
                    continue
                other = peers.get(dst)
                if other is None or other.closed:
                    await send(ws, {'type': 'EXPIRE', 'src': dst, 'payload': {'connectionId': payload.get('connectionId'), 'reason':'Комната или игрок не найдены'}})
                else:
                    # Never trust a client-supplied src.
                    await send(other, {'type':kind, 'src':ident, 'dst':dst, 'payload':payload})
        finally:
            if peers.get(ident) is ws:
                peers.pop(ident, None)
                rooms.pop(ident, None)
        return ws

    async def shutdown(app):
        await asyncio.gather(*(w.close(code=1001) for w in list(peers.values())), return_exceptions=True)

    app.router.add_get('/', health)
    app.router.add_get('/health', health)
    app.router.add_get('/peerjs', signaling)
    app.on_shutdown.append(shutdown)
    return app

if __name__ == '__main__':
    web.run_app(create_app(), host='0.0.0.0', port=int(os.environ.get('PORT','8080')))
