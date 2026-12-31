"""One-process WSS proximity relay. TLS can also terminate at the reverse proxy."""
import asyncio
import json
import logging
import math
import os
import re
import ssl
import time
from http import HTTPStatus

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

rooms = {}
FRAME = 320  # 40 ms of mono G.711 mu-law
MAX_PEOPLE = 30
MAX_ROOMS = 100
FRESH = 0.65


def encode(data):
    return json.dumps(data, ensure_ascii=False, separators=(',', ':'))


class Peer:
    def __init__(self, ws, room, nick):
        self.ws, self.nick = ws, nick
        self.slot = next(i for i in range(1, MAX_PEOPLE+1) if i not in room)
        self.pos = None
        self.stamp = 0
        self.hear = False
        self.range = 260
        self.muted = set()
        self.queue = asyncio.Queue(maxsize=2*MAX_PEOPLE)
        self.budget, self.rate_stamp = 8, time.monotonic()

    def measure(self, data, now):
        self.pos = None
        if not isinstance(data, dict):
            return
        self.hear = data.get('hear') is True
        self.range = data.get('range') if data.get('range') in (140, 260, 420) else 260
        mute = data.get('mute', [])
        self.muted = {x for x in mute[:30] if type(x) is int} if isinstance(mute, list) else set()
        pos = data.get('p')
        if isinstance(pos, list) and len(pos) == 2 and all(type(n) in (int, float) and -50000 <= n <= 50000 for n in pos):
            self.pos = pos
            self.stamp = now

    def offer(self, packet):
        if self.queue.full():
            if isinstance(packet, bytes):
                return
            self.queue.get_nowait()
        self.queue.put_nowait((time.monotonic(), packet))

    async def write(self):
        while True:
            ts, packet = await self.queue.get()
            if isinstance(packet, bytes) and time.monotonic()-ts > .18:
                continue
            await self.ws.send(packet)

    def route(self, room, audio, now):
        if len(audio) != FRAME or self.pos is None or now-self.stamp > FRESH:
            return
        self.budget = min(8, self.budget + (now-self.rate_stamp)*26)
        self.rate_stamp = now
        if self.budget < 1:
            return
        self.budget -= 1
        for dst in room.values():
            if dst is self or not dst.hear or self.slot in dst.muted or dst.pos is None or now-dst.stamp > FRESH:
                continue
            reach = min(self.range, dst.range)
            distance = math.dist(self.pos, dst.pos)
            if distance >= reach:
                continue
            x = max(0, (distance-35)/(reach-35))
            gain = round(255*(1-x*x*(3-2*x)))
            if gain:
                dst.offer(bytes((self.slot, gain))+audio)


def roster(room):
    names = [[p.slot, p.nick] for p in room.values()]
    for p in room.values():
        p.offer(encode({'self': p.slot, 'people': names}))


async def handle(ws):
    if ws.request.path != '/voz':
        return await ws.close(1008)
    try:
        first = await asyncio.wait_for(ws.recv(), 6)
        data = json.loads(first) if isinstance(first, str) else None
        if not isinstance(data, dict) or data.get('v') != 1 or not isinstance(data.get('room'), str):
            return await ws.close(1008)
        code = data['room']
        if not re.fullmatch('[a-f0-9]{64}', code):
            return await ws.close(1008)
        if code not in rooms and len(rooms) >= MAX_ROOMS:
            return await ws.close(1013)
        room = rooms.setdefault(code, {})
        if len(room) >= MAX_PEOPLE:
            return await ws.close(4001, 'Sala cheia')
        name = data.get('name')
        name = name[:25] if isinstance(name, str) else ''
        name = ''.join(ch for ch in name if ch.isprintable()).strip() or 'Jogador'
        peer = Peer(ws, room, name)
    except (ValueError, TimeoutError, ConnectionClosed):
        return await ws.close(1008)
    room[peer.slot] = peer
    writer = asyncio.create_task(peer.write())
    roster(room)
    try:
        start, count = time.monotonic(), 0
        async for msg in ws:
            now = time.monotonic()
            if now-start > 1:
                start, count = now, 0
            count += 1
            if count > 80:
                return await ws.close(1008)
            if isinstance(msg, str):
                peer.measure(json.loads(msg), now)
            else:
                peer.route(room, msg, now)
    except (ValueError, ConnectionClosed):
        await ws.close(1008)
    finally:
        room.pop(peer.slot)
        for other in room.values():
            other.muted.discard(peer.slot)
        if not room:
            rooms.pop(code, None)
        else:
            roster(room)
        writer.cancel()
        await asyncio.gather(writer, return_exceptions=True)


def status(conn, request):
    if request.path in ('/', '/health'):
        return conn.respond(HTTPStatus.OK, 'TDJ voz online. Use o endereco HTTPS deste servidor no TDJ.\n')
    if request.path != '/voz':
        return conn.respond(HTTPStatus.NOT_FOUND, 'TDJ\n')


def service(host, port, context=None):
    return serve(handle, host, port, ssl=context, process_request=status, compression=None,
                 max_size=1024, max_queue=8, write_limit=16384, ping_interval=18,
                 ping_timeout=12, close_timeout=2, open_timeout=8)


async def main():
    ctx = None
    if os.getenv('TLS_CERT'):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(os.environ['TLS_CERT'], os.environ['TLS_KEY'])
    async with service(os.getenv('HOST', '127.0.0.1'), int(os.getenv('PORT', '8765')), ctx):
        print('TDJ voz ativo', flush=True)
        await asyncio.Future()


if __name__ == '__main__':
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(main())
