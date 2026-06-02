"""
User Sync WebSocket Relay Server.
Все подключённые клиенты видят друг друга.

pip install websockets
python usersync_server.py

Railway/Render: автоматически запускается, порт из $PORT.
"""

import asyncio
import json
import time
import os

try:
    from websockets.asyncio.server import serve
    LEGACY = False
except ImportError:
    import websockets
    LEGACY = True

clients = {}
TTL = 15


async def broadcast_roster():
    now = time.time()
    expired = [ws for ws, info in clients.items() if now - info["last_seen"] > TTL]
    for ws in expired:
        del clients[ws]

    roster = list({info["name"] for info in clients.values()})
    msg = json.dumps({"t": "s", "p": [{"n": name, "i": name.lower()} for name in roster]})

    for ws in list(clients.keys()):
        try:
            await ws.send(msg)
        except Exception:
            clients.pop(ws, None)


async def handler(ws, path=None):
    try:
        async for message in ws:
            try:
                data = json.loads(message)
            except (json.JSONDecodeError, TypeError):
                continue

            ptype = data.get("t", "")
            name = data.get("n", "").strip()
            if not name:
                continue

            clients[ws] = {"name": name, "last_seen": time.time()}

            if ptype in ("h", "u"):
                await broadcast_roster()
    except Exception:
        pass
    finally:
        clients.pop(ws, None)
        await broadcast_roster()


async def health_check(path, request_headers):
    if request_headers.path == "/":
        return (200, [("Content-Type", "text/plain")], b"ok\n")
    return None


async def main():
    port = int(os.environ.get("PORT", 7700))
    host = "0.0.0.0"
    print(f"[UserSync Relay] listening on {host}:{port}")

    if LEGACY:
        async with websockets.serve(handler, host, port, process_request=health_check):
            await asyncio.get_event_loop().create_future()
    else:
        async with serve(handler, host, port, process_request=health_check):
            await asyncio.get_running_loop().create_future()


if name == "main":
    asyncio.run(main())
