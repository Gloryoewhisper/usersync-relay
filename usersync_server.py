"""
User Sync WebSocket Relay Server.
Минимальный relay — все подключённые клиенты видят друг друга.

Установка:  pip install websockets
Запуск:     python usersync_server.py
Хостинг:    Render.com (бесплатно), Railway, Fly.io, или любой VPS

Порт по умолчанию: 7700
"""

import asyncio
import json
import time
from websockets.asyncio.server import serve

# {ws_connection: {"name": str, "last_seen": float}}
clients = {}
TTL = 15  # секунд без heartbeat → удаляем


async def broadcast_roster():
    """Отправляет всем клиентам актуальный список онлайн-юзеров."""
    now = time.time()
    # Cleanup expired
    expired = [ws for ws, info in clients.items() if now - info["last_seen"] > TTL]
    for ws in expired:
        del clients[ws]

    roster = list({info["name"] for info in clients.values()})
    msg = json.dumps({"t": "s", "p": [{"n": name, "i": name.lower()} for name in roster]})

    # Send to all connected
    for ws in list(clients.keys()):
        try:
            await ws.send(msg)
        except Exception:
            clients.pop(ws, None)


async def handler(ws):
    """Обрабатывает одно WebSocket-соединение."""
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


async def main():
    import os
    port = int(os.environ.get("PORT", 7700))
    print(f"[UserSync Relay] listening on 0.0.0.0:{port}")
    async with serve(handler, "0.0.0.0", port):
        await asyncio.get_running_loop().create_future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
