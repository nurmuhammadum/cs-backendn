"""
CS Remake - Real vaqtli LOBBY backend (Python + WebSocket)
=============================================================
Bu server o'yindagi "CREATE SERVER" / "JOIN SERVER" tizimini
localStorage o'rniga HAQIQIY tarmoq orqali ishlatadi.

Har bir ulangan brauzer shu Python serveriga WebSocket orqali
ulanadi. Kimdir server yaratsa -> hammaga broadcast qilinadi.
Kimdir join qilsa -> parol shu yerda (serverda) tekshiriladi,
shuning uchun boshqa qurilmadagi odam ham bir xil ro'yxatni ko'radi.

O'RNATISH:
    pip install websockets

ISHGA TUSHIRISH:
    python server.py
    (standart port: 8765, PORT muhit o'zgaruvchisi orqali o'zgartirish mumkin)
"""

import asyncio
import json
import os
import time
import uuid

import websockets
from websockets.server import serve

# server_id -> {id, name, password, botCount, owner, createdAt, playerCount}
SERVERS: dict[str, dict] = {}

# ulangan mijozlar: websocket -> {"nickname": str, "serverId": str|None}
CLIENTS: dict = {}


def public_server(s: dict) -> dict:
    """Parolni hech qachon hammaga yubormaymiz - faqat join paytida serverda tekshiramiz."""
    return {
        "id": s["id"],
        "name": s["name"],
        "owner": s["owner"],
        "botCount": s["botCount"],
        "createdAt": s["createdAt"],
        "playerCount": s["playerCount"],
        "hasPassword": bool(s["password"]),
    }


async def broadcast_server_list():
    if not CLIENTS:
        return
    payload = json.dumps({
        "type": "server_list",
        "servers": [public_server(s) for s in SERVERS.values()],
    })
    await asyncio.gather(
        *[ws.send(payload) for ws in list(CLIENTS.keys())],
        return_exceptions=True,
    )


async def broadcast_to_room(server_id: str, message: dict, exclude=None):
    payload = json.dumps(message)
    targets = [
        ws for ws, info in CLIENTS.items()
        if info.get("serverId") == server_id and ws is not exclude
    ]
    if targets:
        await asyncio.gather(*[ws.send(payload) for ws in targets], return_exceptions=True)


async def handle_client(ws):
    CLIENTS[ws] = {"nickname": "Player", "serverId": None}
    try:
        # Ulanganda darhol joriy server ro'yxatini yuboramiz
        await ws.send(json.dumps({
            "type": "server_list",
            "servers": [public_server(s) for s in SERVERS.values()],
        }))

        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            mtype = msg.get("type")

            # --- Nikneym ro'yxatdan o'tkazish ---
            if mtype == "register":
                CLIENTS[ws]["nickname"] = str(msg.get("nickname", "Player"))[:16]

            # --- Yangi server yaratish ---
            elif mtype == "create_server":
                name = str(msg.get("name", ""))[:24].strip()
                password = str(msg.get("password", ""))
                owner = CLIENTS[ws]["nickname"]
                if not name or not password:
                    await ws.send(json.dumps({"type": "error", "context": "create_server", "message": "Nom yoki parol bo'sh"}))
                    continue
                sid = "srv_" + uuid.uuid4().hex[:10]
                SERVERS[sid] = {
                    "id": sid, "name": name, "password": password,
                    "botCount": 0, "owner": owner,
                    "createdAt": int(time.time() * 1000), "playerCount": 1,
                }
                CLIENTS[ws]["serverId"] = sid
                await ws.send(json.dumps({"type": "server_created", "server": public_server(SERVERS[sid])}))
                await broadcast_server_list()

            # --- Serverga qo'shilish (parol shu yerda, serverda tekshiriladi) ---
            elif mtype == "join_server":
                sid = msg.get("id")
                password = str(msg.get("password", ""))
                s = SERVERS.get(sid)
                if not s:
                    await ws.send(json.dumps({"type": "join_result", "ok": False, "message": "Server topilmadi (o'chirilgan bo'lishi mumkin)"}))
                    continue
                if s["password"] != password:
                    await ws.send(json.dumps({"type": "join_result", "ok": False, "message": "Parol xato!"}))
                    continue
                CLIENTS[ws]["serverId"] = sid
                s["playerCount"] += 1
                await ws.send(json.dumps({"type": "join_result", "ok": True, "server": public_server(s)}))
                await broadcast_to_room(sid, {
                    "type": "player_joined",
                    "nickname": CLIENTS[ws]["nickname"],
                }, exclude=ws)
                await broadcast_server_list()

            # --- Bot sonini yangilash (hammaga bildirish) ---
            elif mtype == "update_bot_count":
                sid = CLIENTS[ws].get("serverId")
                s = SERVERS.get(sid)
                if s:
                    s["botCount"] = int(msg.get("botCount", s["botCount"]))
                    await broadcast_server_list()

            # --- O'yinchi holati (pozitsiya/burilish/jamoa) - xonadagilarga relay ---
            elif mtype == "player_state":
                sid = CLIENTS[ws].get("serverId")
                if sid:
                    msg["nickname"] = CLIENTS[ws]["nickname"]
                    await broadcast_to_room(sid, msg, exclude=ws)

            # --- Otish / zarba hodisalari - xonadagilarga relay ---
            elif mtype in ("shoot_event", "hit_event", "player_died"):
                sid = CLIENTS[ws].get("serverId")
                if sid:
                    msg["from"] = CLIENTS[ws]["nickname"]
                    await broadcast_to_room(sid, msg, exclude=ws)

            # --- Serverdan chiqish ---
            elif mtype == "leave_server":
                sid = CLIENTS[ws].get("serverId")
                if sid and sid in SERVERS:
                    SERVERS[sid]["playerCount"] -= 1
                    if SERVERS[sid]["playerCount"] <= 0:
                        del SERVERS[sid]
                    else:
                        await broadcast_to_room(sid, {"type": "player_left", "nickname": CLIENTS[ws]["nickname"]})
                CLIENTS[ws]["serverId"] = None
                await broadcast_server_list()

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        info = CLIENTS.pop(ws, None)
        if info and info.get("serverId"):
            sid = info["serverId"]
            if sid in SERVERS:
                SERVERS[sid]["playerCount"] -= 1
                if SERVERS[sid]["playerCount"] <= 0:
                    del SERVERS[sid]
                else:
                    await broadcast_to_room(sid, {"type": "player_left", "nickname": info["nickname"]})
            await broadcast_server_list()


async def main():
    port = int(os.environ.get("PORT", 8765))
    async with serve(handle_client, "0.0.0.0", port, ping_interval=20, ping_timeout=20):
        print(f"CS Remake lobby-server ishga tushdi: ws://0.0.0.0:{port}")
        await asyncio.Future()  # abadiy ishlaydi


if __name__ == "__main__":
    asyncio.run(main())
