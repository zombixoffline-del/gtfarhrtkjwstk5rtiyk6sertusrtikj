import asyncio, websockets

clients = {"agent": None, "admin": None}
lock = asyncio.Lock()
paired = False

async def pipe(src, dst):
    try:
        async for msg in src:
            await dst.send(msg)
    except Exception:
        pass

async def try_pair():
    global paired
    if paired:
        return
    a, b = clients["agent"], clients["admin"]
    if a and b:
        paired = True
        print("[relay] PAIRED agent <-> admin")
        asyncio.create_task(pipe(a, b))
        asyncio.create_task(pipe(b, a))

async def handler(ws):
    global paired
    role = None
    try:
        role = (await asyncio.wait_for(ws.recv(), 5)).strip()
    except Exception:
        await ws.close()
        return
    if role not in ("agent", "admin"):
        await ws.close()
        return

    async with lock:
        old = clients[role]
        if old:
            try:
                await old.close()
            except Exception:
                pass
            print(f"[relay] {role} reconnected (old closed)")
        clients[role] = ws
        print(f"[relay] {role} connected")
        await try_pair()

    try:
        await ws.wait_closed()
    except Exception:
        pass
    finally:
        async with lock:
            if clients[role] is ws:
                clients[role] = None
                if paired:
                    paired = False
                    other_role = "admin" if role == "agent" else "agent"
                    other = clients[other_role]
                    if other:
                        try:
                            await other.close()
                        except Exception:
                            pass
                print(f"[relay] {role} disconnected")

async def main():
    async with websockets.serve(handler, "0.0.0.0", 9999):
        print("[relay] listening on 0.0.0.0:9999")
        await asyncio.Future()

asyncio.run(main())
