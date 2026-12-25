"""WebSocket gateway (ЛР5), services gateway-a and gateway-b: `python -m app.serve app.gateway:app`.

O5.1  before accept(): Origin must be CLIENT_ORIGIN and the one-time ticket must be fresh; the
      user is taken from the ticket, never from the client;
O5.2  every gateway reads ALL messages of the `notifications` topic in its OWN consumer group
      (GROUP_ID = gateway-a / gateway-b) and sends each one to the connections of its user that
      this instance holds; a client on the other gateway gets it from the other gateway;
      "session.closed" (logout) closes the connections of that session with 1008;
O6.3  on SIGTERM every connection is closed with 1012 (service restart), the client reconnects
      to the other gateway and catches up from the feed (O5.3).
"""

import asyncio
import contextlib
import json
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from aiokafka.structs import ConsumerRecord
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from . import broker, config, db, metrics, middleware, problems, serve
from .api import service
from .jsonlog import log
from .services import notifications


@dataclass(eq=False)
class Connection:
    socket: WebSocket
    user_id: str
    session_id: str
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


connections: dict[str, set[Connection]] = defaultdict(set)  # user_id -> connections held HERE
_stop = asyncio.Event()


async def send(conn: Connection, message: dict) -> None:
    """A slow client must not hold the reader: 2 s to take the frame, otherwise it is dropped."""
    try:
        async with conn.lock:
            await asyncio.wait_for(conn.socket.send_text(json.dumps(message, ensure_ascii=False)), timeout=2)
    except Exception:  # noqa: BLE001 - a broken or slow connection is closed, the client recovers
        await close(conn, 1011, "send failed")


async def close(conn: Connection, code: int, reason: str) -> None:
    connections[conn.user_id].discard(conn)
    with contextlib.suppress(Exception):
        await conn.socket.close(code=code, reason=reason)


async def on_message(record: ConsumerRecord) -> None:
    event = json.loads(record.value)
    data = event.get("data", {})
    mine = list(connections.get(data.get("user_id", ""), ()))
    if event.get("type", "").endswith("session.closed"):
        for conn in mine:
            if conn.session_id == data.get("session_id"):
                await close(conn, 1008, "session closed")
        log("ws.session_closed", user_id=data.get("user_id"), closed=len(mine))
        return
    message = {key: data[key] for key in ("position", "kind", "payload", "created_at")}
    await asyncio.gather(*(send(conn, message) for conn in mine))


async def read_forever() -> None:
    """Keep reading even if the broker is not up yet or restarts; old messages are not replayed
    to new connections ("latest") - a client catches up from the feed instead."""
    while not _stop.is_set():
        try:
            await broker.consume(config.NOTIFY_TOPIC, config.GROUP_ID, on_message, _stop, offset_reset="latest")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the reader must survive any error and retry
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)


async def close_all(code: int, reason: str) -> None:
    every = [conn for conns in connections.values() for conn in conns]
    await asyncio.gather(*(close(conn, code, reason) for conn in every))
    log("ws.closed_all", code=code, count=len(every))


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=4)
    loop = asyncio.get_running_loop()
    serve.on_drain(lambda: loop.call_soon_threadsafe(lambda: loop.create_task(close_all(1012, "service restart"))))
    reader = asyncio.create_task(read_forever())
    log("gateway.started")
    yield
    _stop.set()
    reader.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await reader
    await close_all(1012, "service restart")
    await db.close_pool()
    log("gateway.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
problems.install(app)
app.include_router(service.router)
app.include_router(metrics.router)


async def heartbeat(conn: Connection) -> None:
    """Д5.5: a ping frame every HEARTBEAT_S keeps the idle connection open through nginx."""
    while True:
        await asyncio.sleep(config.HEARTBEAT_S)
        await send(conn, {"type": "ping"})


@app.websocket("/v1/ws")
async def notifications_channel(socket: WebSocket) -> None:
    if socket.headers.get("origin") != config.CLIENT_ORIGIN:
        log("ws.refused", reason="origin")
        await socket.close(code=1008)  # before accept(): the handshake gets 403
        return
    owner = await notifications.use_ticket(socket.query_params.get("ticket", ""))
    if owner is None:
        log("ws.refused", reason="ticket")
        await socket.close(code=1008)
        return

    await socket.accept()
    conn = Connection(socket, owner["user_id"], owner["session_id"])
    connections[conn.user_id].add(conn)
    log("ws.opened", user_id=conn.user_id)
    beat = asyncio.create_task(heartbeat(conn))
    try:
        while True:
            await socket.receive_text()  # the client sends nothing important; this notices a disconnect
    except WebSocketDisconnect, RuntimeError:
        pass
    finally:
        beat.cancel()
        connections[conn.user_id].discard(conn)
        log("ws.closed", user_id=conn.user_id)
