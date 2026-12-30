import asyncio
import os
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select, text
import uvicorn

from app.api.routers import auth, chat
from app.core.logger import logger
from app.core.metrics import metrics
from app.models.database import AsyncSessionLocal, Room, cleanup_expired_sessions, init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    purged = await cleanup_expired_sessions()
    logger.info(f"Database initialized (purged {purged} expired sessions)")

    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Room))
        if not result.scalars().first():
            for room_name in ["General", "Random", "Tech", "Gaming"]:
                session.add(Room(name=room_name))
            await session.commit()

    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Room))
        rooms = result.scalars().all()
        for r in rooms:
            await chat.redis_manager.subscribe_to_room(r.name)
    await chat.redis_manager.subscribe_to_control()

    listener_task = asyncio.create_task(chat.redis_listener())
    logger.info("Redis listener started")
    try:
        yield
    finally:
        listener_task.cancel()
        try:
            await listener_task
        except asyncio.CancelledError:
            pass
        await chat.redis_manager.close()
        logger.info("Shutdown complete")


app = FastAPI(lifespan=lifespan)

app.include_router(auth.router)
app.include_router(chat.router)

if not os.path.exists("static"):
    os.makedirs("static")
app.mount("/static", StaticFiles(directory="static"), name="static")


def _read_html(path: str) -> HTMLResponse:
    with open(path, encoding="utf-8") as f:
        return HTMLResponse(content=f.read())


@app.get("/")
async def root():
    return RedirectResponse(url="/login.html")


@app.get("/health")
async def health_check():
    status_info = {"status": "ok", "database": "online", "redis": "online"}
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
    except Exception:
        raise HTTPException(status_code=503, detail="Database is offline")

    try:
        await chat.redis_manager.ping()
    except Exception:
        raise HTTPException(status_code=503, detail="Redis is offline")

    return status_info


@app.get("/metrics")
async def get_metrics():
    return metrics.snapshot(
        active_local_users=len(chat.manager.active_connections),
        active_local_sockets=len(chat.manager.socket_rooms),
    )


@app.get("/login.html")
async def login_page():
    return _read_html("static/login.html")


@app.get("/register.html")
async def register_page():
    return _read_html("static/register.html")


@app.get("/chat.html")
async def chat_page():
    return _read_html("static/chat.html")


if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=True)
