import datetime
import os
from sqlalchemy import Column, DateTime, Index, Integer, String, delete, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./chat.db")
SQL_ECHO = os.getenv("SQL_ECHO", "false").lower() in ("1", "true", "yes")

engine = create_async_engine(DATABASE_URL, echo=SQL_ECHO)

AsyncSessionLocal = sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)

Base = declarative_base()


def utcnow() -> datetime.datetime:
    """Naive UTC timestamp matching TIMESTAMP WITHOUT TIME ZONE columns."""
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


class Message(Base):
    __tablename__ = "messages"
    __table_args__ = (Index("ix_messages_room_id", "room", "id"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    username = Column(String, nullable=False)
    text = Column(String(500), nullable=False)
    room = Column(String, index=True, nullable=False)
    timestamp = Column(DateTime, default=utcnow, index=True)


class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, autoincrement=True)
    username = Column(String, unique=True, index=True, nullable=False)
    password_hash = Column(String, nullable=False)
    created_at = Column(DateTime, default=utcnow)


class Session(Base):
    __tablename__ = "sessions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    token_hash = Column(String(64), unique=True, index=True, nullable=False)
    username = Column(String, index=True, nullable=False)
    created_at = Column(DateTime, default=utcnow, nullable=False)
    expires_at = Column(DateTime, index=True, nullable=False)


class Room(Base):
    __tablename__ = "rooms"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String, unique=True, nullable=False)
    created_at = Column(DateTime, default=utcnow)


def _sync_init_and_migrate(sync_conn) -> None:
    inspector = inspect(sync_conn)
    if inspector.has_table("sessions"):
        cols = {col["name"] for col in inspector.get_columns("sessions")}
        # Legacy schema stored plaintext `token` without `expires_at`.
        # Sessions are ephemeral, so recreate only the sessions table cleanly.
        if "token_hash" not in cols or "expires_at" not in cols:
            Session.__table__.drop(sync_conn, checkfirst=True)
    Base.metadata.create_all(sync_conn)
    if inspector.has_table("messages"):
        existing_indexes = {idx["name"] for idx in inspector.get_indexes("messages")}
        if "ix_messages_room_id" not in existing_indexes:
            sync_conn.execute(text("CREATE INDEX IF NOT EXISTS ix_messages_room_id ON messages (room, id)"))


async def init_db() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(_sync_init_and_migrate)


async def cleanup_expired_sessions() -> int:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            delete(Session).where(Session.expires_at <= utcnow())
        )
        await session.commit()
        return result.rowcount or 0
