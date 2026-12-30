import asyncio
import datetime
import hashlib
import os
import re
import secrets
import bcrypt
from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError

from app.models.database import AsyncSessionLocal, Session, User, utcnow

TOKEN_TTL_HOURS = int(os.getenv("TOKEN_TTL_HOURS", "24"))
USERNAME_PATTERN = re.compile(r"^[a-zA-Z0-9_-]{3,32}$")
MIN_PASSWORD_LENGTH = 6
MAX_PASSWORD_LENGTH = 72  # bcrypt truncates inputs longer than 72 bytes


def hash_password(input_password: str) -> str:
    password_hash = bcrypt.hashpw(input_password.encode("utf-8"), bcrypt.gensalt())
    return password_hash.decode("utf-8")


def verify_password(input_password: str, hashed: str) -> bool:
    return bcrypt.checkpw(input_password.encode("utf-8"), hashed.encode("utf-8"))


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def validate_credentials(username: str, password: str) -> str | None:
    if not isinstance(username, str) or not USERNAME_PATTERN.match(username):
        return "Username must be 3-32 characters (letters, numbers, _ or -)"
    if not isinstance(password, str) or len(password) < MIN_PASSWORD_LENGTH:
        return f"Password must be at least {MIN_PASSWORD_LENGTH} characters"
    if len(password.encode("utf-8")) > MAX_PASSWORD_LENGTH:
        return f"Password must be at most {MAX_PASSWORD_LENGTH} bytes"
    return None


def _new_expiry() -> datetime.datetime:
    return utcnow() + datetime.timedelta(hours=TOKEN_TTL_HOURS)


async def register(input_username: str, input_password: str) -> dict:
    username = input_username.strip() if isinstance(input_username, str) else ""
    validation_error = validate_credentials(username, input_password)
    if validation_error:
        return {"success": False, "error": validation_error, "status_code": 400}

    password_hash = await asyncio.to_thread(hash_password, input_password)

    async with AsyncSessionLocal() as db_session:
        result = await db_session.execute(
            select(User).where(User.username == username)
        )
        if result.scalar_one_or_none():
            return {"success": False, "error": "Username already taken", "status_code": 409}

        new_user = User(username=username, password_hash=password_hash)
        db_session.add(new_user)

        token = secrets.token_urlsafe(32)
        new_session = Session(
            token_hash=hash_token(token),
            username=username,
            expires_at=_new_expiry(),
        )
        db_session.add(new_session)

        try:
            await db_session.commit()
        except IntegrityError:
            await db_session.rollback()
            return {"success": False, "error": "Username already taken", "status_code": 409}
        return {"success": True, "token": token, "username": username}


async def login(input_username: str, input_password: str) -> dict:
    username = input_username.strip() if isinstance(input_username, str) else ""
    if not username or not isinstance(input_password, str) or not input_password:
        return {"success": False, "error": "Invalid credentials"}

    async with AsyncSessionLocal() as db_session:
        result = await db_session.execute(
            select(User).where(User.username == username)
        )
        found_user = result.scalar_one_or_none()
        if not found_user:
            return {"success": False, "error": "Invalid credentials"}

        is_valid = await asyncio.to_thread(
            verify_password, input_password, found_user.password_hash
        )
        if not is_valid:
            return {"success": False, "error": "Invalid credentials"}

        token = secrets.token_urlsafe(32)
        new_session = Session(
            token_hash=hash_token(token),
            username=found_user.username,
            expires_at=_new_expiry(),
        )
        db_session.add(new_session)
        await db_session.commit()

        return {"success": True, "token": token, "username": found_user.username}


async def validate_token(token: str) -> dict:
    if not isinstance(token, str) or not token:
        return {"success": False, "error": "Invalid token"}

    token_digest = hash_token(token)
    async with AsyncSessionLocal() as db_session:
        result = await db_session.execute(
            select(Session).where(Session.token_hash == token_digest)
        )
        found_session = result.scalar_one_or_none()

        if not found_session:
            return {"success": False, "error": "Invalid token"}

        if found_session.expires_at <= utcnow():
            await db_session.execute(
                delete(Session).where(Session.id == found_session.id)
            )
            await db_session.commit()
            return {"success": False, "error": "Token expired"}

        return {"success": True, "username": found_session.username}


async def logout(token: str) -> dict:
    if not isinstance(token, str) or not token:
        return {"success": True}

    token_digest = hash_token(token)
    async with AsyncSessionLocal() as db_session:
        await db_session.execute(
            delete(Session).where(Session.token_hash == token_digest)
        )
        await db_session.commit()
        return {"success": True}
