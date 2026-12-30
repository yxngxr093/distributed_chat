import os
from typing import Optional
from fastapi import APIRouter, Header, HTTPException, Request, status
from pydantic import BaseModel

from app.api.routers import chat as chat_router
from app.core.logger import logger
from app.core.metrics import metrics
from app.services.auth_service import login, logout, register

router = APIRouter()

AUTH_RATE_LIMIT_REQUESTS = int(os.getenv("AUTH_RATE_LIMIT_REQUESTS", "20"))
AUTH_RATE_LIMIT_WINDOW_SECONDS = int(os.getenv("AUTH_RATE_LIMIT_WINDOW_SECONDS", "60"))


class RegisterRequest(BaseModel):
    username: str
    password: str


class LoginRequest(BaseModel):
    username: str
    password: str


class LogoutRequest(BaseModel):
    token: Optional[str] = None


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


async def _enforce_auth_rate_limit(request: Request, action: str) -> None:
    ip = _client_ip(request)
    allowed = await chat_router.redis_manager.check_rate_limit(
        f"{action}:{ip}",
        limit=AUTH_RATE_LIMIT_REQUESTS,
        window_seconds=AUTH_RATE_LIMIT_WINDOW_SECONDS,
        prefix="ratelimit:auth",
    )
    if not allowed:
        metrics.rate_limit_hits += 1
        logger.warning(f"Auth rate limit exceeded for {action} from {ip}")
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many authentication attempts. Please try again shortly.",
            headers={"Retry-After": str(AUTH_RATE_LIMIT_WINDOW_SECONDS)},
        )


@router.post("/register")
async def register_endpoint(req: RegisterRequest, request: Request):
    await _enforce_auth_rate_limit(request, "register")
    result = await register(req.username, req.password)
    if result["success"]:
        logger.info(f"New user registered: {result['username']}")
        return result
    logger.warning(f"Failed registration attempt for username: {req.username}")
    raise HTTPException(
        status_code=result.get("status_code", status.HTTP_409_CONFLICT),
        detail=result["error"],
    )


@router.post("/login")
async def login_endpoint(req: LoginRequest, request: Request):
    await _enforce_auth_rate_limit(request, "login")
    result = await login(req.username, req.password)
    if result["success"]:
        logger.info(f"User logged in: {result['username']}")
        return result
    metrics.auth_failures += 1
    logger.warning(f"Failed login attempt for username: {req.username}")
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=result["error"],
    )


@router.post("/logout")
async def logout_endpoint(
    req: Optional[LogoutRequest] = None,
    authorization: Optional[str] = Header(default=None),
):
    token = None
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    elif req and req.token:
        token = req.token

    result = await logout(token or "")
    if result.get("success"):
        logger.info("User logged out successfully")
    return result
