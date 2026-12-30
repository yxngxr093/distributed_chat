from typing import Optional
from fastapi import APIRouter, Header, HTTPException, status
from pydantic import BaseModel

from app.core.logger import logger
from app.core.metrics import metrics
from app.services.auth_service import login, logout, register

router = APIRouter()


class RegisterRequest(BaseModel):
    username: str
    password: str


class LoginRequest(BaseModel):
    username: str
    password: str


class LogoutRequest(BaseModel):
    token: Optional[str] = None


@router.post("/register")
async def register_endpoint(req: RegisterRequest):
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
async def login_endpoint(req: LoginRequest):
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
