import asyncio
import hashlib
import hmac
import os
import time
from dataclasses import dataclass

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from .config import settings
from .errors import forbidden, unauthorized

ROLES = ("customer", "restaurant", "rider", "admin")
bearer = HTTPBearer(auto_error=False, description="JWT from /api/auth/login (or from /api/eval/actors)")


@dataclass
class Principal:
    id: str
    role: str


def create_token(user_id: str, role: str, ttl: int | None = None) -> str:
    now = int(time.time())
    return jwt.encode(
        {"sub": str(user_id), "role": role, "iat": now, "exp": now + (ttl or settings.jwt_ttl_seconds)},
        settings.jwt_secret,
        algorithm="HS256",
    )


def decode_token(token: str) -> Principal:
    try:
        claims = jwt.decode(token, settings.jwt_secret, algorithms=["HS256"])
        role = claims["role"]
        if role not in ROLES:
            raise ValueError("bad role")
        return Principal(id=str(claims["sub"]), role=role)
    except Exception:
        raise unauthorized("Invalid or expired token")


# Passwords: scrypt from the standard library (no extra dependency).
def _scrypt(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1, dklen=32)


def hash_password_sync(password: str) -> str:
    salt = os.urandom(16)
    return f"scrypt${salt.hex()}${_scrypt(password, salt).hex()}"


def verify_password_sync(password: str, stored: str | None) -> bool:
    if not stored:
        return False
    try:
        _, salt_hex, digest_hex = stored.split("$")
        return hmac.compare_digest(_scrypt(password, bytes.fromhex(salt_hex)).hex(), digest_hex)
    except Exception:
        return False


async def hash_password(password: str) -> str:
    return await asyncio.to_thread(hash_password_sync, password)


async def verify_password(password: str, stored: str | None) -> bool:
    return await asyncio.to_thread(verify_password_sync, password, stored)


async def current_principal(request: Request, creds: HTTPAuthorizationCredentials | None = Depends(bearer)) -> Principal:
    if creds is None:
        raise unauthorized("Missing bearer token")
    principal = decode_token(creds.credentials)
    request.state.principal = principal
    return principal


def require_roles(*roles: str):
    async def dep(p: Principal = Depends(current_principal)) -> Principal:
        if p.role not in roles:
            raise forbidden(f"Requires role: {', '.join(roles)}")
        return p

    return dep
