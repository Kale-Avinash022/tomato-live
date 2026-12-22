import uuid

import asyncpg
from fastapi import APIRouter, Depends

from ..config import settings
from ..errors import ApiError, conflict, unauthorized
from ..infra import infra
from ..ratelimit import rate_limit
from ..schemas import LoginIn, RegisterIn
from ..security import create_token, hash_password, verify_password

router = APIRouter(prefix="/api/auth", tags=["auth"])
_limit = rate_limit("auth", lambda: settings.rl_auth_ip, per="ip")


@router.post("/register", status_code=201, dependencies=[Depends(_limit)])
async def register(body: RegisterIn):
    uid = str(uuid.uuid4())
    if body.role == "restaurant" and (body.lat is None or body.lng is None):
        raise ApiError(422, "VALIDATION_ERROR", "Restaurants must provide lat and lng")
    pw = await hash_password(body.password)
    try:
        async with infra.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO users(id, role, name, email, password_hash, lat, lng) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                    uid, body.role, body.name, body.email.lower(), pw, body.lat, body.lng)
                if body.role == "rider":
                    await conn.execute("INSERT INTO riders(id, capacity) VALUES ($1,$2)", uid, body.capacity)
    except asyncpg.UniqueViolationError:
        raise conflict("EMAIL_TAKEN", "An account with this email already exists")
    return {"id": uid, "role": body.role, "access_token": create_token(uid, body.role), "token_type": "bearer"}


@router.post("/login", dependencies=[Depends(_limit)])
async def login(body: LoginIn):
    row = await infra.pool.fetchrow("SELECT id, role, password_hash FROM users WHERE email=$1", body.email.lower())
    if not row or not await verify_password(body.password, row["password_hash"]):
        raise unauthorized("Invalid email or password")
    return {"id": str(row["id"]), "role": row["role"], "access_token": create_token(str(row["id"]), row["role"]), "token_type": "bearer"}
