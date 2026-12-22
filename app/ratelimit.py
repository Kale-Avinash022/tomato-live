"""Fixed-window rate limiter on Redis. Fails open if Redis is unavailable."""
import time

from fastapi import Request

from .errors import ApiError
from .infra import infra


def rate_limit(bucket: str, limit_getter, per: str = "user", window_s: int = 60):
    async def dep(request: Request):
        limit = limit_getter()
        if limit <= 0:
            return
        if per == "ip":
            ident = request.client.host if request.client else "unknown"
        else:
            p = getattr(request.state, "principal", None)
            ident = p.id if p else (request.client.host if request.client else "unknown")
        window = int(time.time() // window_s)
        key = f"rl:{bucket}:{ident}:{window}"
        try:
            n = await infra.redis.incr(key)
            if n == 1:
                await infra.redis.expire(key, window_s + 1)
        except Exception:
            return
        if n > limit:
            retry = window_s - int(time.time()) % window_s
            raise ApiError(429, "RATE_LIMITED", f"Rate limit exceeded ({limit}/{window_s}s)", headers={"Retry-After": str(retry)})

    return dep
