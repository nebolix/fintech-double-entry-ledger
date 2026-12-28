"""Zero-dependency async Redis RESP2 token-bucket rate limiter."""

import asyncio
import math
import time
from typing import Any
from urllib.parse import urlsplit

_TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_sec = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
    tokens = capacity
    ts = now
end
local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * refill_per_sec)
local allowed = 0
local remaining = 0
local reset_epoch = now
if tokens >= 1 then
    tokens = tokens - 1
    allowed = 1
    remaining = math.floor(tokens)
    reset_epoch = math.ceil(now + ((capacity - tokens) / refill_per_sec))
else
    allowed = 0
    remaining = 0
    reset_epoch = math.ceil(now + ((1 - tokens) / refill_per_sec))
end
redis.call('HMSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, math.max(60, math.ceil((capacity / refill_per_sec) * 2)))
return {allowed, remaining, reset_epoch}
""".strip()


def _encode_resp_command(*parts: str) -> bytes:
    buf = [f"*{len(parts)}\r\n".encode("ascii")]
    for part in parts:
        raw = part.encode("utf-8")
        buf.append(f"${len(raw)}\r\n".encode("ascii"))
        buf.append(raw + b"\r\n")
    return b"".join(buf)


async def _read_resp_value(reader: asyncio.StreamReader) -> Any:
    line = await reader.readline()
    if not line:
        raise OSError("unexpected EOF from Redis server")
    prefix = line[:1]
    body = line[1:].rstrip(b"\r\n")
    if prefix == b"+":
        return body.decode("utf-8", errors="replace")
    if prefix == b"-":
        raise ValueError(f"Redis error: {body.decode('utf-8', errors='replace')}")
    if prefix == b":":
        return int(body)
    if prefix == b"$":
        length = int(body)
        if length == -1:
            return None
        data = await reader.readexactly(length + 2)
        return data[:-2].decode("utf-8", errors="replace")
    if prefix == b"*":
        count = int(body)
        if count == -1:
            return None
        return [await _read_resp_value(reader) for _ in range(count)]
    raise ValueError(f"unsupported RESP prefix: {prefix!r}")


class RedisTokenBucketLimiter:
    """Distributed token-bucket rate limiter backed by Redis EVAL over raw RESP2."""

    def __init__(self, timeout_seconds: float = 1.0) -> None:
        self._timeout = timeout_seconds

    async def allow(
        self,
        key: str,
        *,
        rpm: int,
        burst: int,
        redis_url: str,
        now: float | None = None,
    ) -> tuple[bool, int, int]:
        parsed = urlsplit(redis_url)
        if parsed.scheme != "redis":
            raise ValueError(f"unsupported REDIS_URL scheme: {parsed.scheme!r}")
        host = parsed.hostname or "localhost"
        port = parsed.port or 6379
        password = parsed.password
        db_str = parsed.path.lstrip("/")
        db = int(db_str) if db_str.isdigit() else 0

        current = time.time() if now is None else now
        refill_per_sec = max(rpm, 1) / 60.0
        capacity = float(max(burst, 1))
        redis_key = f"ledger:ratelimit:{key}"

        async def _execute() -> tuple[bool, int, int]:
            reader, writer = await asyncio.open_connection(host, port)
            try:
                if password:
                    writer.write(_encode_resp_command("AUTH", password))
                    await writer.drain()
                    await _read_resp_value(reader)
                if db != 0:
                    writer.write(_encode_resp_command("SELECT", str(db)))
                    await writer.drain()
                    await _read_resp_value(reader)

                writer.write(
                    _encode_resp_command(
                        "EVAL",
                        _TOKEN_BUCKET_LUA,
                        "1",
                        redis_key,
                        f"{capacity:.6f}",
                        f"{refill_per_sec:.6f}",
                        f"{current:.6f}",
                    )
                )
                await writer.drain()
                reply = await _read_resp_value(reader)
                if not isinstance(reply, list) or len(reply) != 3:
                    raise ValueError(f"unexpected Redis EVAL reply: {reply!r}")
                allowed = bool(int(reply[0]))
                remaining = max(0, int(reply[1]))
                reset_epoch = int(math.ceil(float(reply[2])))
                return allowed, remaining, reset_epoch
            finally:
                writer.close()
                await writer.wait_closed()

        return await asyncio.wait_for(_execute(), timeout=self._timeout)


redis_rate_limiter = RedisTokenBucketLimiter()
