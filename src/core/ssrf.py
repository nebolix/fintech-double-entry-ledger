"""SSRF protection for outbound webhook registration and dispatch."""

import asyncio
import ipaddress
import socket
from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit

from src.core.config import get_settings
from src.core.errors import InvalidWebhookUrl

HostResolver = Callable[[str, int], Awaitable[list[str]]]

_BLOCKED_HOSTNAMES = frozenset({"localhost", "0.0.0.0"})
_BLOCKED_SUFFIXES = (".localhost", ".local", ".internal")


def _is_blocked_ip(ip_str: str) -> bool:
    addr = ipaddress.ip_address(ip_str)
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    return (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
        or not addr.is_global
    )


async def _default_resolve(hostname: str, port: int) -> list[str]:
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    return list({str(info[4][0]) for info in infos if info[4]})


async def validate_webhook_url(
    url: str,
    *,
    allow_private: bool | None = None,
    resolver: HostResolver | None = None,
) -> None:
    """Validate that a webhook URL is well-formed and does not target internal/private networks."""
    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise InvalidWebhookUrl(f"malformed webhook URL: {exc}") from exc

    if parsed.scheme not in {"http", "https"}:
        raise InvalidWebhookUrl("webhook URL scheme must be http or https")

    hostname = (parsed.hostname or "").strip().lower().rstrip(".")
    if not hostname:
        raise InvalidWebhookUrl("webhook URL must include a hostname")

    if parsed.username is not None or parsed.password is not None:
        raise InvalidWebhookUrl("webhook URL must not contain embedded credentials")

    permit_private = (
        allow_private if allow_private is not None else get_settings().webhook_allow_private_urls
    )
    if permit_private:
        return

    if hostname in _BLOCKED_HOSTNAMES or hostname.endswith(_BLOCKED_SUFFIXES):
        raise InvalidWebhookUrl(f"webhook hostname '{hostname}' is not permitted")

    # Direct IP literal check
    try:
        ipaddress.ip_address(hostname)
    except ValueError:
        pass
    else:
        if _is_blocked_ip(hostname):
            raise InvalidWebhookUrl(f"webhook IP '{hostname}' targets a non-public address")
        return

    port = parsed.port if parsed.port is not None else (443 if parsed.scheme == "https" else 80)
    resolve = resolver or _default_resolve
    try:
        addresses = await resolve(hostname, port)
    except OSError as exc:
        raise InvalidWebhookUrl(f"unable to resolve webhook host '{hostname}': {exc}") from exc

    if not addresses:
        raise InvalidWebhookUrl(f"webhook host '{hostname}' resolved to no addresses")

    for ip_str in addresses:
        try:
            blocked = _is_blocked_ip(ip_str)
        except ValueError as exc:
            raise InvalidWebhookUrl(f"invalid resolved IP '{ip_str}' for '{hostname}'") from exc
        if blocked:
            raise InvalidWebhookUrl(
                f"webhook host '{hostname}' resolves to non-public address '{ip_str}'"
            )
