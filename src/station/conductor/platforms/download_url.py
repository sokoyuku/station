import asyncio
import ipaddress
import socket
from urllib.parse import urljoin, urlparse

import aiohttp


def _host_allowed(platform, host):
    host = (host or "").strip().lower().rstrip(".")
    if not host:
        return False
    if platform == "discord":
        return (
            host == "cdn.discordapp.com"
            or host == "media.discordapp.net"
            or host == "cdn.discord.com"
            or host.endswith(".discordapp.com")
            or host.endswith(".discordapp.net")
            or host.endswith(".discord.com")
        )
    if platform == "qq":
        return (
            host == "qq.com"
            or host == "qq.com.cn"
            or host.endswith(".qq.com")
            or host.endswith(".qq.com.cn")
            or host.endswith(".qpic.cn")
            or host.endswith(".gtimg.cn")
            or host.endswith(".qlogo.cn")
        )
    return False


_METADATA_IPS = {
    ipaddress.ip_address("169.254.169.254"),
    ipaddress.ip_address("100.100.100.200"),
    ipaddress.ip_address("fd00:ec2::254"),
}


def _public_ip(raw):
    text = str(raw).split("%", 1)[0]
    try:
        addr = ipaddress.ip_address(text)
    except ValueError:
        return False
    if addr.version == 6 and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    if addr in _METADATA_IPS:
        return False
    if addr.version == 4 and addr in ipaddress.ip_network("198.18.0.0/15"):
        return True
    return not (
        addr.is_loopback
        or addr.is_private
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_unspecified
        or addr.is_reserved
    )


def _parse_addr(raw):
    text = str(raw).split("%", 1)[0]
    try:
        addr = ipaddress.ip_address(text)
    except ValueError:
        return None
    if addr.version == 6 and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    return addr


def _loopback_host(host):
    host = (host or "").strip().lower().rstrip(".")
    if host == "localhost":
        return True
    addr = _parse_addr(host)
    return addr is not None and addr.is_loopback


def _dangerous(addr):
    if addr is None or addr in _METADATA_IPS:
        return True
    return addr.is_link_local or addr.is_multicast or addr.is_unspecified


def _origin(parsed):
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    port = parsed.port
    if port is None:
        port = 443 if parsed.scheme.lower() == "https" else 80
    return parsed.scheme.lower(), host, port


def _same_origin(parsed, api_base):
    base = urlparse((api_base or "").strip())
    if base.scheme not in ("http", "https") or not base.hostname:
        return False
    if parsed.scheme.lower() != base.scheme.lower() or _origin(parsed)[2] != _origin(base)[2]:
        return False
    if _origin(parsed) == _origin(base):
        return True
    return _loopback_host(parsed.hostname) and _loopback_host(base.hostname)


def _base_is_operator_local(api_base):
    base = urlparse((api_base or "").strip())
    if base.scheme not in ("http", "https") or not base.hostname:
        return False
    if _loopback_host(base.hostname):
        return True
    addr = _parse_addr(base.hostname)
    if addr is None or _dangerous(addr):
        return False
    return bool(addr.is_private)


def _local_target_ok(addr, api_base):
    if _dangerous(addr) or addr is None:
        return False
    base = urlparse((api_base or "").strip())
    if _loopback_host(base.hostname):
        return bool(addr.is_loopback)
    base_addr = _parse_addr(base.hostname)
    return base_addr is not None and addr == base_addr


async def _resolved(parsed):
    port = parsed.port
    if port is None:
        port = 443 if parsed.scheme == "https" else 80
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(parsed.hostname, port, type=socket.SOCK_STREAM)
    except OSError:
        return []
    return infos


class _PinnedResolver:
    def __init__(self, host, ips):
        self._host = (host or "").strip("[]").lower().rstrip(".")
        self._ips = list(ips)

    async def resolve(self, host, port=0, family=socket.AF_UNSPEC):
        name = (host or "").strip("[]").lower().rstrip(".")
        if name != self._host:
            raise OSError("download host mismatch")
        rows = []
        for ip in self._ips:
            fam = socket.AF_INET6 if ":" in str(ip) else socket.AF_INET
            if family not in (socket.AF_UNSPEC, 0, fam):
                continue
            rows.append({
                "hostname": host,
                "host": ip,
                "port": port,
                "family": fam,
                "proto": socket.IPPROTO_TCP,
                "flags": socket.AI_NUMERICHOST,
            })
        if not rows:
            raise OSError("download address is not allowed")
        return rows

    async def close(self):
        return None


async def allowed_platform_download_url(platform, raw, api_base=""):
    parsed = urlparse((raw or "").strip())
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    same = _same_origin(parsed, api_base)
    if not same and not _host_allowed(platform, parsed.hostname):
        return None
    local_origin = same and _base_is_operator_local(api_base)
    infos = await _resolved(parsed)
    if not infos:
        return None
    ips = []
    for info in infos:
        ip = info[4][0]
        addr = _parse_addr(ip)
        if local_origin:
            if not _local_target_ok(addr, api_base):
                return None
        elif not _public_ip(ip):
            return None
        if ip not in ips:
            ips.append(ip)
    return ips or None


async def pinned_get(url, ips, *, headers=None, timeout=None, read_limit=None):
    parsed = urlparse(url)
    connector = aiohttp.TCPConnector(resolver=_PinnedResolver(parsed.hostname, ips))
    async with aiohttp.ClientSession(connector=connector, trust_env=False) as session:
        async with session.get(url, headers=headers or {}, allow_redirects=False, timeout=timeout) as resp:
            status = int(resp.status)
            location = (resp.headers.get("Location") or "").strip()
            content_length = resp.headers.get("Content-Length")
            if status in (301, 302, 303, 307, 308) or status != 200:
                return status, location, content_length, b""
            if read_limit is None:
                body = await resp.read()
            else:
                body = await resp.content.read(read_limit)
            return status, location, content_length, body


def redirect_target(current, location):
    return urljoin(current, location)
