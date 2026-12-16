import asyncio

import aiohttp

from station.runtime import values


def connect_timeout_s():
    return values.connect_timeout_seconds


def io_timeout_s():
    return values.io_timeout_seconds


def long_io_timeout_s():
    return values.long_io_timeout_seconds


def turn_timeout_s():
    return values.turn_timeout_seconds


def stream_idle_timeout_s():
    return values.stream_idle_timeout_seconds


def ws_read_timeout_s():
    return values.ws_read_timeout_seconds


def process_stop_timeout_s():
    return values.process_stop_timeout_seconds


def lock_timeout_s():
    return values.lock_timeout_seconds


def db_timeout_s():
    return values.db_timeout_seconds


def idle_wait_timeout_s():
    return values.idle_wait_timeout_seconds


def drain_timeout_s():
    return values.drain_timeout_seconds


def http_timeout(total=None, sock_read=None):
    if total is None:
        total = long_io_timeout_s()
    read = total if sock_read is None else sock_read
    connect = min(connect_timeout_s(), total)
    return aiohttp.ClientTimeout(
        total=total,
        connect=connect,
        sock_connect=connect,
        sock_read=read,
    )


def ws_timeout(sock_read=None):
    if sock_read is None:
        sock_read = ws_read_timeout_s()
    connect = connect_timeout_s()
    return aiohttp.ClientTimeout(
        total=None,
        connect=connect,
        sock_connect=connect,
        sock_read=sock_read,
    )


class DeadlineExceeded(TimeoutError):
    pass


async def wait(awaitable, timeout, where):
    try:
        return await asyncio.wait_for(awaitable, timeout=timeout)
    except asyncio.TimeoutError as exc:
        raise DeadlineExceeded("%s timed out after %ss" % (where, timeout)) from exc


async def read_line(stream, where, timeout=None):
    if timeout is None:
        timeout = turn_timeout_s()
    return await wait(stream.readline(), timeout, where)


async def read_some(stream, n, where, timeout=None):
    if timeout is None:
        timeout = turn_timeout_s()
    return await wait(stream.read(n), timeout, where)


class BoundedLock:
    def __init__(self, *, where, timeout=None):
        self._lock = asyncio.Lock()
        self._where = where
        self._timeout = timeout

    async def __aenter__(self):
        timeout = lock_timeout_s() if self._timeout is None else self._timeout
        await wait(self._lock.acquire(), timeout, "%s lock" % self._where)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._lock.release()
        return False


class BoundedSemaphore:
    def __init__(self, value, *, where, timeout=None):
        self._sem = asyncio.Semaphore(value)
        self._where = where
        self._timeout = timeout

    async def __aenter__(self):
        timeout = lock_timeout_s() if self._timeout is None else self._timeout
        await wait(self._sem.acquire(), timeout, "%s semaphore" % self._where)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._sem.release()
        return False
