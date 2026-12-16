import asyncio

import aiohttp

from station import logger
from station.runtime import values
from station.conductor.platforms import weixin as weixin_api
from station.conductor.platforms.weixin import (
    BOT_TYPE,
    ILinkClient,
    save_credentials,
)
from station.errors import ExternalError


class WeixinPairHandle:
    def __init__(self):
        self._task = None
        self._stopped = False

    def bind(self, task):
        self._task = task

    async def stop(self):
        self._stopped = True
        task = self._task
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


class WeixinPairer:
    def __init__(self, local_conductor):
        self.lc = local_conductor

    async def start(self, *, acct_id, qr_timeout_ms, on_qr, on_linked, on_failed):
        handle = WeixinPairHandle()

        async def _run():
            timeout_s = 480
            if qr_timeout_ms:
                timeout_s = max(int(qr_timeout_ms) / 1000, 5)
            deadline = asyncio.get_running_loop().time() + timeout_s
            session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=None, connect=20),
                headers={"User-Agent": values.user_agent},
            )
            client = ILinkClient(session)
            try:
                await self._login(
                    client,
                    acct_id=acct_id,
                    deadline=deadline,
                    stopped=lambda: handle._stopped,
                    on_qr=on_qr,
                    on_linked=on_linked,
                    on_failed=on_failed,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("weixin pair failed acct_id=%s error=%s", acct_id, exc, exc_info=exc)
                await on_failed(str(exc) or "failed", status="failed")
            finally:
                await session.close()

        handle.bind(asyncio.create_task(_run()))
        return handle

    async def _login(self, client, *, acct_id, deadline, stopped, on_qr, on_linked, on_failed):
        base_url = weixin_api.ilink_base_url(self.lc)
        try:
            qrcode, qr_url = await client.fetch_qr(base_url=base_url)
        except (aiohttp.ClientError, asyncio.TimeoutError, ExternalError) as exc:
            await on_failed("weixin QR fetch failed: %s" % exc, status="failed")
            return
        if not qrcode or not qr_url:
            await on_failed("weixin QR response missing qrcode", status="failed")
            return
        await on_qr(qr_url, None)
        refreshes = 0
        while not stopped() and asyncio.get_running_loop().time() < deadline:
            try:
                status_resp = await client.qr_status(base_url=base_url, qrcode=qrcode)
            except asyncio.TimeoutError:
                continue
            except (aiohttp.ClientError, ExternalError) as exc:
                logger.warning("weixin QR poll error acct_id=%s error=%s", acct_id, exc)
                await asyncio.sleep(1)
                continue
            status = str(status_resp.get("status") or "wait")
            if status == "scaned_but_redirect" and status_resp.get("redirect_host"):
                base_url = "https://%s" % status_resp["redirect_host"]
            elif status == "expired":
                refreshes += 1
                if refreshes > 3:
                    await on_failed("weixin QR expired", status="expired")
                    return
                try:
                    qrcode, qr_url = await client.fetch_qr(base_url=base_url, bot_type=BOT_TYPE)
                except (aiohttp.ClientError, asyncio.TimeoutError, ExternalError) as exc:
                    await on_failed("weixin QR refresh failed: %s" % exc, status="failed")
                    return
                if not qrcode or not qr_url:
                    await on_failed("weixin QR refresh missing qrcode", status="failed")
                    return
                await on_qr(qr_url, None)
            elif status == "confirmed":
                bot_id = str(status_resp.get("ilink_bot_id") or "").strip()
                token = str(status_resp.get("bot_token") or "").strip()
                user_id = str(status_resp.get("ilink_user_id") or "").strip() or bot_id
                confirmed_base = str(status_resp.get("baseurl") or base_url or weixin_api.ILINK_BASE_URL).strip()
                if not bot_id or not token or not user_id:
                    await on_failed("weixin QR confirmed without credentials", status="failed")
                    return
                save_credentials(
                    self.lc,
                    acct_id,
                    token=token,
                    bot_id=bot_id,
                    base_url=confirmed_base,
                    user_id=user_id,
                )
                await on_linked(user_id[:64])
                return
            await asyncio.sleep(1)
        if not stopped():
            await on_failed("weixin QR timed out", status="expired")
