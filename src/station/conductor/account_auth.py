from station import instant
from station import logger
from station.errors import ExternalError

# Same needles the cloud conductor uses in policy.looksLikeAuthBody, plus discord.py's 401 text.
_AUTH_NEEDLES = (
    "unauthorized",
    "forbidden",
    "invalid token",
    "invalid access token",
    "access token expired",
    "token is invalid",
    "bot was blocked",
    "bot token",
    "authentication failed",
    "not authorized",
    "wrong bot token",
    "api token invalid",
    "improper token",
    "invalid credentials",
    "logged_out",
)


class AccountAuthRejected(Exception):
    def __init__(self, message, status=0):
        super().__init__(message)
        self.status = int(status or 0)


def is_fatal_account_auth(status=None, message="") -> bool:
    if status in (401, 403):
        return True
    text = str(message or "").lower()
    if not text:
        return False
    return any(needle in text for needle in _AUTH_NEEDLES)


async def report_account_outdated(conductor, acct_id, kind, message) -> bool:
    acct_id = str(acct_id or "").strip()
    if not acct_id or conductor is None:
        return False
    text = str(message or "")
    if len(text) > 1024:
        text = text[:1024]
    error_kind = str(kind or "auth_unauthorized").strip() or "auth_unauthorized"
    if len(error_kind) > 64:
        error_kind = error_kind[:64]
    payload = {
        "acct_id": acct_id,
        "status": "outdated",
        "last_error_kind": error_kind,
        "last_error_message": text,
        "ts": instant.format(instant.now()),
        "conductor_address": conductor.conductor_address(),
    }
    try:
        acct = await conductor.db.get_local_account(acct_id)
        prototype_id = acct.get("prototype_id") if acct is not None else None
        token = conductor._token_for_prototype(prototype_id) if prototype_id is not None else ""
        async with conductor.consul_write(acct_id):
            body = await conductor._consul_post_full(
                path="/api/local_conductor/account_status/update",
                payload=payload,
                prototype_token=token,
            )
    except ExternalError as exc:
        logger.error("mark outdated failed acct_id=%s error=%s", acct_id, exc)
        return False
    except Exception as exc:
        logger.error("unexpected where=mark_outdated acct_id=%s error=%s", acct_id, exc, exc_info=exc)
        return False
    if not isinstance(body, dict) or body.get("result") != 0:
        logger.error(
            "mark outdated failed acct_id=%s result=%s msg=%s",
            acct_id,
            body.get("result") if isinstance(body, dict) else None,
            body.get("msg") if isinstance(body, dict) else None,
        )
        return False
    return True
