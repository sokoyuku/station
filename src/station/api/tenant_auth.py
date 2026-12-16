from __future__ import annotations

from station.access import authorize_tenant
from station.tenants import Tenant

def authorize_request(request) -> Tenant | None:
    header_token = request.headers.get("X-Prototype-Token", "")
    return authorize_tenant(request.app["tenants"], header_token)
