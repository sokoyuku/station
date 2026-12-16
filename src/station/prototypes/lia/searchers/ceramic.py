from station.errors import ExternalError
from station.prototypes.boundary import ext_dict, ext_str

from ..client import LiaSearch, _headers, _post_json, _unwrap, render_results

SEARCH_URL = "https://api.cloudflare.com/client/v4/accounts/%s/ai/websearch/"
SEARCH_PROVIDERS = ("ceramic", "exa", "linkup")


def _unit_price(name, value):
    if type(value) is bool or type(value) not in (int, float) or value <= 0:
        raise ExternalError("%s must be a positive number" % name)
    return float(value)


def _price_micros(usd_per_thousand):
    return int(round(float(usd_per_thousand) * 1000))


def _required(section, name):
    if name not in section:
        raise ExternalError("%s is required" % name)
    return section[name]


class CeramicSearch:
    def __init__(self, *, account_id, api_token, gateway_id, provider, search_micros):
        self.account_id = account_id
        self.api_token = api_token
        self.gateway_id = gateway_id
        self.provider = provider
        self.search_micros = search_micros

    @classmethod
    def prepare(cls, *, search, cloudflare):
        cloudflare = ext_dict("cloudflare", cloudflare)
        account_id = ext_str("cloudflare.account_id", cloudflare.get("account_id"))
        api_token = ext_str("cloudflare.api_token", cloudflare.get("api_token"))
        if not account_id:
            raise ExternalError("cloudflare.account_id is required")
        if not api_token or " " in api_token or "\n" in api_token:
            raise ExternalError("cloudflare.api_token is required")
        gateway_id = ext_str("gateway_id", search.get("gateway_id"))
        if not gateway_id or " " in gateway_id:
            raise ExternalError("gateway_id is required")
        provider = ext_str("search.provider", search.get("provider"))
        if provider not in SEARCH_PROVIDERS:
            raise ExternalError("search provider is not known")
        search_price = _unit_price("usd_per_thousand", _required(search, "usd_per_thousand"))
        search_micros = _price_micros(search_price)
        if search_micros < 1:
            raise ExternalError("usd_per_thousand must price one search")
        return cls(
            account_id=account_id,
            api_token=api_token,
            gateway_id=gateway_id,
            provider=provider,
            search_micros=search_micros,
        )

    async def search(self, session, query, limit, timeout):
        status, reached, data = await _post_json(
            session,
            SEARCH_URL % self.account_id,
            _headers(self.api_token),
            {
                "query": query,
                "provider": self.provider,
                "limit": limit,
                "options": {"gateway": {"id": self.gateway_id}},
            },
            timeout,
        )
        if not reached or status != 200:
            return LiaSearch(ok=False, reached=reached, limited=status == 429, status=status, text="")
        body, success = _unwrap(data)
        if not success:
            return LiaSearch(ok=False, reached=True, limited=False, status=status, text="")
        return LiaSearch(ok=True, reached=True, limited=False, status=status, text=render_results(body, limit))
