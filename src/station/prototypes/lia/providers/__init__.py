from station.errors import ExternalError

from .cloudflare import CloudflareProvider


def load_provider(name):
    if name == "cloudflare":
        return CloudflareProvider
    raise ExternalError("provider is not known")
