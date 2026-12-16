from station.errors import ExternalError

from .ceramic import SEARCH_PROVIDERS, CeramicSearch


def load_search(name):
    if name in SEARCH_PROVIDERS:
        return CeramicSearch
    raise ExternalError("search provider is not known")
