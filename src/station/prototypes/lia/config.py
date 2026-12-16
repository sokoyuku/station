from dataclasses import dataclass

from station.config.config import load_optional_toml
from station.errors import ExternalError
from station.prototypes.boundary import ext_mapping_get, ext_require, ext_str
from station.prototypes.launch_settings import launch_sections

from .budget import derive_limits
from .providers import load_provider
from .searchers import load_search


def _positive_int(name, value):
    value = ext_require(name, value, (int,))
    if value <= 0:
        raise ExternalError("%s must be positive" % name)
    return value


def _positive_seconds(name, value):
    if type(value) is bool:
        raise ExternalError("%s must be a number, got bool" % name)
    value = ext_require(name, value, (int, float))
    value = float(value)
    if value <= 0:
        raise ExternalError("%s must be positive" % name)
    return value


def _positive_float(name, value):
    if type(value) is bool:
        raise ExternalError("%s must be float, got bool" % name)
    value = ext_require(name, value, (int, float))
    if value <= 0:
        raise ExternalError("%s must be positive" % name)
    return float(value)


def _usd_micros(name, value):
    if type(value) is bool:
        raise ExternalError("%s must be a number, got bool" % name)
    value = ext_require(name, value, (int, float))
    if value < 0:
        raise ExternalError("%s must be >= 0" % name)
    return int(round(float(value) * 1000000))


def _required(section, name):
    if name not in section:
        raise ExternalError("%s is required" % name)
    return section[name]


def max_models_of(raw):
    budget = launch_sections(raw, "budget")["budget"]
    return _positive_int("max_models", _required(budget, "max_models"))


def _fraction(name, value):
    if type(value) is bool:
        raise ExternalError("%s must be a number, got bool" % name)
    value = ext_require(name, value, (int, float))
    value = float(value)
    if value <= 0 or value >= 1:
        raise ExternalError("%s must be between 0 and 1" % name)
    return value


@dataclass(slots=True)
class LiaSettings:
    model: str
    max_tokens: int
    max_messages: int
    timeout_s: float
    free_micros: int
    paid_chat_micros: int
    chat_cap: int
    per_user_micros: int
    search_micros: int
    daily_usd_micros: int
    search_cap_micros: int
    global_rps: float
    global_burst: int
    per_user_rps: float
    per_user_burst: int
    per_user_messages: int
    max_in_flight: int
    per_user_in_flight: int
    queue_wait_s: float
    search_enabled: bool
    per_message: int
    per_user_searches: int
    global_searches: int
    search_limit: int
    provider: object
    search_provider: object
    max_input_chars: int

    def caps(self):
        return {
            "free_micros": self.free_micros,
            "paid_chat_micros": self.paid_chat_micros,
            "chat_cap": self.chat_cap,
            "per_user_micros": self.per_user_micros,
            "daily_usd_micros": self.daily_usd_micros,
            "search_cap_micros": self.search_cap_micros,
            "per_user_messages": self.per_user_messages,
            "per_user_searches": self.per_user_searches,
            "global_searches": self.global_searches,
        }

    @classmethod
    def load(cls, config_file):
        return cls.from_data(load_optional_toml(config_file, "lia config file"))

    @classmethod
    def from_data(cls, raw):
        sections = launch_sections(raw, "provider", "model", "history", "budget", "pricing", "rate", "search", "cloudflare", "limits")
        provider_section = sections["provider"]
        model = sections["model"]
        history = sections["history"]
        budget = sections["budget"]
        pricing = sections["pricing"]
        rate = sections["rate"]
        search = sections["search"]
        cloudflare = sections["cloudflare"]
        limits = sections["limits"]
        max_input_chars = _positive_int("max_input_chars", ext_mapping_get(limits, "max_input_chars", (int,), 8000))
        short_input_tokens = _positive_int("short_input_tokens", ext_mapping_get(limits, "short_input_tokens", (int,), 1500))
        search_extra_tokens = _positive_int("search_extra_tokens", ext_mapping_get(limits, "search_extra_tokens", (int,), 500))
        timeout_s = _positive_seconds("timeout_s", ext_mapping_get(limits, "timeout_s", (int, float), 60))
        if "name" not in provider_section:
            raise ExternalError("provider name is required")
        provider_name = ext_str("provider.name", provider_section["name"])
        if not provider_name:
            raise ExternalError("provider name is required")
        per_message = _positive_int("per_message", _required(search, "per_message"))
        if per_message > 10:
            raise ExternalError("per_message must be <= 10")
        search_limit = _positive_int("limit", ext_mapping_get(search, "limit", (int,), 3))
        if search_limit > 10:
            raise ExternalError("limit must be <= 10")
        daily_usd_micros = _usd_micros("daily_usd_cap", _required(budget, "daily_usd_cap"))
        max_models = max_models_of(raw)
        search_fraction = _fraction("search_fraction", _required(budget, "search_fraction"))
        search_enabled = ext_mapping_get(search, "enabled", (bool,), True)
        max_tokens = _positive_int("max_tokens", ext_mapping_get(model, "max_tokens", (int,), 256))
        provider = load_provider(provider_name).prepare(
            model=model,
            max_tokens=max_tokens,
            budget=budget,
            pricing=pricing,
            cloudflare=cloudflare,
            short_input_tokens=short_input_tokens,
            search_extra_tokens=search_extra_tokens,
        )
        search_call_micros = 0
        search_provider = None
        if search_enabled:
            if "provider" not in search:
                raise ExternalError("search provider is required")
            search_name = ext_str("search.provider", search["provider"])
            if not search_name:
                raise ExternalError("search provider is required")
            search_provider = load_search(search_name).prepare(search=search, cloudflare=cloudflare)
            search_call_micros = search_provider.search_micros
        limits = derive_limits(
            daily_usd_micros,
            max_models,
            search_fraction,
            search_enabled,
            provider.free_micros,
            provider.reply_micros,
            search_call_micros,
            provider.min_paid_micros,
        )
        return cls(
            model=provider.model,
            max_tokens=max_tokens,
            max_messages=_positive_int("max_messages", ext_mapping_get(history, "max_messages", (int,), 6)),
            timeout_s=timeout_s,
            max_input_chars=max_input_chars,
            free_micros=limits["free_micros"],
            paid_chat_micros=limits["paid_chat_micros"],
            chat_cap=limits["chat_cap"],
            per_user_micros=limits["per_user_micros"],
            search_micros=limits["search_micros"],
            daily_usd_micros=daily_usd_micros,
            search_cap_micros=limits["search_cap_micros"],
            global_rps=_positive_float("global_rps", _required(rate, "global_rps")),
            global_burst=_positive_int("global_burst", _required(rate, "global_burst")),
            per_user_rps=_positive_float("per_user_rps", _required(rate, "per_user_rps")),
            per_user_burst=_positive_int("per_user_burst", _required(rate, "per_user_burst")),
            per_user_messages=limits["per_user_messages"],
            max_in_flight=_positive_int("max_in_flight", _required(rate, "max_in_flight")),
            per_user_in_flight=_positive_int("per_user_in_flight", _required(rate, "per_user_in_flight")),
            queue_wait_s=_positive_float("queue_wait_s", _required(rate, "queue_wait_s")),
            search_enabled=search_enabled,
            per_message=per_message,
            per_user_searches=limits["per_user_searches"],
            global_searches=limits["global_searches"],
            search_limit=search_limit,
            provider=provider,
            search_provider=search_provider,
        )
