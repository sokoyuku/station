from station.errors import ExternalError
from station.prototypes.boundary import ext_dict, ext_mapping_get, ext_str

from ..client import TOOLS, LiaCall, _headers, _post_json, _unwrap

MILLION = 1000000
CHAT_URL = "https://api.cloudflare.com/client/v4/accounts/%s/ai/v1/chat/completions"
MODEL_RATES = {
    "@cf/zai-org/glm-4.7-flash": (5500, 36400),
    "@cf/google/gemma-4-26b-a4b-it": (9091, 27273),
    "@cf/openai/gpt-oss-20b": (18182, 27273),
    "@cf/openai/gpt-oss-120b": (31818, 68182),
    "@cf/ibm-granite/granite-4.0-h-micro": (1542, 10158),
    "@cf/meta/llama-4-scout-17b-16e-instruct": (24545, 77273),
    "@cf/meta/llama-3.3-70b-instruct-fp8-fast": (26668, 204805),
    "@cf/meta/llama-3.1-70b-instruct-fp8-fast": (26668, 204805),
    "@cf/meta/llama-3.2-11b-vision-instruct": (4410, 61493),
    "@cf/mistralai/mistral-small-3.1-24b-instruct": (31876, 50488),
    "@cf/qwen/qwen3.8-27b": (40909, 290909),
    "@cf/qwen/qwq-32b": (60000, 90909),
    "@cf/qwen/qwen2.5-coder-32b-instruct": (60000, 90909),
    "@cf/nvidia/nemotron-3-120b-a12b": (45455, 136364),
    "@cf/zai-org/glm-5.3-flash": (13636, 45455),
    "@cf/zai-org/glm-5.2": (127273, 400000),
    "@cf/zai-org/glm-5.3": (127273, 400000),
    "@cf/deepseek-ai/deepseek-v4-flash-0731": (40000, 120000),
    "@cf/deepseek-ai/deepseek-v4.1-flash-1017": (27273, 109091),
    "@cf/deepseek-ai/deepseek-v4-pro-0813": (120000, 360000),
    "@cf/moonshotai/kimi-k2.6": (86364, 363636),
    "@cf/moonshotai/kimi-k2.7-code": (86364, 363636),
    "@cf/thinkingmachines/inkling-2-small": (27273, 90909),
    "@cf/aisingapore/gemma-sea-lion-v4-27b-it": (31876, 50488),
    "@cf/daily-co/phonellm-mini-alpha-2": (5455, 21818),
}


def _positive_int(name, value):
    if type(value) is bool or type(value) is not int or value <= 0:
        raise ExternalError("%s must be a positive int" % name)
    return value


def _non_negative_int(name, value):
    if type(value) is bool or type(value) is not int or value < 0:
        raise ExternalError("%s must be an int >= 0" % name)
    return value


def _unit_price(name, value):
    if type(value) is bool or type(value) not in (int, float) or value <= 0:
        raise ExternalError("%s must be a positive number" % name)
    return float(value)


def _price_micros(usd_per_thousand):
    return int(round(float(usd_per_thousand) * 1000))


def _neurons_for(input_tokens, output_tokens, rates):
    raw = input_tokens * rates[0] + output_tokens * rates[1]
    if raw <= 0:
        return 0
    return (raw + MILLION - 1) // MILLION


def _usage_neurons(data, rates):
    usage = data.get("usage") if type(data) is dict else None
    if type(usage) is not dict:
        return None
    prompt = usage.get("prompt_tokens")
    completion = usage.get("completion_tokens")
    if type(prompt) is bool or type(completion) is bool:
        return None
    if type(prompt) is not int or type(completion) is not int:
        return None
    if prompt < 0 or completion < 0:
        return None
    return _neurons_for(prompt, completion, rates)


def _required(section, name):
    if name not in section:
        raise ExternalError("%s is required" % name)
    return section[name]


def _rate_override(pricing):
    has_input = "input_neurons_per_million" in pricing
    has_output = "output_neurons_per_million" in pricing
    if not has_input and not has_output:
        return None
    if not has_input or not has_output:
        raise ExternalError("input_neurons_per_million and output_neurons_per_million are both required")
    return (
        _positive_int("input_neurons_per_million", pricing["input_neurons_per_million"]),
        _positive_int("output_neurons_per_million", pricing["output_neurons_per_million"]),
    )


class CloudflareProvider:
    def __init__(self, *, model, max_tokens, account_id, api_token, neuron_micros, rates, free_micros, reply_micros, min_paid_micros, short_input_tokens, search_extra_tokens):
        self.model = model
        self.max_tokens = max_tokens
        self.account_id = account_id
        self.api_token = api_token
        self.neuron_micros = neuron_micros
        self.rates = rates
        self.free_micros = free_micros
        self.reply_micros = reply_micros
        self.min_paid_micros = min_paid_micros
        self.short_input_tokens = short_input_tokens
        self.search_extra_tokens = search_extra_tokens

    @classmethod
    def prepare(cls, *, model, max_tokens, budget, pricing, cloudflare, short_input_tokens, search_extra_tokens):
        name = ext_str("model", ext_mapping_get(model, "model", (str,), ""))
        if not name.startswith("@cf/"):
            raise ExternalError("model must start with @cf/")
        cloudflare = ext_dict("cloudflare", cloudflare)
        account_id = ext_str("cloudflare.account_id", cloudflare.get("account_id"))
        api_token = ext_str("cloudflare.api_token", cloudflare.get("api_token"))
        if not account_id:
            raise ExternalError("cloudflare.account_id is required")
        if not api_token or " " in api_token or "\n" in api_token:
            raise ExternalError("cloudflare.api_token is required")
        free_neurons = _non_negative_int("free_neurons", _required(budget, "free_neurons"))
        neuron_price = _unit_price("neuron_usd_per_thousand", _required(pricing, "neuron_usd_per_thousand"))
        neuron_micros = _price_micros(neuron_price)
        if neuron_micros < 1:
            raise ExternalError("neuron_usd_per_thousand must price one neuron")
        override = _rate_override(pricing)
        if override is None:
            rates = MODEL_RATES.get(name)
            if rates is None:
                raise ExternalError("model pricing is not known")
        else:
            rates = override
        reply_neurons = _neurons_for(short_input_tokens, max_tokens, rates)
        if reply_neurons < 1:
            reply_neurons = 1
        return cls(
            model=name,
            max_tokens=max_tokens,
            account_id=account_id,
            api_token=api_token,
            neuron_micros=neuron_micros,
            rates=rates,
            free_micros=free_neurons * neuron_micros,
            reply_micros=reply_neurons * neuron_micros,
            min_paid_micros=neuron_micros,
            short_input_tokens=short_input_tokens,
            search_extra_tokens=search_extra_tokens,
        )

    def chat_cost(self, input_tokens, output_tokens):
        return _neurons_for(input_tokens, output_tokens, self.rates) * self.neuron_micros

    def follow_cost(self, input_tokens, output_tokens, searches):
        return self.chat_cost(input_tokens + self.search_extra_tokens * searches, output_tokens)

    def usage_cost(self, data):
        neurons = _usage_neurons(data, self.rates)
        if neurons is None:
            return None
        return neurons * self.neuron_micros

    async def chat(self, session, messages, use_tools, timeout):
        call = await self._complete(session, messages, use_tools, timeout)
        if not call.ok and use_tools and call.reached and call.status == 400:
            call = await self._complete(session, messages, False, timeout)
            call.offered_tools = False
            return call
        call.offered_tools = use_tools
        return call

    async def _complete(self, session, messages, use_tools, timeout):
        payload = {
            "model": self.model,
            "messages": messages,
            "max_tokens": self.max_tokens,
            "chat_template_kwargs": {"enable_thinking": False},
        }
        if use_tools:
            payload["tools"] = TOOLS
            payload["tool_choice"] = "auto"
        status, reached, data = await _post_json(
            session,
            CHAT_URL % self.account_id,
            _headers(self.api_token),
            payload,
            timeout,
        )
        if not reached or status != 200:
            return LiaCall(ok=False, reached=reached, limited=status == 429, status=status, message={}, micros=None)
        body, success = _unwrap(data)
        if not success or type(body.get("choices")) is not list or not body["choices"]:
            return LiaCall(ok=False, reached=True, limited=False, status=status, message={}, micros=None)
        choice = body["choices"][0]
        if type(choice) is not dict or type(choice.get("message")) is not dict:
            return LiaCall(ok=False, reached=True, limited=False, status=status, message={}, micros=None)
        return LiaCall(
            ok=True,
            reached=True,
            limited=False,
            status=status,
            message=choice["message"],
            micros=self.usage_cost(body),
        )
