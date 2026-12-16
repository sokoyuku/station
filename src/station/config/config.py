import os
import tomllib
from dataclasses import dataclass, field

from station.access import require_service_address, set_service_env, set_service_suffix
from station.errors import ExternalError
from station.prototypes.boundary import ext_bool, ext_dict, ext_int, ext_list, ext_require, ext_str, parse_env_float, parse_env_int

DEFAULT_CONSUL_URL = "https://api.sokoyuku.com"
DEFAULT_FS_ROOT = "fs"
DEFAULT_SERVER_HOST = "localhost"
DEFAULT_SERVER_PORT = 8880

def config_basename(path):
    return os.path.basename(str(path).replace("\\", "/").strip())

def is_secret_config_name(path):
    name = config_basename(path)
    return name.endswith("secret.toml") or name.endswith("secrets.toml")

SECRET_CONFIG_KEYS = (
    "CONSUL_PASSWORD",
    "DB_DSN",
    "STATION_ADMIN_TOKEN",
    "TELEGRAM_WEBHOOK_SECRET",
)

def reject_public_secrets(data, label):
    found = [key for key in SECRET_CONFIG_KEYS if key in data]
    if found:
        where = "it" if len(found) == 1 else "them"
        raise ExternalError(
            "%s must not contain %s; put %s in the station secret file" % (label, ", ".join(found), where)
        )

def require_config_path(path, label, *, secret):
    text = str(path).strip()
    name = config_basename(text)
    if not name.endswith(".toml"):
        raise ExternalError("%s must end with .toml" % label)
    secret_name = is_secret_config_name(name)
    if secret and not secret_name:
        raise ExternalError("%s must be named *secret.toml or *secrets.toml" % label)
    if not secret and secret_name:
        raise ExternalError("%s must not be a secret file" % label)
    return text

def load_toml_file(path, label):
    if not os.path.exists(path):
        raise ExternalError("%s not found: %s" % (label, path))
    with open(path, "rb") as f:
        data = tomllib.load(f)
    return ext_dict(label, data)

def load_optional_toml(path, label="config file", *, secret=False):
    if not path:
        return {}
    ext_require(label, path, (str,))
    path = require_config_path(path, label, secret=secret)
    resolved = path if os.path.isabs(path) else os.path.abspath(path)
    return load_toml_file(resolved, label)

def merge_nested(base, overlay):
    out = dict(base)
    for key, value in overlay.items():
        existing = out.get(key)
        if type(value) is dict and type(existing) is dict:
            out[key] = merge_nested(existing, value)
        else:
            out[key] = value
    return out

@dataclass
class ServerConfig:
    request_dedupe_ttl_seconds: int
    dedupe_cleanup_interval_seconds: int
    inbound_workers: int = 4
    inbound_queue: int = 16384
    inbound_batch: int = 8
    inbound_at_least_once: bool = True
    outbound_concurrency: int = 0
    listen_backlog: int = 4096
    isolate_after: int = 3
    outbound_retry_attempts: int = 3
    outbound_retry_base_seconds: float = 0.5
    outbound_circuit_failures: int = 5
    outbound_circuit_cooldown_seconds: float = 1.0
    login_device_burst_grok: int = 5
    login_device_burst_gpt: int = 5
    login_start_wait_seconds: int = 10
    login_device_limit_seconds: int = 5
    login_device_limit_cap_seconds: int = 60
    codex_inflight: int = 4
    codex_pause_seconds: int = 30
    account_backoff_cap_seconds: int = 60
    connect_timeout_seconds: int = 10
    io_timeout_seconds: int = 60
    long_io_timeout_seconds: int = 300
    turn_timeout_seconds: int = 1800
    stream_idle_timeout_seconds: int = 120
    ws_read_timeout_seconds: int = 90
    process_stop_timeout_seconds: int = 5
    lock_timeout_seconds: int = 1800
    db_timeout_seconds: int = 60
    idle_wait_timeout_seconds: int = 30
    drain_timeout_seconds: int = 30
    inbound_retry_base_seconds: float = 0.25
    inbound_retry_max_seconds: int = 30
    inbound_retry_max_attempts: int = 32
    otp_ttl_seconds: int = 360
    otp_max_attempts: int = 5
    typing_interval_seconds: int = 4
    cli_max_running: int = 8
    cli_max_kept: int = 32
    cli_default_wait_seconds: int = 60
    cli_max_wait_seconds: int = 300
    transcript_chars: int = 1200
    consul_timeout_seconds: int = 30
    conductor_timeout_seconds: int = 300
    user_agent: str = "station"

@dataclass
class DatabaseConfig:
    backend: str
    path: str
    dsn: str | None = None
    wipe_on_restart: bool = False

@dataclass
class PrototypeConfig:
    id: int | None
    token: str
    kind: str = "station"
    config_file: str | None = None
    secret_file: str | None = None
    reply_to: bool = False
    name: str = ""
    config: dict = field(default_factory=dict)

@dataclass
class RecorderConfig:
    dir_path: str | None = "logs"
    level: str = "INFO"
    max_bytes: int = 10485760
    backup_count: int = 5
    format: str = "%(asctime)s - [%(request_id)s] - %(name)s - %(levelname)s - %(message)s"
    smoothing_window: int = 100

@dataclass
class LocalConductorConfig:
    private_key_path: str = ""
    public_key_path: str = ""
    address: str = ""

class Config:
    def __init__(self, config_file=None, secret_file=None):
        self.data = {}
        self.config_file_path: str | None = None
        self.secret_file_path: str | None = None

        explicit_config_path = None
        if config_file:
            explicit_config_path = config_file
        else:
            env_config_path = os.environ.get("STATION_CONFIG_FILE")
            if env_config_path:
                explicit_config_path = env_config_path

        public_data = {}
        if explicit_config_path:
            explicit_config_path = require_config_path(explicit_config_path, "Station config file", secret=False)
            public_data = load_toml_file(explicit_config_path, "Station config file")
            reject_public_secrets(public_data, "Station config file")
            self.config_file_path = explicit_config_path

        secret_from_arg = (secret_file or "").strip() if secret_file else ""
        secret_from_env = (os.environ.get("STATION_SECRET_FILE") or "").strip()
        secret_from_data = public_data.get("STATION_SECRET_FILE")
        if secret_from_data is not None:
            secret_from_data = ext_str("STATION_SECRET_FILE", secret_from_data)
        else:
            secret_from_data = ""
        explicit_secret_path = secret_from_arg or secret_from_env or secret_from_data or None
        secret_data = {}
        if explicit_secret_path:
            explicit_secret_path = require_config_path(explicit_secret_path, "Station secret file", secret=True)
            secret_data = load_toml_file(explicit_secret_path, "Station secret file")
            self.secret_file_path = explicit_secret_path
        public_data.pop("prototypes", None)
        self.data.update(public_data)
        self.data.update(secret_data)
        self.secret_data = secret_data

        self.env = self._get_str("ENV", "")
        self.service_address_suffix = set_service_suffix(self._get_str("SERVICE_ADDRESS_SUFFIX", "sokoyuku.com"))
        set_service_env(self.env)
        self.consul_url = self._get_str("CONSUL_URL", DEFAULT_CONSUL_URL)
        if self.consul_url.strip():
            require_service_address(self.consul_url)
        self.fs_root = self._get_str("FS_ROOT", DEFAULT_FS_ROOT).strip()
        self.host = self._get_str("SERVER_HOST", DEFAULT_SERVER_HOST)
        self.port = self._get_int("SERVER_PORT", DEFAULT_SERVER_PORT)
        self.server = self._load_server_config()
        self.admin_token = self._get_str("STATION_ADMIN_TOKEN", "").strip()
        self.station_app = self._get_bool("STATION_APP", False)
        self.telegram_api_url = self._get_str("TELEGRAM_API_URL", "").strip().rstrip("/")
        self.telegram_webhook_mode = self._get_bool("TELEGRAM_WEBHOOK_MODE", False)
        self.telegram_webhook_secret = self._get_str("TELEGRAM_WEBHOOK_SECRET", "").strip()
        self.discord_api_url = self._get_str("DISCORD_API_URL", "").strip().rstrip("/")
        self.whatsapp_cloud_api_url = self._get_str("WHATSAPP_CLOUD_API_URL", "").strip().rstrip("/")
        self.whatsapp_ws_url = self._get_str("WHATSAPP_WS_URL", "").strip()
        self.whatsapp_cert_url = self._get_str("WHATSAPP_CERT_URL", "").strip()
        self.qq_api_url = self._get_str("QQ_API_URL", "").strip().rstrip("/")
        self.qq_token_url = self._get_str("QQ_TOKEN_URL", "").strip()
        self.weixin_ilink_base_url = self._get_str("WEIXIN_ILINK_BASE_URL", "").strip().rstrip("/")
        self.database = self._load_database_config()
        self.hosted_prototypes = self._load_prototype_configs()
        self.recorder = self._load_recorder_config()
        self.local_conductor = self._load_local_conductor_config()
        if self.local_conductor.address.strip():
            require_service_address(self.local_conductor.address)

    def _resolve_repo_path(self, path: str):
        path = path.strip()
        if not path:
            return ""
        if os.path.isabs(path):
            return path
        if self.config_file_path:
            parts = os.path.abspath(self.config_file_path).split(os.sep)
            if "config" in parts:
                idx = parts.index("config")
                root = os.sep.join(parts[:idx]) or os.sep
                return os.path.abspath(os.path.join(root, path))
        return os.path.abspath(path)

    def load_prototype_config(self, path):
        if not path:
            return {}
        return load_optional_toml(self._resolve_repo_path(path), "prototype config file")

    def _lookup(self, key, default_value=None):
        if key in self.data:
            return self.data[key], "config"
        env_value = os.getenv(key)
        if env_value is not None and env_value != "":
            return env_value, "env"
        return default_value, "default"

    def _parse_env_int(self, key, value, *, allow_none=False):
        return parse_env_int(key, value, allow_none=allow_none)

    def _parse_env_float(self, key, value, *, allow_none=False):
        return parse_env_float(key, value, allow_none=allow_none)

    def _parse_env_bool(self, key, value):
        stripped = value.strip().lower()
        if stripped in ("true", "1", "yes", "y", "on"):
            return True
        if stripped in ("false", "0", "no", "n", "off"):
            return False
        raise ExternalError("%s must be bool, got str" % key)

    def _get_str(self, key, default_value=None, *, allow_none=False):
        value, _source = self._lookup(key, default_value)
        return ext_require(key, value, (str,), allow_none=allow_none)

    def _get_int(self, key, default_value=None, *, allow_none=False):
        value, source = self._lookup(key, default_value)
        if source == "env":
            return self._parse_env_int(key, value, allow_none=allow_none)
        return ext_require(key, value, (int,), allow_none=allow_none)

    def _positive_int(self, key, default_value):
        value = self._get_int(key, default_value)
        if value <= 0:
            raise ExternalError("%s must be > 0" % key)
        return value

    def _positive_float(self, key, default_value):
        value = self._get_float(key, default_value)
        if value <= 0:
            raise ExternalError("%s must be > 0" % key)
        return value

    def _get_float(self, key, default_value=None, *, allow_none=False):
        value, source = self._lookup(key, default_value)
        if source == "env":
            return self._parse_env_float(key, value, allow_none=allow_none)
        return ext_require(key, value, (float,), allow_none=allow_none)

    def _get_bool(self, key, default_value=False):
        value, source = self._lookup(key, default_value)
        if source == "env":
            return self._parse_env_bool(key, value)
        return ext_require(key, value, (bool,))

    def _load_server_config(self):
        request_dedupe_ttl_seconds = self._get_int("REQUEST_DEDUPE_TTL_SECONDS", 3600)
        if request_dedupe_ttl_seconds <= 0:
            raise ExternalError("REQUEST_DEDUPE_TTL_SECONDS must be > 0")

        dedupe_cleanup_interval_seconds = self._get_int("DEDUPE_CLEANUP_INTERVAL_SECONDS", 600)
        if dedupe_cleanup_interval_seconds <= 0:
            raise ExternalError("DEDUPE_CLEANUP_INTERVAL_SECONDS must be > 0")

        inbound_workers = self._get_int("STATION_INBOUND_WORKERS", 4)
        if inbound_workers <= 0:
            raise ExternalError("STATION_INBOUND_WORKERS must be > 0")

        inbound_queue = self._get_int("STATION_INBOUND_QUEUE", 16384)
        if inbound_queue <= 0:
            raise ExternalError("STATION_INBOUND_QUEUE must be > 0")

        inbound_batch = self._get_int("STATION_INBOUND_BATCH", 8)
        if inbound_batch <= 0:
            raise ExternalError("STATION_INBOUND_BATCH must be > 0")

        outbound_concurrency = self._get_int("STATION_OUTBOUND_CONCURRENCY", 0)
        if outbound_concurrency < 0:
            raise ExternalError("STATION_OUTBOUND_CONCURRENCY must be >= 0")

        listen_backlog = self._get_int("STATION_LISTEN_BACKLOG", 4096)
        if listen_backlog <= 0:
            raise ExternalError("STATION_LISTEN_BACKLOG must be > 0")

        inbound_at_least_once = self._get_bool("STATION_INBOUND_AT_LEAST_ONCE", True)

        isolate_after = self._get_int("STATION_INSTANCE_ISOLATE_AFTER", 3)
        if isolate_after <= 0:
            raise ExternalError("STATION_INSTANCE_ISOLATE_AFTER must be > 0")

        outbound_retry_attempts = self._get_int("STATION_OUTBOUND_RETRY_ATTEMPTS", 3)
        if outbound_retry_attempts < 0:
            raise ExternalError("STATION_OUTBOUND_RETRY_ATTEMPTS must be >= 0")

        outbound_retry_base_seconds = self._get_float("STATION_OUTBOUND_RETRY_BASE_SECONDS", 0.5)
        if outbound_retry_base_seconds <= 0:
            raise ExternalError("STATION_OUTBOUND_RETRY_BASE_SECONDS must be > 0")

        outbound_circuit_failures = self._get_int("STATION_OUTBOUND_CIRCUIT_FAILURES", 5)
        if outbound_circuit_failures <= 0:
            raise ExternalError("STATION_OUTBOUND_CIRCUIT_FAILURES must be > 0")

        outbound_circuit_cooldown_seconds = self._get_float(
            "STATION_OUTBOUND_CIRCUIT_COOLDOWN_SECONDS",
            1.0,
        )
        if outbound_circuit_cooldown_seconds <= 0:
            raise ExternalError("STATION_OUTBOUND_CIRCUIT_COOLDOWN_SECONDS must be > 0")

        login_device_burst_grok = self._get_int("STATION_LOGIN_DEVICE_BURST_GROK", 5)
        if login_device_burst_grok <= 0:
            raise ExternalError("STATION_LOGIN_DEVICE_BURST_GROK must be > 0")

        login_device_burst_gpt = self._get_int("STATION_LOGIN_DEVICE_BURST_GPT", 5)
        if login_device_burst_gpt <= 0:
            raise ExternalError("STATION_LOGIN_DEVICE_BURST_GPT must be > 0")

        login_start_wait_seconds = self._positive_int("STATION_LOGIN_START_WAIT_SECONDS", 10)
        login_device_limit_seconds = self._positive_int("STATION_LOGIN_DEVICE_LIMIT_SECONDS", 5)
        login_device_limit_cap_seconds = self._positive_int("STATION_LOGIN_DEVICE_LIMIT_CAP_SECONDS", 60)
        if login_device_limit_cap_seconds < login_device_limit_seconds:
            raise ExternalError("STATION_LOGIN_DEVICE_LIMIT_CAP_SECONDS must be >= STATION_LOGIN_DEVICE_LIMIT_SECONDS")
        codex_inflight = self._positive_int("STATION_CODEX_INFLIGHT", 4)
        codex_pause_seconds = self._positive_int("STATION_CODEX_PAUSE_SECONDS", 30)
        account_backoff_cap_seconds = self._positive_int("STATION_ACCOUNT_BACKOFF_CAP_SECONDS", 60)
        connect_timeout_seconds = self._positive_int("STATION_CONNECT_TIMEOUT_SECONDS", 10)
        io_timeout_seconds = self._positive_int("STATION_IO_TIMEOUT_SECONDS", 60)
        long_io_timeout_seconds = self._positive_int("STATION_LONG_IO_TIMEOUT_SECONDS", 300)
        turn_timeout_seconds = self._positive_int("STATION_TURN_TIMEOUT_SECONDS", 1800)
        stream_idle_timeout_seconds = self._positive_int("STATION_STREAM_IDLE_TIMEOUT_SECONDS", 120)
        ws_read_timeout_seconds = self._positive_int("STATION_WS_READ_TIMEOUT_SECONDS", 90)
        process_stop_timeout_seconds = self._positive_int("STATION_PROCESS_STOP_TIMEOUT_SECONDS", 5)
        lock_timeout_seconds = self._positive_int("STATION_LOCK_TIMEOUT_SECONDS", 1800)
        db_timeout_seconds = self._positive_int("STATION_DB_TIMEOUT_SECONDS", 60)
        idle_wait_timeout_seconds = self._positive_int("STATION_IDLE_WAIT_TIMEOUT_SECONDS", 30)
        drain_timeout_seconds = self._positive_int("STATION_DRAIN_TIMEOUT_SECONDS", 30)
        inbound_retry_base_seconds = self._positive_float("STATION_INBOUND_RETRY_BASE_SECONDS", 0.25)
        inbound_retry_max_seconds = self._positive_int("STATION_INBOUND_RETRY_MAX_SECONDS", 30)
        if inbound_retry_max_seconds < inbound_retry_base_seconds:
            raise ExternalError("STATION_INBOUND_RETRY_MAX_SECONDS must be >= STATION_INBOUND_RETRY_BASE_SECONDS")
        inbound_retry_max_attempts = self._positive_int("STATION_INBOUND_RETRY_MAX_ATTEMPTS", 32)
        otp_ttl_seconds = self._positive_int("STATION_OTP_TTL_SECONDS", 360)
        otp_max_attempts = self._positive_int("STATION_OTP_MAX_ATTEMPTS", 5)
        typing_interval_seconds = self._positive_int("STATION_TYPING_INTERVAL_SECONDS", 4)
        cli_max_running = self._positive_int("STATION_CLI_MAX_RUNNING", 8)
        cli_max_kept = self._positive_int("STATION_CLI_MAX_KEPT", 32)
        cli_default_wait_seconds = self._positive_int("STATION_CLI_DEFAULT_WAIT_SECONDS", 60)
        cli_max_wait_seconds = self._positive_int("STATION_CLI_MAX_WAIT_SECONDS", 300)
        if cli_max_wait_seconds < cli_default_wait_seconds:
            raise ExternalError("STATION_CLI_MAX_WAIT_SECONDS must be >= STATION_CLI_DEFAULT_WAIT_SECONDS")
        transcript_chars = self._positive_int("STATION_TRANSCRIPT_CHARS", 1200)
        consul_timeout_seconds = self._positive_int("STATION_CONSUL_TIMEOUT_SECONDS", 30)
        conductor_timeout_seconds = self._positive_int("STATION_CONDUCTOR_TIMEOUT_SECONDS", 300)
        user_agent = self._get_str("STATION_USER_AGENT", "station").strip()
        if not user_agent or any(ord(ch) < 32 for ch in user_agent):
            raise ExternalError("STATION_USER_AGENT must be a single-line non-empty string")

        return ServerConfig(
            request_dedupe_ttl_seconds=request_dedupe_ttl_seconds,
            dedupe_cleanup_interval_seconds=dedupe_cleanup_interval_seconds,
            inbound_workers=inbound_workers,
            inbound_queue=inbound_queue,
            inbound_batch=inbound_batch,
            inbound_at_least_once=inbound_at_least_once,
            outbound_concurrency=outbound_concurrency,
            listen_backlog=listen_backlog,
            isolate_after=isolate_after,
            outbound_retry_attempts=outbound_retry_attempts,
            outbound_retry_base_seconds=outbound_retry_base_seconds,
            outbound_circuit_failures=outbound_circuit_failures,
            outbound_circuit_cooldown_seconds=outbound_circuit_cooldown_seconds,
            login_device_burst_grok=login_device_burst_grok,
            login_device_burst_gpt=login_device_burst_gpt,
            login_start_wait_seconds=login_start_wait_seconds,
            login_device_limit_seconds=login_device_limit_seconds,
            login_device_limit_cap_seconds=login_device_limit_cap_seconds,
            codex_inflight=codex_inflight,
            codex_pause_seconds=codex_pause_seconds,
            account_backoff_cap_seconds=account_backoff_cap_seconds,
            connect_timeout_seconds=connect_timeout_seconds,
            io_timeout_seconds=io_timeout_seconds,
            long_io_timeout_seconds=long_io_timeout_seconds,
            turn_timeout_seconds=turn_timeout_seconds,
            stream_idle_timeout_seconds=stream_idle_timeout_seconds,
            ws_read_timeout_seconds=ws_read_timeout_seconds,
            process_stop_timeout_seconds=process_stop_timeout_seconds,
            lock_timeout_seconds=lock_timeout_seconds,
            db_timeout_seconds=db_timeout_seconds,
            idle_wait_timeout_seconds=idle_wait_timeout_seconds,
            drain_timeout_seconds=drain_timeout_seconds,
            inbound_retry_base_seconds=inbound_retry_base_seconds,
            inbound_retry_max_seconds=inbound_retry_max_seconds,
            inbound_retry_max_attempts=inbound_retry_max_attempts,
            otp_ttl_seconds=otp_ttl_seconds,
            otp_max_attempts=otp_max_attempts,
            typing_interval_seconds=typing_interval_seconds,
            cli_max_running=cli_max_running,
            cli_max_kept=cli_max_kept,
            cli_default_wait_seconds=cli_default_wait_seconds,
            cli_max_wait_seconds=cli_max_wait_seconds,
            transcript_chars=transcript_chars,
            consul_timeout_seconds=consul_timeout_seconds,
            conductor_timeout_seconds=conductor_timeout_seconds,
            user_agent=user_agent,
        )

    def _load_database_config(self):
        backend = self._get_str("DB_BACKEND", "sqlite").strip().lower()
        if backend not in ("sqlite", "postgres"):
            raise ExternalError("DB_BACKEND must be either 'sqlite' or 'postgres'")
        return DatabaseConfig(
            backend=backend,
            path=self._get_str("DB_PATH", "prototype.db"),
            dsn=self._get_str("DB_DSN", None, allow_none=True),
            wipe_on_restart=self._get_bool("WIPE_ON_RESTART", False),
        )

    def _field_or_default(self, raw, key, default):
        if key in raw:
            return raw[key]
        return default

    def _parse_prototype_entry(self, raw, *, label: str) -> PrototypeConfig:
        raw = ext_dict(label, raw)
        p_id = ext_require(
            f"{label}.id",
            self._field_or_default(raw, "id", None),
            (int,),
            allow_none=True,
        )
        token = ext_str(
            f"{label}.token",
            self._field_or_default(raw, "token", ""),
        ).strip()
        if not token:
            raise ExternalError(f"{label}.token is required")
        kind = ext_str(
            f"{label}.kind",
            self._field_or_default(raw, "kind", "station"),
        ) or "station"
        config_file = ext_require(
            f"{label}.config_file",
            self._field_or_default(raw, "config_file", None),
            (str,),
            allow_none=True,
        )
        if config_file is not None:
            config_file = config_file.strip() or None
            if config_file is not None:
                config_file = require_config_path(config_file, f"{label}.config_file", secret=False)
        secret_file = ext_require(
            f"{label}.secret_file",
            self._field_or_default(raw, "secret_file", None),
            (str,),
            allow_none=True,
        )
        if secret_file is not None:
            secret_file = secret_file.strip() or None
            if secret_file is not None:
                secret_file = require_config_path(secret_file, f"{label}.secret_file", secret=True)
        if "max_models" in raw and raw["max_models"] is not None:
            cap = ext_int(f"{label}.max_models", raw["max_models"])
            if cap < 0:
                raise ExternalError(f"{label}.max_models cannot be negative")
            if cap > 2147483647:
                raise ExternalError(f"{label}.max_models is too large")
        reply_to = ext_bool(
            f"{label}.reply_to",
            self._field_or_default(raw, "reply_to", False),
        )
        name = ext_str(
            f"{label}.name",
            self._field_or_default(raw, "name", ""),
        )
        return PrototypeConfig(
            id=p_id,
            token=token,
            kind=kind,
            config_file=config_file,
            secret_file=secret_file,
            reply_to=reply_to,
            name=name,
            config=self.load_prototype_config(config_file),
        )

    def _load_prototype_configs(self) -> list[PrototypeConfig]:
        if not self.secret_file_path:
            raise ExternalError("Station secret file is required")
        raw_list = self.secret_data.get("prototypes")
        if raw_list is None:
            raise ExternalError("At least one [[prototypes]] entry is required in the station secret file")
        raw_list = ext_list("prototypes", raw_list)
        if not raw_list:
            raise ExternalError("At least one [[prototypes]] entry is required in the station secret file")

        hosted: list[PrototypeConfig] = []
        for i, entry in enumerate(raw_list):
            hosted.append(self._parse_prototype_entry(entry, label=f"prototypes[{i}]"))

        seen_ids: set[int] = set()
        seen_tokens: set[str] = set()
        for cfg in hosted:
            if cfg.id is None:
                raise ExternalError("Each prototype tenant requires an id")
            if not cfg.token.strip():
                raise ExternalError("prototype_id=%s requires a non-empty token" % cfg.id)
            pid = cfg.id
            token = cfg.token.strip()
            if pid in seen_ids:
                raise ExternalError("Duplicate prototype id: %s" % pid)
            if token in seen_tokens:
                raise ExternalError("Duplicate prototype token for prototype_id=%s" % pid)
            seen_ids.add(pid)
            seen_tokens.add(token)
            cfg.kind = cfg.kind.strip()
            if not cfg.kind:
                raise ExternalError("prototype_id=%s requires a non-empty kind" % cfg.id)

        return hosted

    def _load_recorder_config(self) -> RecorderConfig:
        dir_path = self._get_str("LOG_DIR_PATH", "logs", allow_none=True)
        if dir_path is not None:
            dir_path = dir_path.strip() or None

        level = self._get_str("LOG_LEVEL", "INFO").strip()
        log_format = self._get_str(
            "LOG_FORMAT",
            "%(asctime)s - [%(request_id)s] - %(name)s - %(levelname)s - %(message)s",
        )

        max_bytes = self._get_int("LOG_MAX_BYTES", 10485760)
        if max_bytes <= 0:
            raise ExternalError("LOG_MAX_BYTES must be > 0")

        backup_count = self._get_int("LOG_BACKUP_COUNT", 5)
        if backup_count < 0:
            raise ExternalError("LOG_BACKUP_COUNT must be >= 0")

        smoothing_window = self._get_int("SMOOTHING_WINDOW", 100)
        if smoothing_window <= 0:
            raise ExternalError("SMOOTHING_WINDOW must be > 0")

        return RecorderConfig(
            dir_path=dir_path,
            level=level,
            format=log_format,
            max_bytes=max_bytes,
            backup_count=backup_count,
            smoothing_window=smoothing_window,
        )

    def _load_local_conductor_config(self):
        private = ""
        if "LOCAL_CONDUCTOR_PRIVATE_KEY_PATH" in self.data:
            private = ext_str(
                "LOCAL_CONDUCTOR_PRIVATE_KEY_PATH",
                self.data["LOCAL_CONDUCTOR_PRIVATE_KEY_PATH"],
            )
        public = ""
        if "LOCAL_CONDUCTOR_PUBLIC_KEY_PATH" in self.data:
            public = ext_str(
                "LOCAL_CONDUCTOR_PUBLIC_KEY_PATH",
                self.data["LOCAL_CONDUCTOR_PUBLIC_KEY_PATH"],
            )
        address = ""
        if "LOCAL_CONDUCTOR_ADDRESS" in self.data:
            address = ext_str(
                "LOCAL_CONDUCTOR_ADDRESS",
                self.data["LOCAL_CONDUCTOR_ADDRESS"],
            )
        private = self._resolve_repo_path(private)
        public = self._resolve_repo_path(public)
        if private and not public:
            public = private + ".pub"
        return LocalConductorConfig(
            private_key_path=private,
            public_key_path=public,
            address=address,
        )
