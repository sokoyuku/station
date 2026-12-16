class _Values:
    login_start_wait_seconds = 10
    login_device_limit_seconds = 5
    login_device_limit_cap_seconds = 60
    codex_inflight = 4
    codex_pause_seconds = 30
    account_backoff_cap_seconds = 60
    connect_timeout_seconds = 10
    io_timeout_seconds = 60
    long_io_timeout_seconds = 300
    turn_timeout_seconds = 1800
    stream_idle_timeout_seconds = 120
    ws_read_timeout_seconds = 90
    process_stop_timeout_seconds = 5
    lock_timeout_seconds = 1800
    db_timeout_seconds = 60
    idle_wait_timeout_seconds = 30
    drain_timeout_seconds = 30
    inbound_retry_base_seconds = 0.25
    inbound_retry_max_seconds = 30
    inbound_retry_max_attempts = 32
    otp_ttl_seconds = 360
    otp_max_attempts = 5
    typing_interval_seconds = 4
    cli_max_running = 8
    cli_max_kept = 32
    cli_default_wait_seconds = 60
    cli_max_wait_seconds = 300
    transcript_chars = 1200
    consul_timeout_seconds = 30
    conductor_timeout_seconds = 300
    user_agent = "station"


values = _Values()

RUNTIME_ATTRS = (
    "login_start_wait_seconds",
    "login_device_limit_seconds",
    "login_device_limit_cap_seconds",
    "codex_inflight",
    "codex_pause_seconds",
    "account_backoff_cap_seconds",
    "connect_timeout_seconds",
    "io_timeout_seconds",
    "long_io_timeout_seconds",
    "turn_timeout_seconds",
    "stream_idle_timeout_seconds",
    "ws_read_timeout_seconds",
    "process_stop_timeout_seconds",
    "lock_timeout_seconds",
    "db_timeout_seconds",
    "idle_wait_timeout_seconds",
    "drain_timeout_seconds",
    "inbound_retry_base_seconds",
    "inbound_retry_max_seconds",
    "inbound_retry_max_attempts",
    "otp_ttl_seconds",
    "otp_max_attempts",
    "typing_interval_seconds",
    "cli_max_running",
    "cli_max_kept",
    "cli_default_wait_seconds",
    "cli_max_wait_seconds",
    "transcript_chars",
    "consul_timeout_seconds",
    "conductor_timeout_seconds",
    "user_agent",
)

LIVE_SERVER_ATTRS = (
    "isolate_after",
    "outbound_retry_attempts",
    "outbound_retry_base_seconds",
    "outbound_circuit_failures",
    "outbound_circuit_cooldown_seconds",
    "login_device_burst_grok",
    "login_device_burst_gpt",
) + RUNTIME_ATTRS


def apply_runtime(server):
    for name in RUNTIME_ATTRS:
        setattr(values, name, getattr(server, name))
