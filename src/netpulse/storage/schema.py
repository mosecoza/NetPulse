"""SQLite schema (SPEC section 8)."""

from __future__ import annotations

SCHEMA_VERSION = 1

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ping_agg_1m (
    ts_minute INTEGER PRIMARY KEY,
    gw_min_ms REAL,
    gw_avg_ms REAL,
    gw_p95_ms REAL,
    ext_avg_ms REAL,
    ext_p95_ms REAL,
    dns_avg_ms REAL,
    loss_pct REAL
);

CREATE TABLE IF NOT EXISTS ping_agg_daily (
    ts_day INTEGER PRIMARY KEY,
    gw_avg_ms REAL,
    ext_avg_ms REAL,
    ext_p95_ms REAL,
    loss_pct REAL,
    total_outage_sec INTEGER
);

CREATE TABLE IF NOT EXISTS wifi_agg_1m (
    ts_minute INTEGER NOT NULL,
    bssid TEXT NOT NULL,
    ssid TEXT,
    channel INTEGER,
    sample_count INTEGER NOT NULL,
    rssi_min_dbm INTEGER,
    rssi_avg_dbm INTEGER,
    rx_avg_mbps INTEGER,
    PRIMARY KEY (ts_minute, bssid)
);
CREATE INDEX IF NOT EXISTS idx_wifi_agg_ts ON wifi_agg_1m(ts_minute DESC);

CREATE TABLE IF NOT EXISTS speed_tests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT UNIQUE NOT NULL,
    trace_id TEXT NOT NULL,
    ts_epoch INTEGER NOT NULL,
    download_mbps REAL,
    upload_mbps REAL,
    idle_ping_ms REAL,
    loaded_ping_ms REAL,
    jitter_ms REAL,
    server_name TEXT
);

CREATE TABLE IF NOT EXISTS anomaly_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_epoch INTEGER NOT NULL,
    start_time TEXT NOT NULL,
    end_time TEXT,
    duration_ms INTEGER,
    duration_sec INTEGER,
    fault_code TEXT NOT NULL,
    confidence TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    summary TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_ts_id ON anomaly_events(ts_epoch DESC, id DESC);

CREATE TABLE IF NOT EXISTS isp_probe_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    trace_id TEXT NOT NULL,
    ts_epoch INTEGER NOT NULL,
    target_domain TEXT NOT NULL,
    isp_dns_ip TEXT,
    doh_dns_ip TEXT,
    dns_status TEXT,
    tls_sni_status TEXT,
    unthrottled_mbps REAL,
    vpn_tunnel_mbps REAL,
    throttling_detected INTEGER
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    endpoint TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    run_id TEXT NOT NULL,
    trace_id TEXT NOT NULL,
    job_status TEXT NOT NULL CHECK (job_status IN ('RUNNING', 'COMPLETED', 'FAILED', 'DEFERRED')),
    status_code INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_epoch INTEGER NOT NULL,
    expires_epoch INTEGER NOT NULL,
    PRIMARY KEY (endpoint, idem_key)
);
CREATE INDEX IF NOT EXISTS idx_idem_expires ON idempotency_keys(expires_epoch);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""
