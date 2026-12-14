"""Minimal Prometheus exporter for the CDC path (Debezium -> Kafka -> Spark Bronze ->
Spark Silver). No existing exporter in this repo covers it: kafka-exporter only sees
consumer-group lag (the CDC Spark jobs track progress via their own checkpoints, same
reason lag_reporter.py exists for the original pipeline), and Debezium Connect exposes
no Prometheus endpoint itself without a JMX agent this project doesn't inject (same
"no JMX agent" call documented in monitoring/prometheus.yml for Kafka).

Polls, every POLL_INTERVAL_SECONDS:
  - Kafka Connect's REST status for the orders connector (cdc_connector_up,
    cdc_connector_task_failed)
  - row counts straight off the real Delta tables via DuckDB's delta_scan (cdc_bronze_*,
    cdc_silver_orders_current_rows, cdc_silver_quarantine_rows)
  - marts.pipeline_progress in Postgres (cdc_pipeline_progress_lsn)

Serves plain-text Prometheus exposition format on /metrics -- stdlib http.server only,
no new third-party dependency beyond what duckdb/psycopg2/requests already pull in
elsewhere in this project.
"""
import json
import logging
import os
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Lock

import duckdb
import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("cdc_exporter")

CONNECT_URL = os.environ.get("CONNECT_URL", "http://debezium-connect:8083")
CONNECTOR_NAME = os.environ.get("CONNECTOR_NAME", "orders-connector")
BRONZE_CDC_PATH = os.environ.get("BRONZE_CDC_PATH", "/data/bronze_cdc")
BRONZE_CDC_QUARANTINE_PATH = os.environ.get("BRONZE_CDC_QUARANTINE_PATH", "/data/bronze_cdc_quarantine")
SILVER_ORDERS_CURRENT_PATH = os.environ.get("SILVER_ORDERS_CURRENT_PATH", "/data/silver_orders_current")
SILVER_CDC_QUARANTINE_PATH = os.environ.get("SILVER_CDC_QUARANTINE_PATH", "/data/silver_cdc_quarantine")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "analytics")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "pipeline")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "pipeline")
POLL_INTERVAL_SECONDS = int(os.environ.get("POLL_INTERVAL_SECONDS", "15"))
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "9309"))

_lock = Lock()
_latest_metrics_text = "# no scrape completed yet\n"


def _delta_row_count(path: str) -> int | None:
    try:
        con = duckdb.connect()
        con.execute("INSTALL delta")
        con.execute("LOAD delta")
        return con.execute(f"SELECT count(*) FROM delta_scan('{path}')").fetchone()[0]
    except Exception:
        # No Delta commit yet (job hasn't started/written its first batch) is the
        # expected steady state right after `make up` -- not an error worth logging.
        return None


def _connector_status() -> tuple[int, int]:
    """Returns (connector_up, any_task_failed) -- both 0/1, (0, 0) if unreachable."""
    try:
        with urllib.request.urlopen(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status", timeout=5) as resp:
            status = json.loads(resp.read())
    except (urllib.error.URLError, TimeoutError):
        return 0, 0
    connector_up = 1 if status.get("connector", {}).get("state") == "RUNNING" else 0
    any_failed = 1 if any(t.get("state") == "FAILED" for t in status.get("tasks", [])) else 0
    return connector_up, any_failed


def _pipeline_progress_lsn() -> int | None:
    try:
        conn = psycopg2.connect(
            host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=POSTGRES_DB, user=POSTGRES_USER, password=POSTGRES_PASSWORD
        )
        with conn, conn.cursor() as cur:
            cur.execute("SELECT last_committed_lsn FROM marts.pipeline_progress WHERE job_name = 'mart_order_status'")
            row = cur.fetchone()
            return row[0] if row else None
    except Exception:
        return None


def _render(metrics: dict[str, int | None]) -> str:
    lines = []
    for name, value in metrics.items():
        if value is not None:
            lines.append(f"{name} {value}")
    return "\n".join(lines) + "\n"


def _scrape_once() -> None:
    global _latest_metrics_text
    connector_up, any_task_failed = _connector_status()
    metrics = {
        "cdc_connector_up": connector_up,
        "cdc_connector_task_failed": any_task_failed,
        "cdc_bronze_rows": _delta_row_count(BRONZE_CDC_PATH),
        "cdc_bronze_quarantine_rows": _delta_row_count(BRONZE_CDC_QUARANTINE_PATH),
        "cdc_silver_orders_current_rows": _delta_row_count(SILVER_ORDERS_CURRENT_PATH),
        "cdc_silver_quarantine_rows": _delta_row_count(SILVER_CDC_QUARANTINE_PATH),
        "cdc_pipeline_progress_lsn": _pipeline_progress_lsn(),
    }
    text = _render(metrics)
    with _lock:
        _latest_metrics_text = text
    log.info("scraped: %s", {k: v for k, v in metrics.items() if v is not None})


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        with _lock:
            body = _latest_metrics_text.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass  # Prometheus scrapes every 15s -- would otherwise flood stdout.


def _poll_loop() -> None:
    while True:
        _scrape_once()
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    from threading import Thread

    Thread(target=_poll_loop, daemon=True).start()
    log.info("serving /metrics on :%d", LISTEN_PORT)
    HTTPServer(("0.0.0.0", LISTEN_PORT), _Handler).serve_forever()
