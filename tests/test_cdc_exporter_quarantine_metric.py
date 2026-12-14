"""Guards the cdc_silver_quarantine_rows metric added to monitoring/cdc_exporter/
cdc_exporter.py, mirroring the existing cdc_bronze_quarantine_rows pattern for
Silver's new business-payload quarantine (streaming/stream_cdc_silver.py). A live
scrape against the real stack is covered by the audit's own manual verification (see
docs/resume-evidence.md) -- this is the fast structural guard that the metric stays
wired up: the env var, the dict key, and the DuckDB read all present together.
"""
from pathlib import Path

EXPORTER_PATH = (
    Path(__file__).parent.parent / "monitoring" / "cdc_exporter" / "cdc_exporter.py"
)
_SRC = EXPORTER_PATH.read_text()


def test_silver_quarantine_metric_is_wired_up():
    assert 'SILVER_CDC_QUARANTINE_PATH = os.environ.get("SILVER_CDC_QUARANTINE_PATH"' in _SRC
    assert '"cdc_silver_quarantine_rows": _delta_row_count(SILVER_CDC_QUARANTINE_PATH)' in _SRC
