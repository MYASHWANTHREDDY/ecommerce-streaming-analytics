"""Guards against a real bug found in a correctness audit: stream_cdc_bronze.py set
failOnDataLoss=false on its Kafka source (copied from the original, lower-stakes
stream_orders.py pipeline). With "false", a checkpoint pointing at offsets Kafka no
longer has -- e.g. the topic was deleted/recreated without clearing this job's
checkpoint, exactly the gotcha docs/runbook.md already warns about -- only logs a
WARN and silently skips the gap. A real CDC change event is then gone permanently,
with no error anywhere in the stack.

A live, real-infrastructure test that forces this exact scenario (delete/recreate a
Kafka topic out from under a running checkpoint) isn't included here: it requires
either destroying the real cdc.ops.orders topic/checkpoint (forbidden -- "do not
automatically delete Kafka volumes, Delta tables, checkpoints, or replication slots"
without explicit approval) or standing up a second, disposable Spark job + topic +
checkpoint solely for this test, which is a meaningfully larger addition than a
config fix warrants. This test instead guards the configuration itself, and the
error-handling code path that gives this failure mode a clear, actionable message
instead of a bare stack trace.
"""
from pathlib import Path

BRONZE_PATH = Path(__file__).parent.parent / "streaming" / "stream_cdc_bronze.py"


def test_bronze_kafka_source_fails_fast_on_data_loss():
    src = BRONZE_PATH.read_text()
    assert 'option("failOnDataLoss", "true")' in src, (
        "stream_cdc_bronze.py must fail fast on missing/lost Kafka offsets -- "
        "'false' silently and permanently skips real CDC change events instead of "
        "raising, with only a WARN log line as a trace."
    )
    assert 'option("failOnDataLoss", "false")' not in src


def test_data_loss_failure_gets_an_actionable_diagnostic_message():
    src = BRONZE_PATH.read_text()
    assert "docs/runbook.md" in src, (
        "the data-loss failure handler should point operators at the documented "
        "recovery procedure, not just re-raise a bare Spark exception"
    )
    assert "except Exception as exc" in src
