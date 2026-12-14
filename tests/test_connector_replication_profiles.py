"""A real audit finding: connectors/orders-connector.json hardcoded
topic.creation.default.replication.factor=1 regardless of which Kafka profile
(single-broker default vs. docker-compose.multi-broker.yml's RF3/minISR2 override)
was active -- so cdc.ops.orders would always be created with RF 1, even under the
3-broker profile, undermining that profile's own "survives a broker kill" claim for
this specific topic. The fix adds a second connector file for the multi-broker
profile; this guards that both files stay internally consistent with their
respective Kafka profile's RF/minISR. Not live-tested under an actual running
3-broker cluster -- see docs/runbook.md's note on why.
"""
import json
from pathlib import Path

REPO_ROOT = Path(__file__).parent.parent
SINGLE_BROKER = REPO_ROOT / "connectors" / "orders-connector.json"
MULTI_BROKER = REPO_ROOT / "connectors" / "orders-connector.multi-broker.json"


def test_both_connector_files_are_valid_json_with_the_same_connector_name():
    single = json.loads(SINGLE_BROKER.read_text())
    multi = json.loads(MULTI_BROKER.read_text())
    assert single["name"] == multi["name"] == "orders-connector"


def test_single_broker_profile_uses_rf1_min_isr1():
    config = json.loads(SINGLE_BROKER.read_text())["config"]
    assert config["topic.creation.default.replication.factor"] == "1"
    # matches docker-compose.yml's KAFKA_MIN_INSYNC_REPLICAS: 1 default -- RF1
    # cannot satisfy minISR > 1, so this topic must not request more than the
    # single-broker cluster can actually provide.
    assert config.get("topic.creation.default.min.insync.replicas", "1") == "1"


def test_multi_broker_profile_uses_rf3_min_isr2():
    config = json.loads(MULTI_BROKER.read_text())["config"]
    assert config["topic.creation.default.replication.factor"] == "3"
    assert config["topic.creation.default.min.insync.replicas"] == "2"


def test_partition_count_is_independent_of_broker_profile():
    single = json.loads(SINGLE_BROKER.read_text())["config"]
    multi = json.loads(MULTI_BROKER.read_text())["config"]
    assert single["topic.creation.default.partitions"] == multi["topic.creation.default.partitions"] == "3"


def test_the_two_files_differ_only_in_replication_settings():
    single = json.loads(SINGLE_BROKER.read_text())["config"]
    multi = json.loads(MULTI_BROKER.read_text())["config"]
    replication_keys = {
        "topic.creation.default.replication.factor",
        "topic.creation.default.min.insync.replicas",
    }
    single_rest = {k: v for k, v in single.items() if k not in replication_keys}
    multi_rest = {k: v for k, v in multi.items() if k not in replication_keys}
    assert single_rest == multi_rest, (
        "the two connector profiles diverged on something other than replication "
        "settings -- that's unexpected and should be reconciled"
    )
