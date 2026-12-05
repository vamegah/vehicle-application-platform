"""Task 6.11: platform/kafka/topics.txt, the topics the kafka-init job of platform/docker-compose.yml creates (the local broker does
not auto-create topics), equals the Kafka topics the AsyncAPI documents define: one line per channel address with the
partition count of its Kafka binding, and 3 partitions for a dead-letter topic (`dlt.<name>`), which has no binding."""
from __future__ import annotations
import re
import unittest
from pathlib import Path
import yaml
REPO = Path(__file__).resolve().parents[2]
ASYNCAPI = REPO / "contracts" / "asyncapi"
TOPICS = REPO / "platform" / "kafka" / "topics.txt"
DEAD_LETTER_PARTITIONS = 3
def contract_topics() -> dict[str, int]:
    topics: dict[str, int] = {}
    for path in sorted(ASYNCAPI.glob("*.yaml")):
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        for channel in (document.get("channels") or {}).values():
            if "$ref" in channel or "address" not in channel:
                continue  # a reference to a channel that another document defines
            partitions = ((channel.get("bindings") or {}).get("kafka") or {}).get("partitions")
            if partitions is None and channel["address"].startswith("dlt."):
                partitions = DEAD_LETTER_PARTITIONS
            topics[channel["address"]] = partitions
    return topics
def listed_topics() -> dict[str, int]:
    found: dict[str, int] = {}
    for number, line in enumerate(TOPICS.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip() or line.startswith("#"):
            continue
        match = re.fullmatch(r"([a-z][a-z0-9.-]*) ([1-9][0-9]*)", line)
        assert match, f"{TOPICS.name}:{number}: not '<topic> <partitions>': {line!r}"
        assert match.group(1) not in found, f"{TOPICS.name}:{number}: {match.group(1)} is listed twice"
        found[match.group(1)] = int(match.group(2))
    return found
class KafkaTopics(unittest.TestCase):
    def test_every_channel_has_a_partition_count(self):
        self.assertEqual({t: p for t, p in contract_topics().items() if not isinstance(p, int) or p < 1}, {})
    def test_the_topic_list_equals_the_contract_topics(self):
        contract, listed = contract_topics(), listed_topics()
        self.assertEqual(sorted(set(contract) - set(listed)), [], "contract topics missing from platform/kafka/topics.txt")
        self.assertEqual(sorted(set(listed) - set(contract)), [], "topics in platform/kafka/topics.txt that no contract defines")
        self.assertEqual({t: p for t, p in listed.items() if contract[t] != p}, {}, "partition counts differ from the contract")
    def test_the_list_is_sorted_and_in_the_compose_job(self):
        names = list(listed_topics())
        self.assertEqual(names, sorted(names))
        compose = (REPO / "platform" / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn("./kafka/topics.txt:/topics.txt:ro", compose)
        self.assertIn("kafka-init:", compose)
    def test_the_topic_for_identity_events_exists_with_the_contract_partitions(self):
        self.assertEqual(listed_topics()["vehicle.identity.resolved"], 12)
if __name__ == "__main__":
    unittest.main()
