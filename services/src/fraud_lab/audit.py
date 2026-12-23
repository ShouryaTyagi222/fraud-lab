"""Checks Flink's alerts against alerts recomputed from stored transactions.

The rules are deliberately reimplemented here, using the default thresholds, so
that a bug or data loss in the Flink job cannot hide itself.
"""

import json
from collections import Counter, defaultdict
from collections.abc import Iterable

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from fraud_lab.config import ALERTS_TOPIC, BOOTSTRAP_SERVERS, TRANSACTIONS_TOPIC
from fraud_lab.events import Transaction

VELOCITY_WINDOW_MS = 10_000
VELOCITY_COUNT = 5
PROBE_WINDOW_MS = 60_000
PROBE_COUNT = 3
PROBE_MAX_MINOR = 200
LARGE_MIN_MINOR = 80_000
TRAVEL_WINDOW_MS = 30 * 60_000


def read_all(topic: str) -> list[bytes]:
    """Returns every committed message, in stored order within each partition."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": "audit",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        }
    )
    try:
        partitions = consumer.list_topics(topic, timeout=20).topics[topic].partitions
        offsets = {
            p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=20)[0]
            for p in partitions
        }
        consumer.assign([TopicPartition(topic, p, low) for p, low in offsets.items()])
        values = []
        unfinished = set(partitions)
        while unfinished:
            message = consumer.poll(20)
            if message is None:
                raise TimeoutError(f"no data from {topic} partitions {sorted(unfinished)}")
            error = message.error()
            if error is None:
                values.append(message.value())
            elif error.code() == KafkaError._PARTITION_EOF:
                unfinished.discard(message.partition())
            else:
                raise KafkaException(error)
        return values
    finally:
        consumer.close()


def expected_alert_ids(transactions: Iterable[Transaction]) -> set[str]:
    expected: set[str] = set()
    recent: dict[str, list[int]] = defaultdict(list)
    probes: dict[str, list[int]] = defaultdict(list)
    latest: dict[str, Transaction] = {}

    for tx in transactions:
        card, now = tx.card_id, tx.event_time_ms

        recent[card] = [t for t in recent[card] if t >= now - VELOCITY_WINDOW_MS] + [now]
        if len(recent[card]) == VELOCITY_COUNT:
            expected.add(f"velocity:{tx.transaction_id}")

        probes[card] = [t for t in probes[card] if t >= now - PROBE_WINDOW_MS]
        if tx.amount_minor <= PROBE_MAX_MINOR:
            probes[card].append(now)
        elif tx.amount_minor >= LARGE_MIN_MINOR and len(probes[card]) >= PROBE_COUNT:
            expected.add(f"card_testing:{tx.transaction_id}")
            probes[card] = []

        previous = latest.get(card)
        if (
            previous is not None
            and previous.country != tx.country
            and abs(now - previous.event_time_ms) <= TRAVEL_WINDOW_MS
        ):
            expected.add(f"impossible_travel:{tx.transaction_id}")
        if previous is None or now >= previous.event_time_ms:
            latest[card] = tx

    return expected


def main() -> None:
    transactions = [Transaction.model_validate_json(v) for v in read_all(TRANSACTIONS_TOPIC)]
    unique_transactions = len({tx.transaction_id for tx in transactions})
    expected = expected_alert_ids(transactions)
    alerts = Counter(json.loads(value)["alert_id"] for value in read_all(ALERTS_TOPIC))

    print(
        f"transactions: stored={len(transactions)} "
        f"duplicates={len(transactions) - unique_transactions}"
    )
    print(
        f"alerts: expected={len(expected)} missing={len(expected - alerts.keys())} "
        f"unexpected={len(alerts.keys() - expected)} "
        f"duplicates={alerts.total() - len(alerts)}"
    )


if __name__ == "__main__":
    main()
