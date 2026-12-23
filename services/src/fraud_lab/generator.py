"""Produces normal and fraudulent card transactions to Kafka."""

import argparse
import random
import time
from collections import Counter

from confluent_kafka import KafkaError, Message, Producer

from fraud_lab.cli import fraction, positive_int
from fraud_lab.config import BOOTSTRAP_SERVERS, SCENARIO_HEADER, TRANSACTIONS_TOPIC
from fraud_lab.scenarios import FRAUD_SCENARIOS, normal

HOT_CARD = 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=positive_int, default=10, help="events per second")
    parser.add_argument("--count", type=positive_int, help="stop after about this many events")
    parser.add_argument("--cards", type=positive_int, default=500)
    parser.add_argument("--fraud-share", type=fraction, default=0.02)
    parser.add_argument(
        "--hot-card-share",
        type=fraction,
        default=0.0,
        help="share of activity sent to a single card, to create a hot partition",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    results: Counter[str] = Counter()
    partitions: Counter[int] = Counter()

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        if error is not None:
            results["failed"] += 1
            print(f"delivery failed: {error}")
            return
        results["delivered"] += 1
        partitions[message.partition()] += 1

    # Idempotence stops producer retries from writing duplicates. It also
    # implies acks=all: a write succeeds once all in-sync replicas have it.
    producer = Producer(
        {"bootstrap.servers": BOOTSTRAP_SERVERS, "enable.idempotence": True}
    )
    sent = 0
    print(f"producing to {TRANSACTIONS_TOPIC} at {args.rate}/s, Ctrl+C to stop")
    try:
        while args.count is None or sent < args.count:
            is_hot = random.random() < args.hot_card_share
            card = HOT_CARD if is_hot else random.randrange(args.cards)
            is_fraud = random.random() < args.fraud_share
            scenario = random.choice(FRAUD_SCENARIOS) if is_fraud else normal

            for transaction in scenario(card, time.time_ns() // 1_000_000):
                producer.produce(
                    TRANSACTIONS_TOPIC,
                    key=transaction.card_id,
                    value=transaction.model_dump_json(),
                    headers={SCENARIO_HEADER: scenario.__name__},
                    on_delivery=on_delivery,
                )
                sent += 1
                producer.poll(0)  # Runs delivery callbacks.
                time.sleep(1 / args.rate)
    except KeyboardInterrupt:
        print("stopping")
    finally:
        # produce() only queues locally, so flush before exiting.
        unsent = producer.flush(30)
        print(f"sent={sent} {dict(results)} unsent={unsent}")
        print(f"per partition: {dict(sorted(partitions.items()))}")


if __name__ == "__main__":
    main()
