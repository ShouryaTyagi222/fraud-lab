"""Prints transactions, with a choice of when offsets are committed."""

import argparse
import time

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from pydantic import ValidationError

from fraud_lab.cli import positive_int
from fraud_lab.config import BOOTSTRAP_SERVERS, SCENARIO_HEADER, TRANSACTIONS_TOPIC
from fraud_lab.events import Transaction


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", default="transaction-viewer")
    parser.add_argument("--count", type=positive_int, help="stop after at least this many")
    parser.add_argument("--batch", type=positive_int, default=20)
    parser.add_argument(
        "--delay-ms", type=positive_int, help="simulated processing time per event"
    )
    parser.add_argument(
        "--commit",
        choices=("after", "before"),
        default="after",
        help="after processing: a crash repeats events; before: a crash loses them",
    )
    return parser.parse_args()


def process(message: Message, delay_ms: int | None) -> None:
    if delay_ms:
        time.sleep(delay_ms / 1000)
    position = f"p{message.partition()}@{message.offset()}"
    try:
        transaction = Transaction.model_validate_json(message.value() or b"")
    except ValidationError as error:
        print(f"{position} invalid event: {error.error_count()} error(s)")
        return
    scenario = dict(message.headers() or []).get(SCENARIO_HEADER, b"unknown").decode()
    print(
        f"{position} {transaction.card_id} {transaction.country} "
        f"{transaction.amount_minor / 100:.2f} {transaction.currency} [{scenario}]"
    )


def print_assignment(_: Consumer, partitions: list[TopicPartition]) -> None:
    print(f"assigned partitions: {sorted(p.partition for p in partitions)}")


def main() -> None:
    args = parse_args()
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TRANSACTIONS_TOPIC], on_assign=print_assignment)
    processed = 0
    try:
        while args.count is None or processed < args.count:
            messages = consumer.consume(num_messages=args.batch, timeout=1.0)
            for message in messages:
                if message.error():
                    raise KafkaException(message.error())
            if not messages:
                continue
            if args.commit == "before":
                consumer.commit(asynchronous=False)
            for message in messages:
                process(message, args.delay_ms)
            if args.commit == "after":
                consumer.commit(asynchronous=False)
            processed += len(messages)
    except KeyboardInterrupt:
        print("stopping")
    finally:
        consumer.close()  # Leaves the group so partitions are reassigned at once.
        print(f"processed={processed}")


if __name__ == "__main__":
    main()
