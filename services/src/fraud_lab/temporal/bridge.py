"""Consumes fraud-alerts from Kafka and starts one Temporal workflow per alert_id."""

import argparse
import asyncio
import json

from confluent_kafka import Consumer, KafkaException
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from fraud_lab.cli import positive_int
from fraud_lab.config import (
    ALERTS_TOPIC,
    BOOTSTRAP_SERVERS,
    TEMPORAL_ADDRESS,
    TEMPORAL_TASK_QUEUE,
)
from fraud_lab.temporal.activities import FraudAlertInput
from fraud_lab.temporal.workflows import FraudCaseWorkflow


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", default="temporal-alert-bridge")
    parser.add_argument("--count", type=positive_int, help="stop after this many alerts")
    parser.add_argument(
        "--wait-seconds",
        type=positive_int,
        default=60,
        help="how long each workflow waits for a user signal before escalating",
    )
    return parser.parse_args()


async def _run(args: argparse.Namespace) -> None:
    client = await Client.connect(TEMPORAL_ADDRESS)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            # Skips alerts from Flink transactions that were never committed.
            "isolation.level": "read_committed",
        }
    )
    consumer.subscribe([ALERTS_TOPIC])
    started = 0
    duplicates = 0
    print(f"bridging Kafka '{ALERTS_TOPIC}' -> Temporal '{TEMPORAL_TASK_QUEUE}' (Ctrl+C to stop)")
    try:
        while args.count is None or (started + duplicates) < args.count:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            payload = json.loads((message.value() or b"{}").decode())
            alert = FraudAlertInput(**payload)
            try:
                await client.start_workflow(
                    FraudCaseWorkflow.run,
                    args=[alert, args.wait_seconds],
                    id=alert.alert_id,
                    task_queue=TEMPORAL_TASK_QUEUE,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                )
                started += 1
                print(f"started workflow {alert.alert_id} ({alert.card_id})")
            except WorkflowAlreadyStartedError:
                duplicates += 1
                print(f"skipped duplicate {alert.alert_id}")
            consumer.commit(message=message, asynchronous=False)
    except KeyboardInterrupt:
        print("stopping bridge")
    finally:
        consumer.close()
        print(f"started={started} duplicates={duplicates}")


def main() -> None:
    asyncio.run(_run(parse_args()))


if __name__ == "__main__":
    main()
