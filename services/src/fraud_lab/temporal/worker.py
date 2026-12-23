"""Runs the Temporal worker that executes FraudCaseWorkflow and its activities."""

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from fraud_lab.config import TEMPORAL_ADDRESS, TEMPORAL_TASK_QUEUE
from fraud_lab.temporal.activities import (
    block_card_permanently,
    escalate_to_analyst,
    hold_card,
    notify_cardholder,
    release_card,
)
from fraud_lab.temporal.workflows import FraudCaseWorkflow


async def _run() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = await Client.connect(TEMPORAL_ADDRESS)
    worker = Worker(
        client,
        task_queue=TEMPORAL_TASK_QUEUE,
        workflows=[FraudCaseWorkflow],
        activities=[
            hold_card,
            notify_cardholder,
            release_card,
            block_card_permanently,
            escalate_to_analyst,
        ],
    )
    print(f"Temporal worker listening on task queue '{TEMPORAL_TASK_QUEUE}' ({TEMPORAL_ADDRESS})")
    await worker.run()


def main() -> None:
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        print("worker stopped")


if __name__ == "__main__":
    main()
