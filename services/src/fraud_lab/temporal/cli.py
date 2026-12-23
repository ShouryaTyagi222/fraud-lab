"""Sends a cardholder decision signal (legit or fraud) to a running FraudCaseWorkflow."""

import argparse
import asyncio

from temporalio.client import Client

from fraud_lab.config import TEMPORAL_ADDRESS
from fraud_lab.temporal.workflows import FraudCaseWorkflow


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow_id", help="the alert_id, e.g. card_testing:<uuid>")
    parser.add_argument("decision", choices=("legit", "fraud"))
    return parser.parse_args()


async def _run(args: argparse.Namespace) -> None:
    client = await Client.connect(TEMPORAL_ADDRESS)
    handle = client.get_workflow_handle(args.workflow_id)
    if args.decision == "legit":
        await handle.signal(FraudCaseWorkflow.confirm_legit)
    else:
        await handle.signal(FraudCaseWorkflow.confirm_fraud)
    result = await handle.result()
    print(f"workflow {args.workflow_id} -> {result}")


def main() -> None:
    asyncio.run(_run(parse_args()))


if __name__ == "__main__":
    main()
