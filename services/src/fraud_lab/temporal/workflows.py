"""Durable fraud case workflow: hold -> notify -> wait for signal/timeout -> resolve."""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from fraud_lab.temporal.activities import (
        FraudAlertInput,
        block_card_permanently,
        escalate_to_analyst,
        hold_card,
        notify_cardholder,
        release_card,
    )

ACTIVITY_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    maximum_attempts=5,
)


@workflow.defn
class FraudCaseWorkflow:
    def __init__(self) -> None:
        self._decision: str | None = None
        self._status: str = "OPENED"

    @workflow.signal
    def confirm_legit(self) -> None:
        self._decision = "legit"

    @workflow.signal
    def confirm_fraud(self) -> None:
        self._decision = "fraud"

    @workflow.query
    def get_status(self) -> str:
        return self._status

    @workflow.run
    async def run(self, alert: FraudAlertInput, wait_seconds: int = 60) -> str:
        self._status = "HOLDING_CARD"
        await workflow.execute_activity(
            hold_card,
            alert,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=ACTIVITY_RETRY,
        )

        self._status = "NOTIFYING_USER"
        await workflow.execute_activity(
            notify_cardholder,
            alert,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=ACTIVITY_RETRY,
        )

        self._status = "WAITING_FOR_USER"
        try:
            await workflow.wait_condition(
                lambda: self._decision is not None,
                timeout=timedelta(seconds=wait_seconds),
            )
        except asyncio.TimeoutError:
            self._status = "ESCALATING"
            await workflow.execute_activity(
                escalate_to_analyst,
                alert,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=ACTIVITY_RETRY,
            )
            self._status = "ESCALATED_TIMEOUT"
            return self._status

        if self._decision == "legit":
            self._status = "RELEASING_CARD"
            await workflow.execute_activity(
                release_card,
                alert,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=ACTIVITY_RETRY,
            )
            self._status = "RELEASED_BY_USER"
            return self._status

        self._status = "BLOCKING_CARD"
        await workflow.execute_activity(
            block_card_permanently,
            alert,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=ACTIVITY_RETRY,
        )
        self._status = "BLOCKED_CONFIRMED_FRAUD"
        return self._status
