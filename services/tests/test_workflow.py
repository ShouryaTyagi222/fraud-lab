import asyncio

import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from fraud_lab.temporal.activities import (
    FraudAlertInput,
    block_card_permanently,
    escalate_to_analyst,
    hold_card,
    notify_cardholder,
    release_card,
)
from fraud_lab.temporal.workflows import FraudCaseWorkflow

ACTIVITIES = [
    hold_card,
    notify_cardholder,
    release_card,
    block_card_permanently,
    escalate_to_analyst,
]


def sample_alert(alert_id: str) -> FraudAlertInput:
    return FraudAlertInput(
        alert_id=alert_id,
        card_id="card-0007",
        transaction_id="tx-1",
        rule="card_testing",
        reason="3 small probes followed by 120000 minor units",
        amount_minor=120_000,
        country="US",
        event_time_ms=1_800_000_000_000,
    )


def test_workflow_releases_card_when_user_confirms_legit():
    async def run() -> None:
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue="test-q",
                workflows=[FraudCaseWorkflow],
                activities=ACTIVITIES,
            ):
                handle = await env.client.start_workflow(
                    FraudCaseWorkflow.run,
                    args=[sample_alert("case-legit"), 60],
                    id="case-legit",
                    task_queue="test-q",
                )
                await handle.signal(FraudCaseWorkflow.confirm_legit)
                assert await handle.result() == "RELEASED_BY_USER"

    asyncio.run(run())


def test_workflow_blocks_card_when_user_confirms_fraud():
    async def run() -> None:
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue="test-q",
                workflows=[FraudCaseWorkflow],
                activities=ACTIVITIES,
            ):
                handle = await env.client.start_workflow(
                    FraudCaseWorkflow.run,
                    args=[sample_alert("case-fraud"), 60],
                    id="case-fraud",
                    task_queue="test-q",
                )
                await handle.signal(FraudCaseWorkflow.confirm_fraud)
                assert await handle.result() == "BLOCKED_CONFIRMED_FRAUD"

    asyncio.run(run())


def test_workflow_escalates_on_timeout():
    async def run() -> None:
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue="test-q",
                workflows=[FraudCaseWorkflow],
                activities=ACTIVITIES,
            ):
                result = await env.client.execute_workflow(
                    FraudCaseWorkflow.run,
                    args=[sample_alert("case-timeout"), 60],
                    id="case-timeout",
                    task_queue="test-q",
                )
                assert result == "ESCALATED_TIMEOUT"

    asyncio.run(run())
