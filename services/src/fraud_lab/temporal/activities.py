"""Temporal activities: side-effecting steps that Temporal can safely retry."""

from dataclasses import dataclass

from temporalio import activity


@dataclass(frozen=True)
class FraudAlertInput:
    alert_id: str
    card_id: str
    transaction_id: str
    rule: str
    reason: str
    amount_minor: int
    country: str
    event_time_ms: int


@activity.defn
async def hold_card(alert: FraudAlertInput) -> str:
    activity.logger.info("Temporary hold placed on %s (alert=%s)", alert.card_id, alert.alert_id)
    return f"held:{alert.card_id}"


@activity.defn
async def notify_cardholder(alert: FraudAlertInput) -> str:
    amount = f"{alert.amount_minor / 100:.2f}"
    activity.logger.info(
        "Sent verification prompt to %s: %s in %s (%s)",
        alert.card_id,
        amount,
        alert.country,
        alert.rule,
    )
    return f"notified:{alert.card_id}"


@activity.defn
async def release_card(alert: FraudAlertInput) -> str:
    activity.logger.info("Compensation: released hold on %s", alert.card_id)
    return f"released:{alert.card_id}"


@activity.defn
async def block_card_permanently(alert: FraudAlertInput) -> str:
    activity.logger.info("Permanently blocked %s due to confirmed fraud", alert.card_id)
    return f"blocked:{alert.card_id}"


@activity.defn
async def escalate_to_analyst(alert: FraudAlertInput) -> str:
    activity.logger.info("Escalated %s to fraud analyst (no user reply)", alert.alert_id)
    return f"escalated:{alert.alert_id}"
