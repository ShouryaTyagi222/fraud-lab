import pytest
from pydantic import ValidationError

from fraud_lab.events import Transaction
from fraud_lab.scenarios import (
    FRAUD_SCENARIOS,
    card_testing,
    impossible_travel,
    normal,
    velocity,
)

NOW_MS = 1_800_000_000_000
CARD = 7


@pytest.mark.parametrize("scenario", [normal, *FRAUD_SCENARIOS])
def test_events_share_one_card_and_are_ordered(scenario):
    events = scenario(CARD, NOW_MS)
    times = [event.event_time_ms for event in events]

    assert {event.card_id for event in events} == {"card-0007"}
    assert times == sorted(times)
    assert times[-1] == NOW_MS


def test_card_testing_ends_with_a_large_purchase():
    *probes, final = card_testing(CARD, NOW_MS)

    assert all(probe.amount_minor <= 200 for probe in probes)
    assert final.amount_minor >= 80_000


def test_velocity_fits_many_purchases_in_ten_seconds():
    events = velocity(CARD, NOW_MS)

    assert len(events) >= 5
    assert events[-1].event_time_ms - events[0].event_time_ms <= 10_000


def test_impossible_travel_changes_country():
    first, second = impossible_travel(CARD, NOW_MS)

    assert first.country != second.country


def test_transaction_survives_json_and_rejects_bad_amounts():
    event = normal(CARD, NOW_MS)[0]

    assert Transaction.model_validate_json(event.model_dump_json()) == event
    with pytest.raises(ValidationError):
        Transaction.model_validate({**event.model_dump(), "amount_minor": 0})
