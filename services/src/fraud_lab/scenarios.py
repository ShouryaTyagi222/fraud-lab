"""Transaction patterns. Each returns one card's events in event-time order."""

import random
from collections.abc import Callable

from fraud_lab.events import Transaction

COUNTRIES = ("IN", "US", "GB", "DE", "SG", "BR")
MERCHANT_COUNT = 200
MINUTE_MS = 60_000


def card_id(index: int) -> str:
    return f"card-{index:04d}"


def home_country(index: int) -> str:
    return COUNTRIES[index % len(COUNTRIES)]


def _purchase(
    card: int, time_ms: int, amount_range: tuple[int, int], country: str | None = None
) -> Transaction:
    return Transaction(
        card_id=card_id(card),
        merchant_id=f"merchant-{random.randrange(MERCHANT_COUNT):03d}",
        amount_minor=random.randint(*amount_range),
        currency="USD",
        country=country or home_country(card),
        event_time_ms=time_ms,
    )


def normal(card: int, now_ms: int) -> list[Transaction]:
    return [_purchase(card, now_ms, (500, 15_000))]


def card_testing(card: int, now_ms: int) -> list[Transaction]:
    probes = [
        _purchase(card, now_ms - offset_ms, (50, 200))
        for offset_ms in (15_000, 10_000, 5_000)
    ]
    return [*probes, _purchase(card, now_ms, (80_000, 200_000))]


def velocity(card: int, now_ms: int) -> list[Transaction]:
    return [
        _purchase(card, now_ms - offset_ms, (1_000, 10_000))
        for offset_ms in range(7_000, -1, -1_000)
    ]


def impossible_travel(card: int, now_ms: int) -> list[Transaction]:
    home = home_country(card)
    abroad = random.choice([country for country in COUNTRIES if country != home])
    return [
        _purchase(card, now_ms - 5 * MINUTE_MS, (500, 15_000)),
        _purchase(card, now_ms, (500, 15_000), country=abroad),
    ]


Scenario = Callable[[int, int], list[Transaction]]
FRAUD_SCENARIOS: tuple[Scenario, ...] = (card_testing, velocity, impossible_travel)
