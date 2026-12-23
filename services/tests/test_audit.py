import pytest

from fraud_lab.audit import expected_alert_ids
from fraud_lab.scenarios import FRAUD_SCENARIOS, normal

NOW_MS = 1_800_000_000_000


@pytest.mark.parametrize("scenario", FRAUD_SCENARIOS)
def test_each_fraud_scenario_raises_only_its_own_alert(scenario):
    alerts = expected_alert_ids(scenario(7, NOW_MS))

    assert [alert.split(":")[0] for alert in alerts] == [scenario.__name__]


def test_normal_purchase_raises_nothing():
    assert expected_alert_ids(normal(7, NOW_MS)) == set()
