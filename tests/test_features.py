"""Feature rules on single payments, with every window tested exactly on its edge."""

import math

import pytest

from upi_sentinel.features import (
    DAY,
    HISTORY,
    HOUR,
    MINUTE,
    PAYEE_FEATURES,
    PAYER_FEATURES,
    RECEIVED_HISTORY,
    Received,
    Sent,
    distance_km,
    payee_features,
    payer_features,
)

NOW = 100 * DAY


def sent(ts, amount=100.0, payee="shop", device="d1", lat=18.5, lon=73.8, success=True, name=None):
    return Sent(ts, name or f"t{ts}", amount, payee, device, lat, lon, success)


def got(ts, payer="p1", amount=100.0, success=True):
    return Received(ts, f"r{ts}{payer}", amount, payer, success)


def test_the_payment_itself_and_later_ones_are_never_counted():
    now = sent(NOW)
    past = [sent(NOW - 1), sent(NOW, name="same moment"), sent(NOW + 1), now]
    features = payer_features(now, past, [got(NOW - 1), got(NOW, "p2"), got(NOW + 1, "p3")])
    assert (features["sent_1m"], features["sent_30d"], features["got_payers_6h"]) == (1, 1, 1)
    assert payee_features(NOW, [got(NOW - 1), got(NOW, "p2")])["payee_payers_60m"] == 1


@pytest.mark.parametrize(
    ("feature", "window"),
    [("sent_1m", MINUTE), ("sent_5m", 5 * MINUTE), ("sent_60m", HOUR), ("sent_30d", HISTORY)],
)
def test_payer_windows_include_their_first_moment(feature, window):
    assert payer_features(sent(NOW), [sent(NOW - window)], [])[feature] == 1
    assert payer_features(sent(NOW), [sent(NOW - window - 1)], [])[feature] == 0


def test_received_windows_include_their_first_moment():
    edge, outside = NOW - RECEIVED_HISTORY, NOW - RECEIVED_HISTORY - 1
    assert payer_features(sent(NOW), [], [got(edge)])["got_payers_6h"] == 1
    assert payer_features(sent(NOW), [], [got(outside)])["got_payers_6h"] == 0
    assert payee_features(NOW, [got(NOW - HOUR)])["payee_received_60m"] == 1
    assert payee_features(NOW, [got(NOW - HOUR - 1)])["payee_received_60m"] == 0


def test_payers_and_payees_are_counted_once_and_failed_payments_move_no_money():
    rows = [got(NOW - 3, "a", 10), got(NOW - 2, "a", 20), got(NOW - 1, "b", 40, success=False)]
    assert payee_features(NOW, rows) == {
        "payee_payers_60m": 2,
        "payee_received_60m": 3,
        "payee_amount_60m": 30.0,
    }
    past = [sent(NOW - 2, 10, "x"), sent(NOW - 1, 20, "x", success=False)]
    features = payer_features(sent(NOW), past, rows)
    assert (features["payees_60m"], features["sent_amount_60m"]) == (1, 10.0)
    assert (features["got_payers_6h"], features["got_amount_6h"]) == (2, 30.0)


def test_a_first_payment_has_no_history_to_compare_with():
    features = payer_features(sent(NOW), [], [])
    unknown = {name for name, value in features.items() if value is None}
    assert unknown == {
        "amount_zscore",
        "amount_vs_max",
        "new_payee",
        "device_age_minutes",
        "minutes_since_last",
        "km_from_last",
        "speed_kmh",
    }
    assert set(features) == set(PAYER_FEATURES)
    assert set(payee_features(NOW, [])) == set(PAYEE_FEATURES)


def test_amount_is_compared_with_the_payers_own_history_from_five_payments():
    past = [sent(NOW - i * HOUR, 100.0) for i in range(1, 6)]
    assert payer_features(sent(NOW, 1000), past[:4], [])["amount_zscore"] is None
    features = payer_features(sent(NOW, 1000), past, [])
    # Identical past amounts have no spread, so the floor of 0.3 applies
    assert features["amount_zscore"] == pytest.approx(math.log(10) / 0.3)
    assert features["amount_vs_max"] == 10


def test_device_age_starts_at_its_first_use():
    past = [sent(NOW - 30 * MINUTE, device="new"), sent(NOW - 10 * MINUTE, device="new")]
    assert payer_features(sent(NOW, device="new"), past, [])["device_age_minutes"] == 30
    assert payer_features(sent(NOW, device="other"), past, [])["device_age_minutes"] == 0


def test_new_payee():
    past = [sent(NOW - HOUR, payee="shop")]
    assert payer_features(sent(NOW, payee="shop"), past, [])["new_payee"] == 0
    assert payer_features(sent(NOW, payee="other"), past, [])["new_payee"] == 1


def test_travel_uses_the_last_payment_with_a_location():
    mumbai = {"lat": 19.076, "lon": 72.8777}
    delhi = {"lat": 28.7041, "lon": 77.1025}
    past = [sent(NOW - HOUR, **mumbai), sent(NOW - MINUTE, lat=None, lon=None)]
    features = payer_features(sent(NOW, **delhi), past, [])
    assert features["km_from_last"] == pytest.approx(1153, abs=5)
    assert features["speed_kmh"] == pytest.approx(features["km_from_last"])
    assert payer_features(sent(NOW, lat=None, lon=None), past, [])["speed_kmh"] is None


def test_speed_never_divides_by_less_than_a_minute():
    features = payer_features(sent(NOW, lat=19.5), [sent(NOW - 1)], [])
    assert features["speed_kmh"] == pytest.approx(features["km_from_last"] * 60)


def test_distance_handles_the_same_and_the_opposite_point():
    assert distance_km(10, 20, 10, 20) == 0
    assert distance_km(0, 0, 0, 180) == pytest.approx(math.pi * 6371)


def test_equal_times_are_ordered_by_id_whatever_the_input_order():
    a = sent(NOW - 1, lat=10.0, name="a")
    b = sent(NOW - 1, lat=None, lon=None, name="b")
    c = sent(NOW - 1, lat=20.0, name="c")
    results = [payer_features(sent(NOW, lat=20.0), order, []) for order in ([a, b, c], [c, b, a])]
    assert results[0] == results[1]
    assert results[0]["km_from_last"] == 0
