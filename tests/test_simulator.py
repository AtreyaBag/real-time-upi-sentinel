import json
from collections import Counter
from datetime import UTC, date, datetime, timedelta

import pytest

from upi_sentinel.simulator import fraud
from upi_sentinel.simulator.cli import main
from upi_sentinel.simulator.delivery import Window, generate, run
from upi_sentinel.simulator.payments import UPI_LIMIT, honest_day
from upi_sentinel.simulator.world import Config, World, rng_for

START = datetime(2026, 12, 1, tzinfo=UTC)
WINDOW = Window(START, START + timedelta(days=2))
DAY = date(2026, 12, 1)
FEEDS = ["payments", "customers", "merchants", "labels"]


@pytest.fixture(scope="module")
def world():
    return World(Config(customers=1500, merchants=200))


@pytest.fixture(scope="module")
def generated(world):
    return generate(world, WINDOW)


@pytest.fixture(scope="module")
def landing(world, tmp_path_factory):
    path = tmp_path_factory.mktemp("landing")
    run(world, WINDOW, path, new_field_from=START + timedelta(days=1))
    return path


def read(landing, feed):
    files = sorted((landing / feed).iterdir())
    return [json.loads(line) for f in files for line in f.read_text().splitlines()]


def contents(landing):
    return {f.relative_to(landing): f.read_text() for f in landing.rglob("*") if f.is_file()}


# Reproducibility


def test_same_seed_gives_identical_files(landing, tmp_path):
    fresh = World(Config(customers=1500, merchants=200))
    run(fresh, WINDOW, tmp_path, new_field_from=START + timedelta(days=1))
    assert contents(tmp_path) == contents(landing)


def test_two_short_windows_equal_one_long_window(world, generated):
    middle = START + timedelta(hours=31)
    first = generate(world, Window(START, middle))
    second = generate(world, Window(middle, WINDOW.end))
    assert first[0] + second[0] == generated[0]


# Payments


def test_payments_are_valid_and_unique(generated):
    payments, _ = generated
    assert len({p["txn_id"] for p in payments}) == len(payments)
    assert all(0 < p["amount"] <= UPI_LIMIT for p in payments)
    assert all(p["event_ts"] in WINDOW for p in payments)
    assert all(p["payer_vpa"] != p["payee_vpa"] for p in payments)


def test_only_merchants_can_send_collect_requests(generated):
    collects = [p for p in generated[0] if p["txn_type"] == "COLLECT"]
    assert collects
    assert {p["payee_type"] for p in collects} == {"MERCHANT"}


def test_honest_customers_do_not_teleport(world):
    """Apart from rare bad location fixes, honest payments never need flight speed."""
    by_payer = {}
    for day in (DAY, DAY + timedelta(days=1)):
        for p in honest_day(world, day):
            by_payer.setdefault(p["payer_vpa"], []).append(p)
    jumps = total = 0
    for payments in by_payer.values():
        payments.sort(key=lambda p: p["event_ts"])
        for a, b in zip(payments, payments[1:], strict=False):
            hours = (b["event_ts"] - a["event_ts"]).total_seconds() / 3600
            km = fraud.distance_km((a["lat"], a["lon"]), (b["lat"], b["lon"]))
            jumps += km > 100 and km / max(hours, 0.01) > 900
            total += 1
    assert jumps / total < 0.005


# Fraud patterns


def episode(world, pattern):
    return pattern(world, rng_for(1, pattern.__name__), DAY, honest_day(world, DAY))


def minutes(payments):
    times = [p["event_ts"] for p in payments]
    return (max(times) - min(times)).total_seconds() / 60


def test_mule_account_collects_then_sends_the_money_on(world):
    payments = episode(world, fraud.mule_account)
    mule = Counter(p["payee_vpa"] for p in payments).most_common(1)[0][0]
    received = [p for p in payments if p["payee_vpa"] == mule]
    sent = [p for p in payments if p["payer_vpa"] == mule]
    assert len({p["payer_vpa"] for p in received}) >= 12
    assert len(received) + len(sent) == len(payments)
    assert min(p["event_ts"] for p in sent) > max(p["event_ts"] for p in received)


def test_rapid_burst_is_many_payments_from_one_account_in_minutes(world):
    payments = episode(world, fraud.rapid_burst)
    assert len(payments) >= 8
    assert len({p["payer_vpa"] for p in payments}) == 1
    assert minutes(payments) < 15


def test_device_swap_uses_a_device_the_customer_never_had(world):
    payments = episode(world, fraud.device_swap)
    victim = world.by_vpa[payments[0]["payer_vpa"]]
    assert all(p["device_id"] not in victim.devices for p in payments)
    assert all(p["amount"] >= 8_000 for p in payments)


def test_collect_scam_pays_a_scam_merchant(world):
    [payment] = episode(world, fraud.collect_scam)
    assert payment["txn_type"] == "COLLECT"
    assert payment["payee_vpa"] in {m.vpa for m in world.scams}


def test_impossible_travel_is_faster_than_a_flight(world):
    honest = honest_day(world, DAY)
    payments = fraud.impossible_travel(world, rng_for(1, "travel"), DAY, honest)
    first = payments[0]
    speeds = [
        fraud.distance_km((p["lat"], p["lon"]), (first["lat"], first["lon"]))
        / ((first["event_ts"] - p["event_ts"]).total_seconds() / 3600)
        for p in honest
        if p["payer_vpa"] == first["payer_vpa"]
        and timedelta(0) < first["event_ts"] - p["event_ts"] < timedelta(minutes=26)
    ]
    assert max(speeds) > 900


def test_fraud_is_rare_and_every_pattern_appears(world, generated):
    payments, labels = generated
    assert 0.002 < len(labels) / len(payments) < 0.03
    patterns = {x["pattern"] for d in range(5) for x in _labels(world, DAY + timedelta(days=d))}
    assert patterns == {p.__name__ for p in fraud.PATTERNS}


def _labels(world, day):
    return fraud.fraud_day(world, day, honest_day(world, day))[1]


# Files


def test_nothing_in_the_feeds_gives_the_answer_away(landing):
    fields = {f: set().union(*(r.keys() for r in read(landing, f))) for f in FEEDS}
    assert fields["labels"] == {"txn_id", "pattern", "episode_id"}
    for feed in ("payments", "customers", "merchants"):
        assert not fields[feed] & {"pattern", "episode_id", "scam", "fraud", "is_fraud"}


def test_manifest_matches_the_files(landing):
    [manifest] = read(landing, "manifests")
    rows = read(landing, "payments")
    assert manifest["payment_rows_written"] == len(rows)
    assert manifest["duplicates"] == len(rows) - manifest["payments"]
    assert manifest["duplicates"] == len(rows) - len({r["txn_id"] for r in rows})
    broken = [
        r
        for r in rows
        if "payer_vpa" not in r
        or not isinstance(r["amount"], int | float)
        or r["amount"] < 0
        or not r["event_ts"].startswith("2026-")
    ]
    assert 0 < len(broken) == sum(manifest["malformed"].values())
    assert sum(manifest["fraud_payments"].values()) == len(read(landing, "labels"))
    assert not {r["txn_id"] for r in broken} & {x["txn_id"] for x in read(landing, "labels")}


def test_new_field_appears_only_from_the_given_moment(landing):
    cutoff = "2026-12-02T"
    rows = [r for r in read(landing, "payments") if r["event_ts"].startswith("2026-")]
    assert all(("app_version" in r) == (r["event_ts"] >= cutoff) for r in rows)


def test_profile_versions_increase_and_match_the_payers(landing):
    versions = {}
    for row in read(landing, "customers"):
        assert row["version"] > versions.get(row["customer_id"], 0)
        versions[row["customer_id"]] = row["version"]
    vpas = {r["vpa"] for r in read(landing, "customers")}
    assert {r["payer_vpa"] for r in read(landing, "payments") if "payer_vpa" in r} <= vpas


def test_live_mode_never_writes_a_file_early(world, tmp_path):
    """Drive a fake clock and check each file appears only after its events have arrived."""
    clock = [START + timedelta(hours=6)]
    window = Window(clock[0], clock[0] + timedelta(minutes=30))

    def sleep(seconds):
        written = list((tmp_path / "payments").glob("*")) if clock[0] > window.start else []
        for path in written:
            for line in path.read_text().splitlines():
                ts = json.loads(line)["event_ts"]
                assert not ts.startswith("2026-") or datetime.fromisoformat(ts) <= clock[0]
        clock[0] += timedelta(seconds=seconds)

    run(world, window, tmp_path, file_seconds=60, live=True, now=lambda: clock[0], sleep=sleep)
    assert len(list((tmp_path / "payments").iterdir())) > 10
    assert clock[0] <= window.end


def test_window_outside_the_simulated_years_is_rejected():
    with pytest.raises(ValueError):
        Window(datetime(2020, 1, 1, tzinfo=UTC), START)


def test_command_line_writes_to_the_output_folder(tmp_path, capsys):
    arguments = "--start 2026-12-01 --days 0.25 --customers 100 --merchants 40"
    main(["--output", str(tmp_path), *arguments.split()])
    assert json.loads(capsys.readouterr().out)["payments"] == len(
        {r["txn_id"] for r in read(tmp_path, "payments")}
    )
