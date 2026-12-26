import json

import pytest

import data
import experiments
import harness
import report
from harness import DifferentResults, Variant, compare
from upi_sentinel import governance

ROWS = 20_000


@pytest.fixture(scope="module")
def tables(spark):
    for module in (experiments, harness):  # The Python workers need the functions too
        spark.sparkContext.addPyFile(module.__file__)
    for name in ("payments", "profiles", "merchants"):
        frame = getattr(data, name)(spark, ROWS)
        frame.cache().createOrReplaceTempView(name)
    yield spark
    for name in ("payments", "profiles", "merchants"):
        spark.catalog.dropTempView(name)


@pytest.fixture
def without_ui(monkeypatch):
    """The tests run Spark without its UI, so there is nothing to ask about stages."""
    monkeypatch.setattr(harness, "stages_of", lambda spark, group: [])


def answer(spark, query):
    return tuple(spark.sql(harness.RESULT.format(query=query)).first())


def test_the_data_is_the_same_each_time(tables):
    data.payments(tables, ROWS).createOrReplaceTempView("again")
    assert answer(tables, "SELECT * FROM payments") == answer(tables, "SELECT * FROM again")


def test_every_payee_has_one_profile_at_any_time(tables):
    query = experiments._join(0)
    assert tables.sql(query).count() == ROWS
    assert tables.sql(query).select("txn_id").distinct().count() == ROWS


def test_a_merchant_gets_the_wanted_share(tables):
    # A little more than asked for, because it was already one of the busiest shops
    query = f"SELECT avg(int(payee = '{experiments.HOT}')) FROM ({experiments._hot_payments(50)})"
    assert 0.49 < tables.sql(query).first()[0] < 0.6


@pytest.mark.parametrize("name", ["skew", "joins", "partitions", "partitions_small", "functions"])
def test_all_variants_return_the_same(tables, without_ui, name):
    variants = experiments.EXPERIMENTS[name](tables)
    found = compare(tables, name, variants, runs=1, say=lambda *_, **__: None)
    assert [result["variant"] for result in found] == [variant.name for variant in variants]
    assert all(result["rows"] == found[0]["rows"] > 0 for result in found)


def test_a_different_result_stops_the_experiment(tables, without_ui):
    variants = [Variant("right", "SELECT 1 AS a"), Variant("wrong", "SELECT 2 AS a")]
    with pytest.raises(DifferentResults, match="wrong"):
        compare(tables, "broken", variants, runs=1)


def test_settings_last_for_one_variant_only(tables, without_ui):
    setting = "spark.sql.shuffle.partitions"
    before = tables.conf.get(setting)
    compare(tables, "settings", [Variant("seven", "SELECT 1 AS a", {setting: 7})], runs=1)
    assert tables.conf.get(setting) == before


def test_every_function_masks_like_the_project(tables):
    experiments.functions(tables)
    values = ["ravi.kumar@okbank", "ab@upi", "a@b@upi", "abc@", "@upi", "no address", "", None]
    tables.createDataFrame([(v,) for v in values], "vpa STRING").createOrReplaceTempView("odd")
    calls = {
        "project": governance.address("vpa"),
        "built-in": experiments.BUILT_IN.format("vpa"),
        **{f: f"{f}(vpa)" for f in ("mask_rows", "mask_arrow_rows", "mask_pandas", "mask_arrow")},
    }
    shown = {
        name: [row[0] for row in tables.sql(f"SELECT {call} FROM odd").collect()]
        for name, call in calls.items()
    }
    assert all(hidden == shown["project"] for hidden in shown.values()), shown


def test_the_report_shows_the_measured_numbers():
    page = report.PAGE.read_text()
    assert report.fill(page, report.RESULTS) == page, "run python3 benchmarks/report.py"


def test_every_experiment_was_measured_at_least_three_times():
    for name in experiments.EXPERIMENTS:
        found = json.loads((report.RESULTS / f"{name}.json").read_text())
        assert found["payments"] == 100_000_000
        assert all(len(result["times"]) >= 3 for result in found["variants"]), name
        for group in {result["group"] for result in found["variants"]}:
            same = [r for r in found["variants"] if r["group"] == group]
            assert len({(r["rows"], r["fingerprint"]) for r in same}) == 1, (name, group)
