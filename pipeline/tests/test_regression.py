"""Regressziós és teljesítményteszt.

Regresszió: rögzített hónapok KPI-jai egyeznek a "golden" CSV-vel, amelyet a pipeline-tól
függetlenül, a Kaggle CSV-kből számoltunk (tests/make_golden.py).
Teljesítmény: egy napi partíció 60 mp-nél gyorsabban fut (különben a percenkénti
visszajátszás feltorlódna).
"""
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from mercado_lens import resources

pytestmark = pytest.mark.integration

GOLDEN = pd.read_csv(Path(__file__).parent / "golden" / "kpi_monthly.csv")
# A késve érkező adatok (kiszállítás, értékelés) miatt egy hónap KPI-jai csak hónapokkal később véglegesek.
SETTLED_AFTER = date(2018, 7, 31)


@pytest.fixture(scope="module")
def monthly(replay_day):
    if replay_day < SETTLED_AFTER:
        pytest.skip(f"A visszajátszás még csak {replay_day}-nál tart; a golden hónapok {SETTLED_AFTER} után véglegesek")
    return resources.read_sql(
        """select to_char(purchase_date, 'YYYY-MM') as month,
                  count(*) as orders,
                  sum(total_value_brl) filter (where not is_canceled) as revenue_brl,
                  count(*) filter (where is_delivered) as delivered_orders,
                  count(*) filter (where is_late) as late_orders,
                  avg(review_score) as avg_review_score
           from mart.fact_order group by 1"""
    ).set_index("month")


@pytest.mark.parametrize("golden", GOLDEN.to_dict("records"), ids=lambda g: g["month"])
def test_monthly_kpis_match_golden(monthly, golden):
    actual = monthly.loc[golden["month"]]
    assert int(actual["orders"]) == golden["orders"]
    assert float(actual["revenue_brl"]) == pytest.approx(golden["revenue_brl"], abs=0.01)
    assert int(actual["delivered_orders"]) == golden["delivered_orders"]
    assert int(actual["late_orders"]) == golden["late_orders"]
    assert float(actual["avg_review_score"]) == pytest.approx(golden["avg_review_score"], abs=0.005)


def test_kpi_daily_agrees_with_fact(monthly):
    """A napi KPI-tábla összesítve ugyanazt adja, mint a ténytábla."""
    kpi = resources.read_sql(
        "select to_char(date_day, 'YYYY-MM') as month, sum(orders) as orders, sum(revenue_brl) as revenue_brl from mart.mart_kpi_daily group by 1"
    ).set_index("month")
    for month in GOLDEN["month"]:
        assert int(kpi.loc[month, "orders"]) == int(monthly.loc[month, "orders"])
        assert float(kpi.loc[month, "revenue_brl"]) == pytest.approx(float(monthly.loc[month, "revenue_brl"]), abs=0.01)


def test_daily_partition_runs_under_a_minute(replay_day):
    durations = resources.read_sql("select duration_seconds from dq.replay_log where days = 1 and duration_seconds is not null")
    if len(durations) < 3:
        pytest.skip("Még nincs elég egynapos futás a méréshez")
    median = float(durations["duration_seconds"].median())
    p90 = float(durations["duration_seconds"].quantile(0.9))
    print(f"\nnapi partíció futásideje: medián {median:.1f} s, p90 {p90:.1f} s, n = {len(durations)}")
    assert median < 60, f"a napi partíció mediánja {median:.1f} s"
    assert p90 < 90
