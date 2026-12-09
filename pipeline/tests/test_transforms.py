"""Egységteszt: API-átalakítók, naptár, GX-határok, Elasticsearch-dokumentum."""
from datetime import date

import pandas as pd
import pytest

from mercado_lens import analytics
from mercado_lens.assets import apis
from mercado_lens.assets.search import to_document
from mercado_lens.checks import gx


@pytest.mark.parametrize("year, expected", [(2016, date(2016, 11, 25)), (2017, date(2017, 11, 24)), (2018, date(2018, 11, 23)), (2019, date(2019, 11, 29))])
def test_black_friday(year, expected):
    assert analytics.black_friday(year) == expected
    assert analytics.black_friday(year).weekday() == 4  # péntek


def test_parse_bcb_converts_brazilian_dates():
    rows = apis.parse_bcb([{"data": "01/09/2016", "valor": "3.2403"}, {"data": "31/12/2018", "valor": "3.8748"}])
    assert rows == [{"date": "2016-09-01", "value": 3.2403}, {"date": "2018-12-31", "value": 3.8748}]


def test_parse_sidra_skips_header_and_handles_missing_values():
    payload = [
        {"NC": "Nível", "V": "Valor", "D1C": "UF (Código)", "D1N": "UF", "D3C": "Ano (Código)", "MN": "Unidade"},
        {"NC": "3", "V": "1787279", "D1C": "11", "D1N": "Rondônia", "D3C": "2016", "MN": "Pessoas"},
        {"NC": "3", "V": "...", "D1C": "12", "D1N": "Acre", "D3C": "2016", "MN": "Pessoas"},
    ]
    rows = apis.parse_sidra(payload)
    assert rows[0] == {"code": "11", "name": "Rondônia", "year": 2016, "value": 1787279.0, "unit": "Pessoas"}
    assert rows[1]["value"] is None


def test_parse_holidays_keeps_national_flag():
    rows = apis.parse_holidays([{"date": "2017-12-25", "name": "Christmas Day", "localName": "Natal", "global": True},
                                {"date": "2017-07-09", "name": "Constitutionalist Revolution", "localName": "x", "global": False}])
    assert [r["is_national"] for r in rows] == [True, False]


def test_known_as_of_does_not_look_into_the_future():
    fx = [{"date": "2017-03-09", "rate": 3.1}, {"date": "2017-03-10", "rate": 3.2}, {"date": "2017-03-13", "rate": 3.3}]
    ipca = [{"date": "2017-02-01", "ipca_pct": 0.33}, {"date": "2017-03-01", "ipca_pct": 0.25}]
    known_fx, known_ipca = apis.known_as_of(fx, ipca, date(2017, 3, 10))
    assert [r["date"] for r in known_fx] == ["2017-03-09", "2017-03-10"]
    # a márciusi infláció március 10-én még nem ismert (a hónap nem zárult le)
    assert [r["date"] for r in known_ipca] == ["2017-02-01"]


def test_volume_bounds_from_history():
    assert gx.volume_bounds([100, 110, 90]) is None  # kevés előzmény: nincs elvárás
    low, high = gx.volume_bounds([100, 110, 90, 100, 105, 95])
    assert low < 90 and high > 110
    assert high < 1000  # egy Black Friday-szerű kiugrás (10x) kívül esik


def test_order_volume_suite_warns_on_spike():
    normal = gx.order_volume_suite(105, [100, 110, 90, 100, 105, 95])
    spike = gx.order_volume_suite(1100, [100, 110, 90, 100, 105, 95])
    assert normal.success and not spike.success
    assert spike.severity == gx.WARN  # figyelmeztet, de nem blokkol


def test_reviews_suite_blocks_out_of_range_score():
    columns = ("review_id", "order_id", "review_score", "review_comment_title", "review_comment_message",
               "review_creation_date", "review_answer_timestamp")
    good = [dict.fromkeys(columns) | {"review_id": "r1", "order_id": "o1", "review_score": "5"}]
    bad = [dict.fromkeys(columns) | {"review_id": "r2", "order_id": "o2", "review_score": "9"}]
    assert gx.reviews_suite(good, columns).success
    result = gx.reviews_suite(good + bad, columns)
    assert not result.success and result.severity == gx.ERROR
    assert any(r["expectation"] == "expect_column_values_to_be_in_set" for r in result.failed)


def test_empty_batch_passes_validation():
    columns = ("order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value")
    assert gx.payments_suite([], columns).success


def test_to_document_drops_nulls_and_serializes_dates():
    doc = to_document({"review_id": "r1", "review_score": 1, "review_date": date(2018, 1, 5), "comment_message": None,
                       "delay_days": 3.0, "distance_km": float("nan"), "is_late": True})
    assert doc == {"review_id": "r1", "review_score": 1, "review_date": "2018-01-05", "delay_days": 3, "is_late": True}


def test_wilson_interval_contains_proportion():
    low, high = analytics.wilson_interval(10, 100)
    assert low < 0.10 < high
    assert analytics.wilson_interval(0, 0) == (0.0, 0.0)
    assert analytics.wilson_interval(0, 20)[0] == 0.0


def test_weekly_calendar_flags_black_friday_week():
    days = pd.DataFrame({"date_day": pd.date_range("2017-11-13", "2017-12-03")})
    days["is_holiday"] = days["date_day"].isin(pd.to_datetime(["2017-11-15"]))
    days["is_black_friday"] = days["date_day"] == pd.Timestamp("2017-11-24")
    weekly = analytics.weekly_calendar(days)
    assert weekly.loc[pd.Timestamp("2017-11-20"), "is_black_friday_week"] == 1.0
    assert weekly.loc[pd.Timestamp("2017-11-13"), "n_holidays"] == 1.0
    assert weekly.loc[pd.Timestamp("2017-11-27"), "is_black_friday_week"] == 0.0
