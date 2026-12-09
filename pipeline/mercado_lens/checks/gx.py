"""Első minőségi kapu: Great Expectations a beérkező adagon.

Minden elvárás eredménye a dq.validation_results táblába is kiíródik (erre épül az
adatminőség-dashboard). Az ERROR súlyosságú hiba blokkol: az adag nem kerül a raw rétegbe,
a ráépülő lépések nem futnak.
"""
from __future__ import annotations

import warnings
from dataclasses import dataclass, field
from datetime import date
from functools import lru_cache

import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd
from great_expectations.data_context.types.base import ProgressBarsConfig
from sqlalchemy import text

from .. import resources

ERROR = "ERROR"
WARN = "WARN"

ORDER_STATUSES = [
    "created", "approved", "invoiced", "processing", "shipped", "delivered", "canceled", "unavailable",
]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]
BRAZIL_BBOX = {"lat": (-34.0, 5.5), "lng": (-74.5, -32.0)}


@dataclass
class SuiteResult:
    asset: str
    suite: str
    severity: str
    success: bool
    rows: list[dict] = field(default_factory=list)

    @property
    def failed(self) -> list[dict]:
        return [r for r in self.rows if not r["success"]]

    def summary(self) -> str:
        if self.success:
            return f"{len(self.rows)} elvárás teljesült"
        return "; ".join(f"{r['expectation']}({r['column_name'] or ''}): {r['details']}" for r in self.failed)


@lru_cache(maxsize=1)
def _context():
    warnings.filterwarnings("ignore", module="great_expectations")
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False, metric_calculations=False)
    return context


def validate(asset: str, suite: str, df: pd.DataFrame, expectations: list, severity: str = ERROR) -> SuiteResult:
    """Egy DataFrame-adag validálása egy elváráslistával."""
    context = _context()
    source_name = "batch"
    try:
        source = context.data_sources.get(source_name)
    except Exception:
        source = context.data_sources.add_pandas(source_name)
    asset_name = f"{asset}__{suite}"
    try:
        gx_asset = source.get_asset(asset_name)
        batch_definition = gx_asset.get_batch_definition("whole")
    except Exception:
        gx_asset = source.add_dataframe_asset(asset_name)
        batch_definition = gx_asset.add_batch_definition_whole_dataframe("whole")
    batch = batch_definition.get_batch(batch_parameters={"dataframe": df})

    gx_suite = gx.ExpectationSuite(name=f"{asset_name}__suite")
    for expectation in expectations:
        gx_suite.add_expectation(expectation)
    outcome = batch.validate(gx_suite, result_format="BASIC")

    rows = []
    for res in outcome.results:
        cfg = res.expectation_config
        kwargs = dict(cfg.kwargs)
        result = res.result or {}
        column = kwargs.get("column") or (
            f"{kwargs.get('column_A')}>={kwargs.get('column_B')}" if kwargs.get("column_A") else None
        )
        if isinstance(kwargs.get("column_list"), (list, tuple)):
            column = "+".join(kwargs["column_list"])
        detail_parts = []
        if "observed_value" in result:
            detail_parts.append(f"megfigyelt={result['observed_value']}")
        if result.get("unexpected_count"):
            detail_parts.append(f"hibás sor={result['unexpected_count']}")
        if result.get("partial_unexpected_list"):
            detail_parts.append(f"példa={result['partial_unexpected_list'][:3]}")
        if res.exception_info and any(
            isinstance(v, dict) and v.get("raised_exception") for v in dict(res.exception_info).values()
        ):
            detail_parts.append("kivétel a kiértékeléskor")
        rows.append(
            {
                "asset": asset,
                "suite": suite,
                "expectation": cfg.type,
                "column_name": column,
                "success": bool(res.success),
                "severity": severity,
                "element_count": result.get("element_count", len(df)),
                "unexpected_count": result.get("unexpected_count") or 0,
                "details": ", ".join(detail_parts) or None,
            }
        )
    return SuiteResult(asset=asset, suite=suite, severity=severity, success=bool(outcome.success), rows=rows)


def persist(results: list[SuiteResult], run_id: str | None, replay_day: date | None) -> None:
    rows = [dict(r, run_id=run_id, replay_day=replay_day) for res in results for r in res.rows]
    if not rows:
        return
    with resources.engine().begin() as conn:
        conn.execute(
            text(
                """insert into dq.validation_results
                   (run_id, replay_day, asset, suite, expectation, column_name, success, severity,
                    element_count, unexpected_count, details)
                   values (:run_id, :replay_day, :asset, :suite, :expectation, :column_name, :success, :severity,
                           :element_count, :unexpected_count, :details)"""
            ),
            rows,
        )


# ---------------------------------------------------------------- elváráskészletek


def _numeric(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    out = df.copy()
    for column in columns:
        out[column] = pd.to_numeric(out[column], errors="coerce")
    return out


def _frame(rows: list[dict], columns) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=list(columns)).astype(object)


def orders_suite(rows: list[dict], columns) -> SuiteResult:
    df = _frame(rows, columns)
    for column in ("order_purchase_timestamp", "order_approved_at"):
        df[column] = pd.to_datetime(df[column], errors="coerce")
    return validate(
        "olist_daily_events",
        "orders",
        df,
        [
            gxe.ExpectTableColumnsToMatchSet(column_set=list(columns), exact_match=True),
            gxe.ExpectColumnValuesToNotBeNull(column="order_id"),
            gxe.ExpectColumnValuesToBeUnique(column="order_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="customer_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="order_purchase_timestamp"),
            gxe.ExpectColumnValuesToBeInSet(column="order_status", value_set=ORDER_STATUSES),
            # sorrend: a jóváhagyás nem előzheti meg a vásárlást
            gxe.ExpectColumnPairValuesAToBeGreaterThanB(
                column_A="order_approved_at",
                column_B="order_purchase_timestamp",
                or_equal=True,
                ignore_row_if="either_value_is_missing",
                mostly=0.99,
            ),
        ],
    )


def order_items_suite(rows: list[dict], columns) -> SuiteResult:
    df = _numeric(_frame(rows, columns), ["price", "freight_value"])
    return validate(
        "olist_daily_events",
        "order_items",
        df,
        [
            gxe.ExpectTableColumnsToMatchSet(column_set=list(columns), exact_match=True),
            gxe.ExpectColumnValuesToNotBeNull(column="order_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="product_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="seller_id"),
            gxe.ExpectCompoundColumnsToBeUnique(column_list=["order_id", "order_item_id"]),
            gxe.ExpectColumnValuesToBeBetween(column="price", min_value=0, strict_min=True),
            gxe.ExpectColumnValuesToBeBetween(column="freight_value", min_value=0),
        ],
    )


def payments_suite(rows: list[dict], columns) -> SuiteResult:
    df = _numeric(_frame(rows, columns), ["payment_value", "payment_installments"])
    return validate(
        "olist_daily_events",
        "order_payments",
        df,
        [
            gxe.ExpectTableColumnsToMatchSet(column_set=list(columns), exact_match=True),
            gxe.ExpectColumnValuesToNotBeNull(column="order_id"),
            gxe.ExpectCompoundColumnsToBeUnique(column_list=["order_id", "payment_sequential"]),
            gxe.ExpectColumnValuesToBeInSet(column="payment_type", value_set=PAYMENT_TYPES),
            gxe.ExpectColumnValuesToBeBetween(column="payment_value", min_value=0),
        ],
    )


def reviews_suite(rows: list[dict], columns) -> SuiteResult:
    df = _numeric(_frame(rows, columns), ["review_score"])
    return validate(
        "olist_daily_events",
        "order_reviews",
        df,
        [
            gxe.ExpectTableColumnsToMatchSet(column_set=list(columns), exact_match=True),
            gxe.ExpectColumnValuesToNotBeNull(column="review_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="order_id"),
            gxe.ExpectColumnValuesToBeInSet(column="review_score", value_set=[1, 2, 3, 4, 5]),
        ],
    )


def volume_bounds(history: list[int], sigmas: float = 4.0, min_history: int = 4) -> tuple[int, int] | None:
    """Múltból számolt elvárás: korábbi azonos hétköznapok átlaga ± `sigmas` szórás."""
    if len(history) < min_history:
        return None
    series = pd.Series(history, dtype="float64")
    mean, std = series.mean(), series.std(ddof=0)
    spread = sigmas * max(std, 1.0)
    return max(0, int(mean - spread)), int(mean + spread) + 1


def order_volume_suite(orders_on_day: int, history: list[int]) -> SuiteResult | None:
    bounds = volume_bounds(history)
    if bounds is None:
        return None
    df = pd.DataFrame({"order": range(orders_on_day)})
    return validate(
        "olist_daily_events",
        "order_volume",
        df,
        [gxe.ExpectTableRowCountToBeBetween(min_value=bounds[0], max_value=bounds[1])],
        severity=WARN,
    )


def geolocation_suite(df: pd.DataFrame) -> SuiteResult:
    return validate(
        "olist_reference",
        "geolocation",
        df,
        [
            gxe.ExpectColumnValuesToNotBeNull(column="geolocation_zip_code_prefix"),
            gxe.ExpectColumnValuesToBeBetween(
                column="geolocation_lat", min_value=BRAZIL_BBOX["lat"][0], max_value=BRAZIL_BBOX["lat"][1], mostly=0.999
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="geolocation_lng", min_value=BRAZIL_BBOX["lng"][0], max_value=BRAZIL_BBOX["lng"][1], mostly=0.999
            ),
        ],
    )


def fx_suite(df: pd.DataFrame) -> SuiteResult:
    return validate(
        "api_daily_rates",
        "fx_usd_brl",
        df,
        [
            gxe.ExpectColumnValuesToNotBeNull(column="date"),
            gxe.ExpectColumnValuesToBeUnique(column="date"),
            gxe.ExpectColumnValuesToBeBetween(column="rate", min_value=1.5, max_value=8.0),
        ],
    )


def states_suite(asset: str, suite: str, df: pd.DataFrame, years: list[int]) -> SuiteResult:
    expectations = [
        gxe.ExpectColumnValuesToNotBeNull(column="value"),
        gxe.ExpectColumnValuesToBeBetween(column="value", min_value=0, strict_min=True),
        gxe.ExpectTableRowCountToEqual(value=27 * len(years)),
        gxe.ExpectColumnUniqueValueCountToBeBetween(column="uf_code", min_value=27, max_value=27),
    ]
    return validate(asset, suite, df, expectations)
