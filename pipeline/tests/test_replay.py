"""Egységteszt: as-of maszkolás és a visszajátszó szenzor döntési logikája."""
from datetime import date

from mercado_lens import replay
from mercado_lens.sensors import next_action

ORDER = {
    "order_id": "o1",
    "customer_id": "c1",
    "order_status": "delivered",
    "order_purchase_timestamp": "2017-10-02 10:56:33",
    "order_approved_at": "2017-10-02 11:07:15",
    "order_delivered_carrier_date": "2017-10-04 19:55:00",
    "order_delivered_customer_date": "2017-10-10 21:25:13",
    "order_estimated_delivery_date": "2017-10-18 00:00:00",
}


def test_day_cutoff_is_start_of_next_day():
    assert replay.day_cutoff(date(2017, 12, 31)) == "2018-01-01"


def test_purchase_day_shows_only_approval():
    masked = replay.mask_order_as_of(ORDER, date(2017, 10, 2))
    assert masked["order_approved_at"] == "2017-10-02 11:07:15"
    assert masked["order_delivered_carrier_date"] is None
    assert masked["order_delivered_customer_date"] is None
    assert masked["order_status"] == "approved"


def test_shipped_before_delivery():
    masked = replay.mask_order_as_of(ORDER, date(2017, 10, 7))
    assert masked["order_delivered_carrier_date"] is not None
    assert masked["order_delivered_customer_date"] is None
    assert masked["order_status"] == "shipped"


def test_delivery_day_is_visible_until_end_of_day():
    # a kiszállítás 21:25-kor történt: aznap végén már látszik
    masked = replay.mask_order_as_of(ORDER, date(2017, 10, 10))
    assert masked == ORDER


def test_estimated_date_is_never_masked():
    masked = replay.mask_order_as_of(ORDER, date(2017, 10, 2))
    assert masked["order_estimated_delivery_date"] == ORDER["order_estimated_delivery_date"]


def test_not_yet_approved_order_is_created():
    order = dict(ORDER, order_approved_at="2017-10-03 08:00:00")
    assert replay.mask_order_as_of(order, date(2017, 10, 2))["order_status"] == "created"


def test_final_status_kept_when_nothing_is_hidden():
    canceled = dict(ORDER, order_status="canceled", order_delivered_carrier_date=None, order_delivered_customer_date=None)
    assert replay.mask_order_as_of(canceled, date(2017, 10, 2))["order_status"] == "canceled"


def test_masking_does_not_mutate_input():
    original = dict(ORDER)
    replay.mask_order_as_of(ORDER, date(2017, 10, 2))
    assert ORDER == original


def test_every_daily_table_has_key_and_columns():
    assert set(replay.PRIMARY_KEYS) == set(replay.COLUMNS)
    for table, keys in replay.PRIMARY_KEYS.items():
        assert set(keys) <= set(replay.COLUMNS[table])


# ---------------------------------------------------------------- szenzor

START, END, FIRST = date(2017, 1, 1), date(2018, 8, 31), date(2016, 9, 1)


def test_sensor_starts_with_init():
    assert next_action(False, None, None, START, END, FIRST)[0] == "init"


def test_sensor_bootstraps_everything_before_replay_start():
    assert next_action(True, None, None, START, END, FIRST) == ("bootstrap", FIRST, date(2016, 12, 31))


def test_sensor_runs_analysis_right_after_bootstrap():
    assert next_action(True, date(2016, 12, 31), None, START, END, FIRST)[0] == "analysis"


def test_sensor_steps_exactly_one_day():
    last = date(2017, 3, 14)
    assert next_action(True, last, date(2017, 2, 28), START, END, FIRST) == ("day", date(2017, 3, 15), date(2017, 3, 15))


def test_sensor_runs_analysis_at_month_end_once():
    last = date(2017, 3, 31)
    assert next_action(True, last, date(2017, 2, 28), START, END, FIRST)[0] == "analysis"
    assert next_action(True, last, last, START, END, FIRST) == ("day", date(2017, 4, 1), date(2017, 4, 1))


def test_sensor_stops_at_replay_end():
    assert next_action(True, END, date(2018, 7, 31), START, END, FIRST)[0] == "analysis"
    assert next_action(True, END, END, START, END, FIRST)[0] == "done"
