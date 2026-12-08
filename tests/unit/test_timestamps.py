from datetime import UTC, datetime

import pytest
from pyspark.sql import functions as F

from shared.transformations.timestamps import standardise_timestamp


def _utc_ms(year, month, day, hour, minute, second=0, ms=0):
    return int(datetime(year, month, day, hour, minute, second, tzinfo=UTC).timestamp() * 1000) + ms


def _standardise(spark, text):
    """Epoch milliseconds of the resulting instant: independent of any session/process time zone."""
    df = spark.createDataFrame([(text,)], "raw string")
    return df.select(F.unix_millis(standardise_timestamp("raw"))).first()[0]


@pytest.mark.parametrize(
    "text, expected_ms",
    [
        ("2026-12-01T20:45:00+02:00", _utc_ms(2026, 12, 1, 18, 45)),  # the documented example
        ("2026-12-01T18:45:00Z", _utc_ms(2026, 12, 1, 18, 45)),
        ("2026-12-01T18:45:00+00:00", _utc_ms(2026, 12, 1, 18, 45)),
        ("2026-11-27T22:10:00-10:00", _utc_ms(2026, 11, 28, 8, 10)),  # negative offset, next day
        ("2026-12-01T18:45:00.250Z", _utc_ms(2026, 12, 1, 18, 45, ms=250)),  # fractional seconds
    ],
)
def test_iso_8601_with_offset_is_converted_to_utc(spark, text, expected_ms):
    assert _standardise(spark, text) == expected_ms


@pytest.mark.parametrize(
    "text",
    [
        "2026-12-01 20:45:00+02:00",  # space instead of T
        "2026-12-01T20:45:00",  # no offset: ambiguous, rejected rather than assumed UTC
        "2026-12-01",  # date only
        "01/12/2026 20:45",  # non-ISO
        "2026-12-01T20:45:00+0200",  # offset without colon
        "2026-12-01T20:45Z",  # seconds missing
        " 2026-12-01T20:45:00Z",  # padding is not tolerated
        "2026-13-45T00:00:00Z",  # matches the shape, impossible date
        "not-a-timestamp",
        "",
        None,
    ],
)
def test_anything_else_becomes_null_not_error(spark, text):
    assert _standardise(spark, text) is None


def test_equivalent_instants_compare_equal(spark):
    df = spark.createDataFrame(
        [("2026-12-01T18:45:00Z", "2026-12-01T20:45:00+02:00")], "a string, b string"
    )
    row = df.select(
        (standardise_timestamp("a") == standardise_timestamp("b")).alias("same")
    ).first()
    assert row.same is True


def test_result_does_not_depend_on_session_timezone(spark):
    original = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "Pacific/Auckland")
        assert _standardise(spark, "2026-12-01T20:45:00+02:00") == _utc_ms(2026, 12, 1, 18, 45)
    finally:
        spark.conf.set("spark.sql.session.timeZone", original)
