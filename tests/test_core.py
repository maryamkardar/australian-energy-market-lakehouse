"""Unit tests for the pure-Python core logic (no Java/Spark/network)."""

from datetime import timedelta

import pytest

from nem_lakehouse import config, core, quality

SAMPLE_CSV = """REGION,SETTLEMENTDATE,TOTALDEMAND,RRP,PERIODTYPE
NSW1,2024/01/15 00:30:00,7000.00,80.00,TRADE
NSW1,2024/01/15 01:00:00,6900.00,-10.00,TRADE
NSW1,2024/01/15 18:30:00,9800.00,1500.00,TRADE
NSW1,2024/01/15 00:30:00,7000.00,92.50,TRADE
VIC1,2024/01/15 00:30:00,5200.00,75.00,TRADE
"""


def test_filename_and_url_building():
    assert config.month_filename(2024, 1, "nsw1") == (
        "PRICE_AND_DEMAND_202401_NSW1.csv"
    )
    url = config.month_url(config.DEFAULT_BASE_URL, 2024, 12, "VIC1")
    assert url.endswith("/PRICE_AND_DEMAND_202412_VIC1.csv")
    with pytest.raises(ValueError):
        config.month_filename(2024, 1, "WA1")  # WA is not in the NEM
    with pytest.raises(ValueError):
        config.month_filename(2024, 13, "NSW1")


def test_settlement_date_is_nem_time_fixed_utc_plus_10():
    ts = core.parse_settlement_date("2024/01/15 00:05:00")
    assert ts.utcoffset() == timedelta(hours=10)
    # January is daylight-saving in Sydney, but NEM time never shifts.
    assert ts.utcoffset() != timedelta(hours=11)


def test_parse_and_deduplicate_keeps_latest_revision():
    records = core.parse_csv_text(SAMPLE_CSV)
    assert len(records) == 5
    deduped = core.deduplicate(records)
    assert len(deduped) == 4  # duplicate NSW1 00:30 collapsed
    first = next(r for r in deduped if r.region == "NSW1")
    assert first.rrp_aud_per_mwh == 92.50  # revised value wins


def test_negative_prices_and_spikes_are_flagged_not_dropped():
    deduped = core.deduplicate(core.parse_csv_text(SAMPLE_CSV))
    rows = list(core.silver_rows(deduped, spike_threshold=300.0))
    assert any(r["is_negative_price"] for r in rows)
    assert any(r["is_price_spike"] for r in rows)
    assert len(rows) == 4  # nothing was removed


def test_daily_summary_demand_weighted_price():
    deduped = core.deduplicate(core.parse_csv_text(SAMPLE_CSV))
    summaries = core.daily_summaries(deduped, spike_threshold=300.0)
    nsw = next(s for s in summaries if s.region == "NSW1")
    assert nsw.interval_count == 3
    assert nsw.spike_intervals == 1
    assert nsw.negative_price_intervals == 1
    # Demand weighting pulls the average toward the high-demand spike.
    assert nsw.demand_weighted_rrp > nsw.avg_rrp
    assert nsw.peak_demand_mw == 9800.00


def test_quality_report_hard_failures():
    deduped = core.deduplicate(core.parse_csv_text(SAMPLE_CSV))
    report = quality.run_checks(deduped, 300.0, expected_intervals_per_day=3)
    assert report.passed
    assert report.duplicate_keys == 0
    assert report.negative_price_rows == 1  # informational only

    raw = core.parse_csv_text(SAMPLE_CSV)  # still contains the duplicate
    bad = quality.run_checks(raw, 300.0, expected_intervals_per_day=3)
    assert not bad.passed
    assert bad.duplicate_keys == 1
