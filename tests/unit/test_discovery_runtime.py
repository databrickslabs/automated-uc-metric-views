from datetime import datetime, timedelta, timezone

import pytest

from src.discovery_runtime import (
    discovery_config_map,
    resolve_analysis_time_range,
    resolve_feature_support_config,
)


def test_resolve_analysis_time_range_inclusive_calendar_days():
    start, end = resolve_analysis_time_range(
        start_date="2026-05-01",
        end_date="2026-05-03",
    )
    assert start == "2026-05-01 00:00:00"
    assert end == "2026-05-03 23:59:59"


def test_resolve_analysis_time_range_rejects_inverted_range():
    with pytest.raises(ValueError, match="analysis_start_date"):
        resolve_analysis_time_range(start_date="2026-05-10", end_date="2026-05-01")


def test_resolve_analysis_time_range_legacy_window_hours():
    end_dt = datetime.now(timezone.utc)
    start_dt = end_dt - timedelta(hours=24)
    start, end = resolve_analysis_time_range(
        start_date="",
        end_date="",
        legacy_window_hours=24,
    )
    assert start <= start_dt.strftime("%Y-%m-%d %H:%M:%S")
    assert end >= (end_dt - timedelta(seconds=5)).strftime("%Y-%m-%d %H:%M:%S")


def test_resolve_feature_support_config_prefers_lakebase_values():
    cfg = discovery_config_map(
        [
            {"key": "feature_support_bootstrap_n", "value": "50"},
            {"key": "feature_support_stability_weight", "value": "0.2"},
            {"key": "feature_support_adaptive_types", "value": "a, g"},
        ]
    )

    resolved = resolve_feature_support_config(
        cfg,
        bootstrap_n=0,
        stability_weight=0.15,
        adaptive_types=("G", "A"),
    )

    assert resolved.bootstrap_n == 50
    assert resolved.stability_weight == 0.2
    assert resolved.adaptive_types == ("A", "G")


def test_resolve_feature_support_config_keeps_runtime_values_when_cfg_missing():
    resolved = resolve_feature_support_config(
        {},
        bootstrap_n=12,
        stability_weight=0.33,
        adaptive_types=("G", "A", "P"),
    )

    assert resolved.bootstrap_n == 12
    assert resolved.stability_weight == 0.33
    assert resolved.adaptive_types == ("A", "G", "P")
