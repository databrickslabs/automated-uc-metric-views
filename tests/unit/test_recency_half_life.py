"""Recency decay: weight = exp(-k * age_hours) with k = ln(2) / half_life_hours."""

import logging
import math

import pytest

from src.discovery_runtime import (
    analysis_window_hours,
    resolve_recency_decay_per_hour,
)


def _weight(k: float, age_hours: float) -> float:
    return math.exp(-k * age_hours)


def test_weight_at_half_life_is_one_half():
    k = resolve_recency_decay_per_hour("24", window_hours=168)
    assert _weight(k, 24) == pytest.approx(0.5, rel=1e-9)


def test_auto_uses_half_the_analysis_window_for_a_seven_day_window():
    window = analysis_window_hours("2026-10-16", "2026-10-23")
    assert window == 168
    k = resolve_recency_decay_per_hour("auto", window_hours=window)
    assert k == pytest.approx(math.log(2) / 84, rel=1e-12)
    assert _weight(k, 84) == pytest.approx(0.5, rel=1e-9)
    # The oldest query in a 7-day window (168 h old) weighs 0.25.
    assert _weight(k, 168) == pytest.approx(0.25, rel=1e-9)


def test_blank_value_behaves_like_auto():
    window = 168
    assert resolve_recency_decay_per_hour("", window_hours=window) == pytest.approx(
        resolve_recency_decay_per_hour("auto", window_hours=window), rel=1e-12
    )
    assert resolve_recency_decay_per_hour(None, window_hours=window) == pytest.approx(
        resolve_recency_decay_per_hour("auto", window_hours=window), rel=1e-12
    )


@pytest.mark.parametrize("raw", ["0", "off", "OFF", "none", "false", "disabled"])
def test_off_disables_decay_so_every_query_weighs_one(raw):
    k = resolve_recency_decay_per_hour(raw, window_hours=168)
    assert k == 0.0
    assert _weight(k, 0) == 1.0
    assert _weight(k, 10_000) == 1.0


def test_numeric_override_is_used_as_the_half_life_in_hours():
    k = resolve_recency_decay_per_hour("6.5", window_hours=168)
    assert k == pytest.approx(math.log(2) / 6.5, rel=1e-12)


@pytest.mark.parametrize("raw", ["soon", "-12", "nan-ish"])
def test_invalid_value_falls_back_to_auto_with_a_logged_warning(raw, caplog):
    with caplog.at_level(logging.WARNING, logger="discovery.recency"):
        k = resolve_recency_decay_per_hour(raw, window_hours=168)
    assert k == pytest.approx(math.log(2) / 84, rel=1e-12)
    assert any("falling back to auto" in rec.getMessage() for rec in caplog.records)


def test_window_without_length_disables_decay_instead_of_dividing_by_zero():
    assert resolve_recency_decay_per_hour("auto", window_hours=0) == 0.0


def test_window_hours_is_end_minus_start_in_whole_days():
    assert analysis_window_hours("2026-10-22", "2026-10-23") == 24
    assert analysis_window_hours("2026-10-23", "2026-10-23") == 0
