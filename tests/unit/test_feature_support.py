from src.feature_support import (
    build_bootstrap_feature_stability,
    build_feature_support_payload,
    build_weighted_feature_support,
    feature_sort_key,
    feature_type,
    select_weighted_items,
)


def test_build_weighted_feature_support_aggregates_by_workload_weight():
    weights, total = build_weighted_feature_support(
        [
            (["G:dim(workspace_name)", "A:func(SUM,usage_quantity)"], 100),
            (["G:dim(workspace_name)", "A:func(SUM,usage_usd)"], 5),
        ]
    )

    assert total == 105
    assert weights["G:dim(workspace_name)"] == 105
    assert weights["A:func(SUM,usage_quantity)"] == 100
    assert weights["A:func(SUM,usage_usd)"] == 5


def test_select_weighted_items_prefers_atomic_measure_fallback():
    selected = select_weighted_items(
        {
            "SUM,p.pricing+u.usage_quantity": 60.0,
            "SUM,usage_quantity": 15.0,
        },
        "A",
        100.0,
    )

    assert "SUM,p.pricing+u.usage_quantity" in selected
    assert "SUM,usage_quantity" in selected


def test_build_feature_support_payload_marks_selected_features():
    payload = build_feature_support_payload(
        {"G:dim(workspace_name)": 25.0},
        100.0,
        ["G:dim(workspace_name)"],
    )

    assert payload["G:dim(workspace_name)"]["selected"] is True
    assert payload["G:dim(workspace_name)"]["support_ratio"] == 0.25


def test_select_weighted_items_legacy_path_ignores_stability_inputs():
    weights = {
        "SUM,usage_quantity": 19.0,
        "SUM,usage_usd": 21.0,
    }

    baseline = select_weighted_items(weights, "A", 100.0)
    with_stability_disabled = select_weighted_items(
        weights,
        "A",
        100.0,
        stability_by_item={"SUM,usage_quantity": 0.95},
        stability_weight=0.0,
        adaptive_types=("G", "A"),
    )

    assert baseline == with_stability_disabled


def test_select_weighted_items_uses_stability_to_break_borderline_ties():
    weights = {
        "SUM,usage_quantity": 19.0,
        "SUM,usage_usd": 21.0,
    }

    selected = select_weighted_items(
        weights,
        "A",
        100.0,
        stability_by_item={
            "SUM,usage_quantity": 0.95,
            "SUM,usage_usd": 0.60,
        },
        stability_weight=0.2,
        adaptive_types=("G", "A"),
    )

    assert "SUM,usage_quantity" in selected
    assert "SUM,usage_usd" in selected


def test_build_bootstrap_feature_stability_is_deterministic():
    feature_vectors = [
        (["G:dim(common)", "G:dim(marginal)"], 1.1),
        (["G:dim(common)"], 1.0),
        (["G:dim(common)"], 1.0),
        (["G:dim(common)"], 1.0),
        (["G:dim(common)"], 1.0),
    ]

    stability_a = build_bootstrap_feature_stability(
        feature_vectors,
        "G",
        bootstrap_n=128,
        seed=7,
        adaptive_types=("G",),
    )
    stability_b = build_bootstrap_feature_stability(
        feature_vectors,
        "G",
        bootstrap_n=128,
        seed=7,
        adaptive_types=("G",),
    )

    assert stability_a == stability_b
    assert 0.0 <= stability_a["G:dim(common)"] <= 1.0
    assert 0.0 <= stability_a["G:dim(marginal)"] <= 1.0


def test_build_feature_support_payload_adds_stability_metadata_when_enabled():
    payload = build_feature_support_payload(
        {
            "G:dim(common)": 100.0,
            "G:dim(marginal)": 19.0,
        },
        100.0,
        ["G:dim(common)", "G:dim(marginal)"],
        stability_by_item={
            "G:dim(common)": 0.9,
            "G:dim(marginal)": 0.95,
        },
        stability_weight=0.2,
        adaptive_types=("G",),
    )

    assert payload["G:dim(marginal)"]["bootstrap_stability"] == 0.95
    assert "selection_score" in payload["G:dim(common)"]
    assert "threshold_used" in payload["G:dim(common)"]


def test_build_feature_support_payload_can_mark_all_dimensions_unselected():
    payload = build_feature_support_payload(
        {
            "G:dim(cd_gender)": 100.0,
            "G:dim(cd_marital_status)": 100.0,
        },
        100.0,
        [],
    )

    assert payload["G:dim(cd_gender)"]["selected"] is False
    assert payload["G:dim(cd_marital_status)"]["selected"] is False
    assert payload["G:dim(cd_gender)"]["weighted_support"] == 100.0


def test_discovery_style_consensus_changes_only_when_adaptive_support_is_enabled():
    weighted_feature_vectors = [
        (
            [
                "G:dim(common)",
                "G:dim(marginal)",
                "A:func(SUM,usage_quantity)",
            ],
            1.1,
        ),
        (["G:dim(common)", "A:func(SUM,usage_quantity)"], 1.0),
        (["G:dim(common)", "A:func(SUM,usage_quantity)"], 1.0),
        (["G:dim(common)", "A:func(SUM,usage_quantity)"], 1.0),
        (["G:dim(common)", "A:func(SUM,usage_quantity)"], 1.0),
    ]

    feature_weights, support_total = build_weighted_feature_support(weighted_feature_vectors)
    baseline = []
    adaptive = []
    stability = {
        "G:dim(common)": 1.0,
        "G:dim(marginal)": 0.05,
    }

    for feature_kind in ("J", "G", "A", "W", "P"):
        weights_for_kind = {
            feature: weight for feature, weight in feature_weights.items() if feature_type(feature) == feature_kind
        }
        baseline.extend(select_weighted_items(weights_for_kind, feature_kind, support_total))
        adaptive.extend(
            select_weighted_items(
                weights_for_kind,
                feature_kind,
                support_total,
                stability_by_item=stability,
                stability_weight=0.4,
                adaptive_types=("G",),
            )
        )

    baseline = sorted(set(baseline), key=feature_sort_key)
    adaptive = sorted(set(adaptive), key=feature_sort_key)

    assert "G:dim(common)" in baseline
    assert "G:dim(marginal)" in baseline
    assert "G:dim(common)" in adaptive
    assert "G:dim(marginal)" not in adaptive
