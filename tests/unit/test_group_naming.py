"""Pure group naming contract: fallback names (discovery job) and the LLM batch prompt and parser (app)."""

import json

from src.group_naming import (
    MAX_DESCRIPTION_CHARS,
    MAX_EXAMPLE_SQL_CHARS,
    MAX_NAME_CHARS,
    NAMING_BATCH_SIZE,
    NAMING_SOURCE_FALLBACK,
    build_naming_prompt,
    chunked,
    describe_measure,
    fallback_group_names,
    needs_naming,
    parse_naming_response,
)
from src.measure_tokens import composed_measure_key

TOKEN = "compose#1a2b3c4d"


def _group(group_id="g1", **overrides):
    base = {
        "group_id": group_id,
        "source_tables": ["main.sales.orders"],
        "dimensions": ["o_orderdate", "region"],
        "measures": ["SUM,o_totalprice", "COUNT,*"],
        "composed_components": {},
        "example_sqls": ["SELECT region, SUM(o_totalprice) FROM main.sales.orders GROUP BY region"],
    }
    base.update(overrides)
    return base


def test_needs_naming_only_for_the_fallback_marker():
    assert needs_naming({"naming_source": NAMING_SOURCE_FALLBACK})
    assert needs_naming({"naming_source": " Fallback "})
    assert not needs_naming({"naming_source": "llm"})
    assert not needs_naming({"naming_source": None})
    assert not needs_naming({})


def test_describe_measure_reads_atomic_and_composed_keys():
    assert describe_measure("SUM,o_totalprice") == "SUM o_totalprice"
    assert describe_measure("COUNT,*") == "COUNT *"
    assert describe_measure("SUM,a+b#1a2b3c4d") == "SUM a + b"
    composed = {TOKEN: ["SUM,o_totalprice", "COUNT,*"]}
    assert describe_measure(composed_measure_key(TOKEN), composed) == "ratio: SUM o_totalprice / COUNT *"
    assert describe_measure(composed_measure_key(TOKEN), {}) == "composed ratio"


def test_fallback_names_use_main_table_measures_and_dimensions():
    name, description = fallback_group_names(_group())
    assert name == "Orders - SUM o_totalprice, COUNT * by o orderdate, region"
    assert description == ("Queries on orders, computing SUM o_totalprice, COUNT *, grouped by o orderdate, region.")


def test_fallback_names_are_deterministic_and_handle_joins_and_composed_measures():
    group = _group(
        source_tables=["main.sales.orders", "main.sales.customer", "main.sales.nation", "main.sales.region"],
        measures=[composed_measure_key(TOKEN)],
        composed_components={TOKEN: ["SUM,o_totalprice", "COUNT,*"]},
        dimensions=["r_name", "n_name", "c_mktsegment"],
    )
    first = fallback_group_names(group)
    assert first == fallback_group_names(group)
    name, description = first
    assert name.startswith("Orders + Customer, Nation +1 more - composed ratio by r name, n name +1")
    assert "computing ratio: SUM o_totalprice / COUNT *" in description
    assert description.startswith("Queries joining orders, customer, nation, region")


def test_fallback_names_are_bounded_and_survive_missing_tables():
    long_table = "main.sales." + "x" * 300
    name, description = fallback_group_names(_group(source_tables=[long_table], dimensions=[]))
    assert len(name) <= MAX_NAME_CHARS
    assert len(description) <= MAX_DESCRIPTION_CHARS
    assert fallback_group_names({"source_tables": [], "measures": [], "dimensions": []})[0] == "Unknown"


def test_prompt_lists_each_group_with_at_most_two_truncated_snippets():
    long_sql = "SELECT " + "a, " * 400
    groups = [
        _group("g1", example_sqls=[long_sql, "SELECT 2", "SELECT 3"]),
        _group("g2", example_sql="SELECT 4", example_sqls=[]),
    ]
    prompt = build_naming_prompt(groups)
    assert prompt.count('group_id="g1"') == 1
    assert prompt.count('group_id="g2"') == 1
    assert "SELECT 3" not in prompt
    assert "(1) " + long_sql[:MAX_EXAMPLE_SQL_CHARS] in prompt
    assert long_sql[: MAX_EXAMPLE_SQL_CHARS + 1] not in prompt
    # Literal-masked before it reaches the model: the example is shown with its placeholder, not the value.
    assert "(1) SELECT :?" in prompt
    assert "SELECT 4" not in prompt
    assert "JSON array only" in prompt


def test_prompt_uses_readable_measure_labels_for_composed_measures():
    group = _group(measures=[composed_measure_key(TOKEN)], composed_components={TOKEN: ["SUM,price", "COUNT,*"]})
    assert "measures: ratio: SUM price / COUNT *" in build_naming_prompt([group])


def test_parse_matches_by_group_id_and_strips_code_fences():
    raw = (
        "```json\n"
        + json.dumps(
            [
                {"group_id": "g2", "name": "Revenue by region", "description": "Revenue split by sales region."},
                {"group_id": "g1", "name": "Order volume trend", "description": "Daily order counts over time."},
            ]
        )
        + "\n```"
    )
    named = parse_naming_response(raw, [_group("g1"), _group("g2")])
    assert named == {
        "g1": {"display_name": "Order volume trend", "description": "Daily order counts over time."},
        "g2": {"display_name": "Revenue by region", "description": "Revenue split by sales region."},
    }


def test_parse_falls_back_to_position_only_for_items_without_a_group_id():
    raw = json.dumps([{"name": "Positional name", "description": "Matched by position."}])
    named = parse_naming_response(raw, [_group("g1")])
    assert named == {"g1": {"display_name": "Positional name", "description": "Matched by position."}}

    mismatched = json.dumps([{"group_id": "other", "name": "Wrong group", "description": "Must not apply."}])
    assert parse_naming_response(mismatched, [_group("g1")]) == {}


def test_parse_rejects_short_names_and_keeps_empty_description_for_fallback():
    raw = json.dumps(
        [
            {"group_id": "g1", "name": "Sum", "description": "Too short name is dropped."},
            {"group_id": "g2", "name": "Customer retention", "description": "ok"},
        ]
    )
    named = parse_naming_response(raw, [_group("g1"), _group("g2")])
    assert named == {"g2": {"display_name": "Customer retention", "description": ""}}


def test_parse_bounds_lengths_and_returns_empty_for_non_json():
    raw = json.dumps([{"group_id": "g1", "name": "N" * 500, "description": "D" * 900}])
    named = parse_naming_response(raw, [_group("g1")])
    assert len(named["g1"]["display_name"]) == MAX_NAME_CHARS
    assert len(named["g1"]["description"]) == MAX_DESCRIPTION_CHARS
    assert parse_naming_response("I cannot help with that.", [_group("g1")]) == {}
    assert parse_naming_response("", [_group("g1")]) == {}


def test_chunked_splits_into_batches_of_six_by_default():
    groups = list(range(13))
    batches = list(chunked(groups, NAMING_BATCH_SIZE))
    assert [len(b) for b in batches] == [6, 6, 1]
    assert [x for b in batches for x in b] == groups
    assert list(chunked([], 6)) == []
