from src.cost_tracking import (
    CATEGORY_BUILD_VIEWS,
    CATEGORY_FIND_OPPORTUNITIES,
    CATEGORY_KEEP_VIEWS_CURRENT,
    extract_llm_usage,
    overlap_ratio,
    overlap_seconds,
)


class _Usage:
    def __init__(self, prompt_tokens, completion_tokens, total_tokens=None):
        self.prompt_tokens = prompt_tokens
        self.completion_tokens = completion_tokens
        self.total_tokens = total_tokens if total_tokens is not None else prompt_tokens + completion_tokens


class _Response:
    def __init__(self, usage):
        self.usage = usage


def test_extract_llm_usage_handles_mapping_payload():
    usage = extract_llm_usage(
        {
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 25,
                "total_tokens": 35,
            }
        }
    )

    assert usage == {"prompt_tokens": 10, "completion_tokens": 25, "total_tokens": 35}


def test_extract_llm_usage_handles_object_payload():
    usage = extract_llm_usage(_Response(_Usage(12, 18)))

    assert usage == {"prompt_tokens": 12, "completion_tokens": 18, "total_tokens": 30}


def test_overlap_helpers_calculate_partial_window_overlap():
    event_start = "2026-04-16T10:00:00+00:00"
    event_end = "2026-04-16T10:15:00+00:00"
    usage_start = "2026-04-16T10:05:00+00:00"
    usage_end = "2026-04-16T10:25:00+00:00"

    assert overlap_seconds(event_start, event_end, usage_start, usage_end) == 600.0
    assert overlap_ratio(event_start, event_end, usage_start, usage_end) == 0.5


def test_cost_category_constants_are_stable():
    assert CATEGORY_FIND_OPPORTUNITIES == "find_opportunities"
    assert CATEGORY_BUILD_VIEWS == "build_views"
    assert CATEGORY_KEEP_VIEWS_CURRENT == "keep_views_current"
