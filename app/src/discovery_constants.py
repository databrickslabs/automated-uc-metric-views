"""Discovery / token schema versioning."""

# Version "4": derived and composed measure tokens are keyed (HMAC under discovery_config.token_key).
# GROUP BY expressions are keyed dimension tokens, not the bare function class (e.g. TIMESTAMPTRUNC),
# and COUNT of a literal is COUNT(*).
EXPECTED_TOKEN_SCHEMA_VERSION = "4"

# Feature kinds the consensus loop selects per pattern (notebooks/run_discovery.py). Must cover every kind that
# app/src/pattern_merger.py consumes: J join, G dimension, A measure, W window, P predicate, C composed measure.
CONSENSUS_FEATURE_KINDS = ("J", "G", "A", "W", "P", "C")
