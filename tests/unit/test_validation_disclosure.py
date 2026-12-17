"""What non-admins see of validation reasons (stored and live)."""

from app.backend.redact import GENERIC_FAILURE_TEXT
from app.backend.routes import management as management_module
from src.failure_reasons import QUERY_FAILED, failure_reason


def test_stored_generic_reason_keeps_its_error_id_for_non_admins():
    stored = failure_reason(QUERY_FAILED, "SELECT * FROM t WHERE ssn = '123-45-6789'", context="test")
    shown = management_module._stored_reason_for_caller(stored)
    assert shown == stored
    assert "123-45-6789" not in shown
    assert shown.startswith("query failed (error_id ")


def test_stored_structural_or_legacy_text_becomes_the_generic_failure_text():
    assert management_module._stored_reason_for_caller(
        "values differ in 1 row(s); first at sorted row 1, column region"
    ) == (GENERIC_FAILURE_TEXT)
    assert (
        management_module._stored_reason_for_caller("SQL failed: column 'acct_4411' not found") == GENERIC_FAILURE_TEXT
    )
    assert management_module._stored_reason_for_caller(None) is None
    assert management_module._stored_reason_for_caller("") == ""
