from spark_kpi import safe_float, safe_int


def test_safe_numeric_helpers_handle_none_and_rounding() -> None:
    assert safe_float(None) == 0.0
    assert safe_float(12.345) == 12.35
    assert safe_int(None) == 0
    assert safe_int("7") == 7
