"""Public tests for Part 2 data quality."""

from data_quality import data_quality_summary, parse_and_validate_row, remove_duplicates


VALID = "7.4,0.70,0.00,1.9,0.076,11,34,0.9978,3.51,0.56,9.4,5"


def test_parse_valid_row():
    row = parse_and_validate_row(VALID, "red")
    assert row is not None
    assert row[-1] == "red"
    assert row[-2] == 5


def test_invalid_numeric_row_is_rejected():
    assert parse_and_validate_row(VALID.replace("9.4", "not-a-number"), "red") is None


def test_invalid_quality_is_rejected():
    assert parse_and_validate_row(VALID[:-1] + "11", "red") is None


def test_remove_duplicates(sc):
    row = parse_and_validate_row(VALID, "red")
    clean, duplicates = remove_duplicates(sc.parallelize([row, row]))
    assert clean.count() == 1
    assert duplicates == 1


def test_data_quality_summary():
    assert data_quality_summary(10, 8, 2, 1)["invalid_records"] == 2
