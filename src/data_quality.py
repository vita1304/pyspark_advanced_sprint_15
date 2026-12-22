"""Data-quality helpers for the Wine Quality PySpark assignment.

Implement the TODO sections. Keep validation logic small and testable.
"""

from typing import Optional

from pyspark import RDD

EXPECTED_SOURCE_COLUMNS = 12


def parse_and_validate_row(raw_row: str, wine_type: str) -> Optional[list]:
    """Parse one CSV row and return a typed valid record or ``None``.

    Validate at least:
    - expected column count;
    - missing values;
    - numeric conversion;
    - quality range (0..10);
    - alcohol is positive.

    The returned record should append ``wine_type`` as the last field.
    """
    # TODO: implement without raising for ordinary malformed input.
    if not raw_row or not raw_row.strip():
        return None

    delimiter = ";" if ";" in raw_row else ","
    parts = [p.strip().strip('"') for p in raw_row.split(delimiter)]
    if len(parts) != EXPECTED_SOURCE_COLUMNS:
        return None

    if any(p == "" for p in parts):
        return None

    try:
        numeric_features = [float(x) for x in parts[:11]]
        quality_float = float(parts[11])
        if not quality_float.is_integer():
            return None
        quality = int(quality_float)
    except ValueError:
        return None

    alcohol = numeric_features[10]
    if not (0 <= quality <= 10):
        return None
    if alcohol <= 0:
        return None

    return numeric_features + [quality, wine_type]


def split_valid_invalid(raw_rdd: RDD, wine_type: str) -> tuple[RDD, RDD]:
    """Return ``(valid_rdd, invalid_rdd)`` for raw CSV data rows.

    Keep enough information in invalid records to make data-quality counts
    and logging useful. Do not include the CSV header in either output.
    """
    # TODO: implement with Spark transformations.
    def is_header(line: str) -> bool:
        normalized = line.strip().lower().replace('"', "")
        return normalized.startswith(("fixed acidity;", "fixed acidity,"))

    data_rdd = raw_rdd.filter(lambda line: line.strip() != "" and not is_header(line))
    parsed = data_rdd.map(lambda line: (line, parse_and_validate_row(line, wine_type)))

    valid_rdd = parsed.filter(lambda item: item[1] is not None).map(lambda item: item[1])
    invalid_rdd = parsed.filter(lambda item: item[1] is None).map(lambda item: item[0])
    return valid_rdd, invalid_rdd


def remove_duplicates(valid_rdd: RDD) -> tuple[RDD, int]:
    """Remove duplicate records and return ``(clean_rdd, duplicate_count)``."""
    # TODO: use a Spark operation suitable for distributed data.
    total_count = valid_rdd.count()
    clean_rdd = valid_rdd.map(tuple).distinct().map(list)
    unique_count = clean_rdd.count()
    return clean_rdd, total_count - unique_count


def data_quality_summary(total: int, valid: int, invalid: int,
                         duplicates: int) -> dict[str, int]:
    """Build a small summary dictionary for logging/reporting."""
    return {
        "total_records": total,
        "valid_records": valid,
        "invalid_records": invalid,
        "duplicates": duplicates,
    }
