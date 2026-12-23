"""Shared transformation helpers."""


def normalize_columns(columns: list[str]) -> list[str]:
    """Normalize source header names into machine-friendly keys.

    Args:
        columns (list[str]): Raw header labels from external source payload.

    Returns:
        list[str]: Normalized lower-case headers with spaces/newlines replaced
        by underscore separators.
    """
    normalized = []
    for column in columns:
        normalized.append(str(column).strip().lower().replace("\n", " ").replace(" ", "_"))
    return normalized


