"""Lightweight dbt_utils stubs for offline SQLFluff Jinja linting."""


def generate_surrogate_key(field_list):
    """Return a BigQuery-compatible expression representing a surrogate key."""
    fields = ", ".join(f"CAST({field} AS STRING)" for field in field_list)
    return f"TO_HEX(MD5(CONCAT({fields})))"
