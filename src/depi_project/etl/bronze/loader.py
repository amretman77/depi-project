import re

import pandas as pd
from sqlalchemy import text

from depi_project.dbconnection import get_engine

# PostgreSQL identifiers used by this project are plain unquoted names.
# Rejecting anything else prevents a caller from injecting SQL through the
# schema/table arguments that are interpolated into the query string.
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _validate_identifier(value: str, kind: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"Invalid {kind} name: {value!r}")
    return value


def load_table(schema: str, table: str) -> pd.DataFrame:
    schema = _validate_identifier(schema, "schema")
    table = _validate_identifier(table, "table")

    engine = get_engine()

    query = text(f'SELECT * FROM "{schema}"."{table}"')

    with engine.connect() as connection:
        df = pd.read_sql(query, connection)

    return df
