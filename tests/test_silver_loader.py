"""Tests for depi_project.etl.silver.loader module."""

import re
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from depi_project.etl.silver.loader import (
    LOAD_ORDER,
    PRIMARY_KEYS,
    SCHEMA,
    load_all,
    load_to_silver,
)


def _mock_engine():
    """Return an engine mock whose transaction yields a connection mock."""
    mock_conn = MagicMock()
    mock_engine = MagicMock()
    transaction = mock_engine.begin.return_value
    transaction.__enter__ = MagicMock(return_value=mock_conn)
    transaction.__exit__ = MagicMock(return_value=False)
    return mock_engine, mock_conn


def _deleted_table(sql):
    """Return the table name from a DELETE statement, if it is one."""
    match = re.search(r'DELETE FROM "silver"\."([^"]+)"', sql)
    return match.group(1) if match else None


def _record_events(mock_conn, events):
    """Record DELETE statements executed on the mock connection."""

    def execute(statement):
        table = _deleted_table(str(statement))
        if table:
            events.append(("delete", table))
        return MagicMock()

    mock_conn.execute.side_effect = execute


def _record_inserts(events):
    """Return a fake DataFrame.to_sql that records inserted table names."""

    def fake_to_sql(self, name, con, **kwargs):
        events.append(("insert", name))

    return fake_to_sql


def _make_clean_dfs(rows=1):
    """Build one small DataFrame per Silver table."""
    return {
        table: pd.DataFrame(
            {PRIMARY_KEYS[table]: [str(i) for i in range(rows)]}
        )
        for table in LOAD_ORDER
    }


# =============================================================================
# Configuration constants
# =============================================================================


class TestConfiguration:
    def test_schema_is_silver(self):
        assert SCHEMA == "silver"

    def test_primary_keys(self):
        assert PRIMARY_KEYS["orders"] == "order_id"
        assert PRIMARY_KEYS["users"] == "id"

    def test_load_order_starts_with_distribution_centers(self):
        assert LOAD_ORDER[0] == "distribution_centers"
        assert LOAD_ORDER[-1] == "events"


# =============================================================================
# load_to_silver
# =============================================================================


class TestLoadToSilver:
    @patch("depi_project.etl.silver.loader.get_engine")
    def test_deletes_existing_rows_before_inserting(self, mock_get_engine):
        df = pd.DataFrame({"id": ["1", "2"], "name": ["A", "B"]})
        mock_engine, mock_conn = _mock_engine()
        mock_get_engine.return_value = mock_engine
        events = []
        _record_events(mock_conn, events)

        with patch.object(
            pd.DataFrame, "to_sql", autospec=True, side_effect=_record_inserts(events)
        ) as mock_to_sql:
            result = load_to_silver("users", df)

        assert result == 2
        assert events == [("delete", "users"), ("insert", "users")]

        sql = " ".join(
            str(call.args[0]) for call in mock_conn.execute.call_args_list
        )
        assert "CREATE SCHEMA IF NOT EXISTS silver" in sql
        assert "MAX(" not in sql.upper()

        kwargs = mock_to_sql.call_args.kwargs
        assert kwargs["schema"] == "silver"
        assert kwargs["if_exists"] == "append"
        assert kwargs["index"] is False

    @patch("depi_project.etl.silver.loader.get_engine")
    def test_deduplicates_by_primary_key_keeping_last(self, mock_get_engine):
        df = pd.DataFrame({"id": ["1", "1", "2"], "value": [10, 20, 30]})
        mock_engine, _ = _mock_engine()
        mock_get_engine.return_value = mock_engine

        with patch.object(pd.DataFrame, "to_sql", autospec=True) as mock_to_sql:
            load_to_silver("users", df)

        loaded_df = mock_to_sql.call_args.args[0]
        assert len(loaded_df) == 2
        assert loaded_df.loc[loaded_df["id"] == "1", "value"].iloc[0] == 20

    @patch("depi_project.etl.silver.loader.get_engine")
    def test_orders_use_order_id_for_deduplication(self, mock_get_engine):
        df = pd.DataFrame(
            {
                "order_id": ["o1", "o1", "o2"],
                "user_id": ["u1", "u2", "u3"],
            }
        )
        mock_engine, _ = _mock_engine()
        mock_get_engine.return_value = mock_engine

        with patch.object(pd.DataFrame, "to_sql", autospec=True) as mock_to_sql:
            load_to_silver("orders", df)

        loaded_df = mock_to_sql.call_args.args[0]
        assert len(loaded_df) == 2
        assert loaded_df.loc[loaded_df["order_id"] == "o1", "user_id"].iloc[0] == "u2"

    @patch("depi_project.etl.silver.loader.get_engine")
    def test_empty_dataframe_still_clears_table(self, mock_get_engine):
        df = pd.DataFrame({"id": pd.Series(dtype="string")})
        mock_engine, mock_conn = _mock_engine()
        mock_get_engine.return_value = mock_engine
        events = []
        _record_events(mock_conn, events)

        with patch.object(
            pd.DataFrame, "to_sql", autospec=True, side_effect=_record_inserts(events)
        ) as mock_to_sql:
            result = load_to_silver("users", df)

        assert result == 0
        assert events == [("delete", "users")]
        mock_to_sql.assert_not_called()


# =============================================================================
# load_all
# =============================================================================


class TestLoadAll:
    @patch("depi_project.etl.silver.loader.get_engine")
    def test_deletes_in_reverse_order_and_inserts_in_load_order(self, mock_get_engine):
        mock_engine, mock_conn = _mock_engine()
        mock_get_engine.return_value = mock_engine
        events = []
        _record_events(mock_conn, events)

        with patch.object(
            pd.DataFrame, "to_sql", autospec=True, side_effect=_record_inserts(events)
        ):
            load_all(_make_clean_dfs())

        deleted = [table for action, table in events if action == "delete"]
        inserted = [table for action, table in events if action == "insert"]

        assert deleted == list(reversed(LOAD_ORDER))
        assert inserted == LOAD_ORDER
        assert max(i for i, (action, _) in enumerate(events) if action == "delete") < min(
            i for i, (action, _) in enumerate(events) if action == "insert"
        )
        mock_engine.begin.assert_called_once()

    @patch("depi_project.etl.silver.loader.get_engine")
    def test_repeated_full_refresh_does_not_duplicate_rows(self, mock_get_engine):
        mock_engine, mock_conn = _mock_engine()
        mock_get_engine.return_value = mock_engine
        rows_in_db = {table: 99 for table in LOAD_ORDER}

        def execute(statement):
            table = _deleted_table(str(statement))
            if table:
                rows_in_db[table] = 0
            return MagicMock()

        def fake_to_sql(self, name, con, **kwargs):
            rows_in_db[name] += len(self)

        mock_conn.execute.side_effect = execute
        clean_dfs = _make_clean_dfs(rows=3)

        with patch.object(
            pd.DataFrame, "to_sql", autospec=True, side_effect=fake_to_sql
        ):
            load_all(clean_dfs)
            load_all(clean_dfs)

        assert rows_in_db == {table: 3 for table in LOAD_ORDER}

    @patch("depi_project.etl.silver.loader.get_engine")
    def test_failure_rolls_back_the_whole_refresh(self, mock_get_engine):
        mock_engine, _ = _mock_engine()
        mock_get_engine.return_value = mock_engine
        inserted = []

        def fake_to_sql(self, name, con, **kwargs):
            inserted.append(name)
            if name == LOAD_ORDER[1]:
                raise RuntimeError("insert failed")

        with patch.object(
            pd.DataFrame, "to_sql", autospec=True, side_effect=fake_to_sql
        ):
            with pytest.raises(RuntimeError, match="insert failed"):
                load_all(_make_clean_dfs())

        # The whole refresh uses one transaction. The context manager receives
        # the exception, which makes SQLAlchemy roll back every table change.
        mock_engine.begin.assert_called_once()
        exit_args = mock_engine.begin.return_value.__exit__.call_args.args
        assert exit_args[0] is RuntimeError
        assert inserted == LOAD_ORDER[:2]
