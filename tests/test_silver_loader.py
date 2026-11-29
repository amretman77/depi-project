"""Tests for full-refresh loading into the Silver schema."""

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from pandas.errors import DatabaseError
from sqlalchemy import create_engine, event, text

from depi_project.etl.silver.load_script import (
    CHUNK_SIZE,
    DEFAULT_PRIMARY_KEY,
    EXCLUDED_FILES,
    MAX_POSTGRES_PARAMETERS,
    SCHEMA,
    SILVER_TABLES,
    TABLE_PRIMARY_KEYS,
    get_primary_key,
    get_sql_chunk_size,
    load_full_refresh_file,
    load_parquet_to_silver,
)


def _write_parquet(directory, name, df):
    file = directory / name
    df.to_parquet(file, index=False)
    return file


@pytest.fixture
def sqlite_silver_engine():
    """A real transactional SQLAlchemy connection with an attached Silver DB."""

    engine = create_engine("sqlite://")

    @event.listens_for(engine, "connect")
    def attach_silver_schema(dbapi_connection, _connection_record):
        dbapi_connection.execute("ATTACH DATABASE ':memory:' AS silver")

    yield engine
    engine.dispose()


def _read_rows(engine, query):
    with engine.connect() as conn:
        return pd.read_sql_query(text(query), conn)


class TestConfiguration:
    def test_schema_is_silver(self):
        assert SCHEMA == "silver"

    def test_default_primary_key_is_id(self):
        assert DEFAULT_PRIMARY_KEY == "id"
        assert get_primary_key("users") == "id"

    def test_table_specific_primary_keys(self):
        assert TABLE_PRIMARY_KEYS == {
            "orders": "order_id",
            "customer_activity": "user_id",
        }
        assert get_primary_key("orders") == "order_id"
        assert get_primary_key("customer_activity") == "user_id"
        assert get_primary_key("customer_reviews") == "id"

    def test_temp_file_is_excluded(self):
        assert EXCLUDED_FILES == {"temp.parquet"}

    def test_expected_silver_tables_have_parquet_inputs(self):
        assert set(SILVER_TABLES) == {
            "customer_activity",
            "customer_reviews",
            "distribution_centers",
            "events",
            "inventory_items",
            "order_items",
            "orders",
            "products",
            "users",
        }


class TestSqlChunkSize:
    def test_keeps_configured_size_for_narrow_tables(self):
        assert get_sql_chunk_size(2) == CHUNK_SIZE

    def test_respects_postgres_parameter_limit_for_wide_tables(self):
        assert get_sql_chunk_size(14) * 14 <= MAX_POSTGRES_PARAMETERS

    def test_never_returns_zero(self):
        assert get_sql_chunk_size(MAX_POSTGRES_PARAMETERS + 1) == 1


class TestFullRefreshFile:
    def test_repeated_runs_replace_rows_without_accumulating_duplicates(
        self, tmp_path, sqlite_silver_engine
    ):
        engine = sqlite_silver_engine
        first = _write_parquet(
            tmp_path,
            "users.parquet",
            pd.DataFrame({"id": ["1", "2"], "name": ["old", "kept"]}),
        )
        second = _write_parquet(
            tmp_path,
            "users.parquet",
            pd.DataFrame({"id": ["2", "3"], "name": ["updated", "new"]}),
        )

        load_full_refresh_file(engine, first)
        load_full_refresh_file(engine, second)

        result = _read_rows(engine, 'SELECT id, name FROM silver."users" ORDER BY id')
        assert result.to_dict("records") == [
            {"id": "2", "name": "updated"},
            {"id": "3", "name": "new"},
        ]

    def test_deduplicates_input_rows_using_table_primary_key(
        self, tmp_path, sqlite_silver_engine
    ):
        file = _write_parquet(
            tmp_path,
            "orders.parquet",
            pd.DataFrame(
                {
                    "order_id": ["10", "10", "11"],
                    "status": ["Processing", "Shipped", "Delivered"],
                }
            ),
        )

        load_full_refresh_file(sqlite_silver_engine, file)

        result = _read_rows(
            sqlite_silver_engine,
            'SELECT order_id, status FROM silver."orders" ORDER BY order_id',
        )
        assert result.to_dict("records") == [
            {"order_id": "10", "status": "Shipped"},
            {"order_id": "11", "status": "Delivered"},
        ]

    def test_empty_dataset_clears_existing_table(
        self, tmp_path, sqlite_silver_engine
    ):
        engine = sqlite_silver_engine
        with engine.begin() as conn:
            conn.exec_driver_sql(
                'CREATE TABLE silver."users" (id TEXT PRIMARY KEY, name TEXT)'
            )
            conn.exec_driver_sql(
                'INSERT INTO silver."users" (id, name) VALUES (\'1\', \'old\')'
            )

        file = _write_parquet(
            tmp_path,
            "users.parquet",
            pd.DataFrame(
                {
                    "id": pd.Series(dtype="string"),
                    "name": pd.Series(dtype="string"),
                }
            ),
        )

        load_full_refresh_file(engine, file)

        assert _read_rows(engine, 'SELECT * FROM silver."users"').empty

    def test_failed_insert_rolls_back_delete_and_preserves_existing_rows(
        self, tmp_path, sqlite_silver_engine
    ):
        engine = sqlite_silver_engine
        with engine.begin() as conn:
            conn.exec_driver_sql(
                'CREATE TABLE silver."users" '
                '(id TEXT PRIMARY KEY, name TEXT NOT NULL)'
            )
            conn.exec_driver_sql(
                'INSERT INTO silver."users" (id, name) VALUES (\'old\', \'retained\')'
            )

        file = _write_parquet(
            tmp_path,
            "users.parquet",
            pd.DataFrame({"id": ["new-1", "new-2"], "name": ["valid", None]}),
        )

        with pytest.raises(DatabaseError):
            load_full_refresh_file(engine, file)

        result = _read_rows(engine, 'SELECT id, name FROM silver."users"')
        assert result.to_dict("records") == [{"id": "old", "name": "retained"}]

    def test_missing_primary_key_fails_before_transaction(self, tmp_path):
        file = _write_parquet(tmp_path, "orders.parquet", pd.DataFrame({"id": [1]}))
        engine = MagicMock()

        with pytest.raises(ValueError, match="Missing primary key 'order_id'"):
            load_full_refresh_file(engine, file)

        engine.begin.assert_not_called()

    def test_null_primary_key_fails_before_transaction(self, tmp_path):
        file = _write_parquet(
            tmp_path,
            "users.parquet",
            pd.DataFrame({"id": ["1", None], "name": ["valid", "invalid"]}),
        )
        engine = MagicMock()

        with pytest.raises(ValueError, match="Null IDs found"):
            load_full_refresh_file(engine, file)

        engine.begin.assert_not_called()


class TestLoadParquetToSilver:
    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    def test_raises_if_parquet_dir_missing(self, mock_dir, _mock_get_engine):
        mock_dir.exists.return_value = False
        mock_dir.__str__ = lambda self: "/nonexistent"

        with pytest.raises(FileNotFoundError, match="Parquet directory not found"):
            load_parquet_to_silver()

    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    @patch("depi_project.etl.silver.load_script.load_full_refresh_file")
    def test_fails_when_expected_parquet_files_are_missing(
        self, mock_refresh, mock_dir, _mock_get_engine
    ):
        mock_dir.exists.return_value = True
        mock_dir.glob.return_value = []

        with pytest.raises(FileNotFoundError, match="Missing Silver Parquet files"):
            load_parquet_to_silver()
        mock_refresh.assert_not_called()

    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    @patch("depi_project.etl.silver.load_script.load_full_refresh_file")
    def test_refreshes_all_files_and_skips_temp(
        self, mock_refresh, mock_dir, mock_get_engine, capsys
    ):
        mock_dir.exists.return_value = True
        engine = mock_get_engine.return_value
        files = {}
        for table in SILVER_TABLES:
            file = MagicMock(name=f"{table}.parquet")
            file.name = f"{table}.parquet"
            files[file.name] = file
        temp_file = MagicMock(name="temp.parquet")
        temp_file.name = "temp.parquet"
        mock_dir.glob.return_value = [*files.values(), temp_file]

        load_parquet_to_silver()

        assert "Starting Silver Full Refresh Loading" in capsys.readouterr().out
        expected_names = sorted(set(SILVER_TABLES) - {"customer_reviews"})
        expected_names.append("customer_reviews")
        assert [call.args[1].name for call in mock_refresh.call_args_list] == [
            f"{table}.parquet" for table in expected_names
        ]
        assert all(call.args[0] is engine for call in mock_refresh.call_args_list)

    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    @patch("depi_project.etl.silver.load_script.load_full_refresh_file")
    def test_reports_and_reraises_load_failures(
        self, mock_refresh, mock_dir, _mock_get_engine, capsys
    ):
        mock_dir.exists.return_value = True
        files = []
        for table in SILVER_TABLES:
            file = MagicMock()
            file.name = f"{table}.parquet"
            files.append(file)
        mock_dir.glob.return_value = files
        mock_refresh.side_effect = RuntimeError("load failed")

        with pytest.raises(RuntimeError, match="load failed"):
            load_parquet_to_silver()

        output = capsys.readouterr().out
        assert "Failed to load customer_activity.parquet" in output
        assert "Error: load failed" in output
