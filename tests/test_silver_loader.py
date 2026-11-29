"""Tests for depi_project.etl.silver.load_script module."""

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from depi_project.etl.silver.load_script import (
    CHUNK_SIZE,
    DEFAULT_PRIMARY_KEY,
    EXCLUDED_FILES,
    MAX_POSTGRES_PARAMETERS,
    NO_WATERMARK_FILES,
    PRIMARY_KEY,
    SCHEMA,
    TABLE_PRIMARY_KEYS,
    create_watermark_table,
    get_last_loaded_id,
    get_primary_key,
    get_sql_chunk_size,
    load_full_refresh_file,
    load_incremental_file,
    load_parquet_to_silver,
    update_watermark,
)

# =============================================================================
# Helpers
# =============================================================================


def _make_engine():
    """Return a mock engine whose ``begin()`` yields a mock connection."""

    mock_conn = MagicMock()
    mock_engine = MagicMock()
    mock_engine.begin.return_value.__enter__ = MagicMock(return_value=mock_conn)
    mock_engine.begin.return_value.__exit__ = MagicMock(return_value=False)
    return mock_engine, mock_conn


def _write_parquet(tmp_path, name, df):
    """Write a DataFrame as a Parquet file and return the Path."""

    file = tmp_path / name
    df.to_parquet(file, index=False)
    return file


def _execute_text(mock_execute_call):
    """Return the SQL text from a mocked ``conn.execute(...)`` call."""

    query = mock_execute_call[0][0]
    return str(getattr(query, "text", query))


# =============================================================================
# Configuration constants
# =============================================================================


class TestConfiguration:
    def test_schema_is_silver(self):
        assert SCHEMA == "silver"

    def test_primary_key_is_id(self):
        assert PRIMARY_KEY == "id"
        assert DEFAULT_PRIMARY_KEY == "id"

    def test_temp_is_excluded(self):
        assert "temp.parquet" in EXCLUDED_FILES

    def test_customer_activity_no_watermark(self):
        assert "customer_activity.parquet" in NO_WATERMARK_FILES

    def test_table_specific_primary_keys_match_silver_ddl(self):
        assert TABLE_PRIMARY_KEYS["orders"] == "order_id"
        assert TABLE_PRIMARY_KEYS["customer_activity"] == "user_id"


class TestGetPrimaryKey:
    def test_uses_id_by_default(self):
        assert get_primary_key("users") == "id"
        assert get_primary_key("customer_reviews") == "id"

    def test_uses_order_id_for_orders(self):
        assert get_primary_key("orders") == "order_id"

    def test_uses_user_id_for_customer_activity(self):
        assert get_primary_key("customer_activity") == "user_id"


class TestGetSqlChunkSize:
    def test_keeps_configured_chunk_for_small_tables(self):
        assert get_sql_chunk_size(2) == CHUNK_SIZE

    def test_limits_parameters_for_wide_tables(self):
        chunk_size = get_sql_chunk_size(14)
        assert chunk_size * 14 <= MAX_POSTGRES_PARAMETERS

    def test_returns_positive_size_for_very_wide_tables(self):
        assert get_sql_chunk_size(MAX_POSTGRES_PARAMETERS + 1) == 1


# =============================================================================
# Watermark helpers
# =============================================================================


class TestCreateWatermarkTable:
    def test_creates_table_in_silver_schema(self):
        mock_engine, mock_conn = _make_engine()

        create_watermark_table(mock_engine)

        mock_conn.execute.assert_called_once()
        sql = _execute_text(mock_conn.execute.call_args)
        assert "CREATE TABLE IF NOT EXISTS silver.etl_watermarks" in sql


class TestGetLastLoadedId:
    def test_returns_existing_watermark(self):
        mock_conn = MagicMock()
        mock_conn.execute.return_value.scalar_one_or_none.return_value = 42

        assert get_last_loaded_id(mock_conn, "users") == 42

    def test_falls_back_to_numeric_max_of_existing_table(self):
        mock_conn = MagicMock()
        watermark_result = MagicMock()
        watermark_result.scalar_one_or_none.return_value = None
        max_result = MagicMock()
        max_result.scalar.return_value = 100
        mock_conn.execute.side_effect = [watermark_result, max_result]

        with patch("depi_project.etl.silver.load_script.inspect") as mock_inspect:
            mock_inspect.return_value.has_table.return_value = True
            assert get_last_loaded_id(mock_conn, "users") == 100

        sql = _execute_text(mock_conn.execute.call_args_list[1])
        # Text MAX() sorts lexicographically ("99" > "100"), so the loader must
        # compare numeric values.
        assert 'MAX(CAST("id" AS BIGINT))' in sql

    def test_fallback_uses_table_specific_key(self):
        mock_conn = MagicMock()
        watermark_result = MagicMock()
        watermark_result.scalar_one_or_none.return_value = None
        max_result = MagicMock()
        max_result.scalar.return_value = 5
        mock_conn.execute.side_effect = [watermark_result, max_result]

        with patch("depi_project.etl.silver.load_script.inspect") as mock_inspect:
            mock_inspect.return_value.has_table.return_value = True
            assert get_last_loaded_id(mock_conn, "orders") == 5

        sql = _execute_text(mock_conn.execute.call_args_list[1])
        assert 'MAX(CAST("order_id" AS BIGINT))' in sql

    def test_returns_none_when_table_does_not_exist(self):
        mock_conn = MagicMock()
        mock_conn.execute.return_value.scalar_one_or_none.return_value = None

        with patch("depi_project.etl.silver.load_script.inspect") as mock_inspect:
            mock_inspect.return_value.has_table.return_value = False
            assert get_last_loaded_id(mock_conn, "users") is None

    def test_returns_none_when_existing_table_is_empty(self):
        mock_conn = MagicMock()
        watermark_result = MagicMock()
        watermark_result.scalar_one_or_none.return_value = None
        max_result = MagicMock()
        max_result.scalar.return_value = None
        mock_conn.execute.side_effect = [watermark_result, max_result]

        with patch("depi_project.etl.silver.load_script.inspect") as mock_inspect:
            mock_inspect.return_value.has_table.return_value = True
            assert get_last_loaded_id(mock_conn, "users") is None


class TestUpdateWatermark:
    def test_upserts_watermark_with_integer_value(self):
        mock_conn = MagicMock()

        update_watermark(mock_conn, "users", 7)

        mock_conn.execute.assert_called_once()
        sql = _execute_text(mock_conn.execute.call_args)
        params = mock_conn.execute.call_args[0][1]
        assert "ON CONFLICT (table_name)" in sql
        assert params == {"table_name": "users", "last_id": 7}


# =============================================================================
# load_incremental_file
# =============================================================================


class TestLoadIncrementalFile:
    def test_raises_on_missing_primary_key(self, tmp_path):
        df = pd.DataFrame({"name": ["A", "B"], "value": [1, 2]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)

        mock_engine = MagicMock()

        with pytest.raises(ValueError, match="Missing primary key 'id'"):
            load_incremental_file(mock_engine, file)

        mock_engine.begin.assert_not_called()

    def test_raises_on_missing_order_id_for_orders(self, tmp_path):
        df = pd.DataFrame({"id": [1, 2], "value": [10, 20]})
        file = _write_parquet(tmp_path, "orders.parquet", df)

        mock_engine = MagicMock()

        with pytest.raises(ValueError, match="Missing primary key 'order_id'"):
            load_incremental_file(mock_engine, file)

        mock_engine.begin.assert_not_called()

    def test_raises_on_null_ids(self, tmp_path):
        df = pd.DataFrame({"id": [1, None, 3], "value": [10, 20, 30]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)

        mock_engine = MagicMock()

        with pytest.raises(ValueError, match="Null IDs found"):
            load_incremental_file(mock_engine, file)

    def test_raises_on_non_numeric_ids(self, tmp_path):
        df = pd.DataFrame({"id": ["a", "b"], "value": [10, 20]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)

        with pytest.raises(ValueError):
            load_incremental_file(MagicMock(), file)

    def test_skips_load_when_no_new_records(self, tmp_path, capsys):
        df = pd.DataFrame({"id": [1, 2, 3], "value": [10, 20, 30]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)
        mock_engine, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=10,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ) as mock_watermark, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        captured = capsys.readouterr()
        assert "No new records" in captured.out
        mock_to_sql.assert_not_called()
        mock_watermark.assert_not_called()

    def test_loads_all_records_on_first_run(self, tmp_path, capsys):
        df = pd.DataFrame({"id": [1, 2, 3], "value": [10, 20, 30]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)
        mock_engine, mock_conn = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=None,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ) as mock_watermark, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        captured = capsys.readouterr()
        assert "New rows: 3" in captured.out
        mock_watermark.assert_called_once_with(mock_conn, "test_table", 3)

        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df["id"].tolist() == [1, 2, 3]
        assert "_etl_key" not in loaded_df.columns
        assert mock_to_sql.call_args[1]["if_exists"] == "append"
        assert mock_to_sql.call_args[1]["schema"] == SCHEMA
        assert mock_to_sql.call_args[1]["chunksize"] == CHUNK_SIZE
        assert mock_to_sql.call_args[1]["method"] == "multi"

    def test_loads_only_new_records(self, tmp_path, capsys):
        df = pd.DataFrame({"id": [1, 2, 3, 4, 5], "value": [10, 20, 30, 40, 50]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)
        mock_engine, mock_conn = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=3,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ) as mock_watermark, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        captured = capsys.readouterr()
        assert "New rows: 2" in captured.out
        mock_watermark.assert_called_once_with(mock_conn, "test_table", 5)

        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df["id"].tolist() == [4, 5]

    def test_comparison_is_numeric_not_lexicographic(self, tmp_path):
        # As strings, "10" < "9"; numerically 10 > 9 and must be loaded.
        df = pd.DataFrame({"id": ["9", "10"], "value": [90, 100]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)
        mock_engine, mock_conn = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=9,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ) as mock_watermark, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df["id"].tolist() == ["10"]
        mock_watermark.assert_called_once_with(mock_conn, "test_table", 10)

    def test_sorts_new_records_numerically(self, tmp_path):
        df = pd.DataFrame({"id": ["10", "2"], "value": [100, 20]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)
        mock_engine, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=None,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ), patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df["id"].tolist() == ["2", "10"]

    def test_preserves_text_ids(self, tmp_path):
        df = pd.DataFrame({"id": ["001", "002"], "value": [10, 20]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)
        mock_engine, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=None,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ), patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df["id"].tolist() == ["001", "002"]

    def test_deduplicates_ids_in_batch_keeping_last(self, tmp_path, capsys):
        df = pd.DataFrame({"id": [1, 2, 2, 3], "value": [10, 20, 25, 30]})
        file = _write_parquet(tmp_path, "test_table.parquet", df)
        mock_engine, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=None,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ), patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        captured = capsys.readouterr()
        assert "Total rows in Parquet: 3" in captured.out

        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df.loc[loaded_df["id"] == 2, "value"].tolist() == [25]

    def test_loads_orders_using_order_id(self, tmp_path, capsys):
        df = pd.DataFrame(
            {
                "order_id": ["1", "2", "3"],
                "user_id": ["10", "20", "30"],
                "status": ["Shipped", "Processing", "Delivered"],
            }
        )
        file = _write_parquet(tmp_path, "orders.parquet", df)
        mock_engine, mock_conn = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.get_last_loaded_id",
            return_value=None,
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ) as mock_watermark, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            load_incremental_file(mock_engine, file)

        captured = capsys.readouterr()
        assert "New rows: 3" in captured.out
        assert mock_to_sql.call_args[1]["name"] == "orders"
        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df["order_id"].tolist() == ["1", "2", "3"]
        assert "_etl_key" not in loaded_df.columns
        mock_watermark.assert_called_once_with(mock_conn, "orders", 3)

    def test_empty_parquet_skips(self, tmp_path, capsys):
        df = pd.DataFrame(
            {
                "id": pd.array([], dtype="int64"),
                "value": pd.array([], dtype="int64"),
            }
        )
        file = _write_parquet(tmp_path, "test_table.parquet", df)

        load_incremental_file(MagicMock(), file)

        captured = capsys.readouterr()
        assert "No data found" in captured.out

    def test_empty_snapshot_clears_existing_table(self, tmp_path):
        df = pd.DataFrame({"user_id": pd.array([], dtype="string")})
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)
        mock_engine, mock_conn = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.inspect"
        ) as mock_inspect, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            mock_inspect.return_value.has_table.return_value = True
            load_full_refresh_file(mock_engine, file)

        sql = _execute_text(mock_conn.execute.call_args)
        assert 'DELETE FROM silver."customer_activity"' in sql
        mock_to_sql.assert_not_called()


# =============================================================================
# load_full_refresh_file
# =============================================================================


class TestLoadFullRefreshFile:
    def test_raises_on_missing_primary_key(self, tmp_path):
        df = pd.DataFrame({"value": [1, 2]})
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)

        with pytest.raises(ValueError, match="Missing primary key 'user_id'"):
            load_full_refresh_file(MagicMock(), file)

    def test_raises_on_null_ids(self, tmp_path):
        df = pd.DataFrame({"user_id": ["1", None], "value": [1, 2]})
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)

        with pytest.raises(ValueError, match="Null IDs found"):
            load_full_refresh_file(MagicMock(), file)

    def test_deduplicates_before_refresh(self, tmp_path, capsys):
        df = pd.DataFrame(
            {
                "user_id": ["1", "1", "2"],
                "first_order_date": ["2022-01-01", "2022-01-02", "2022-01-03"],
            }
        )
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)
        mock_engine, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.inspect"
        ) as mock_inspect, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            mock_inspect.return_value.has_table.return_value = False
            load_full_refresh_file(mock_engine, file)

        captured = capsys.readouterr()
        assert "Total rows in Parquet: 2" in captured.out
        loaded_df = mock_to_sql.call_args[0][0]
        assert loaded_df["user_id"].tolist() == ["1", "2"]

    def test_refresh_deletes_existing_rows_then_appends(self, tmp_path):
        df = pd.DataFrame(
            {"user_id": ["1", "2"], "first_order_date": ["2022-01-01", "2022-01-02"]}
        )
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)
        mock_engine, mock_conn = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.inspect"
        ) as mock_inspect, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            mock_inspect.return_value.has_table.return_value = True
            load_full_refresh_file(mock_engine, file)

        mock_conn.execute.assert_called_once()
        sql = _execute_text(mock_conn.execute.call_args)
        assert 'DELETE FROM silver."customer_activity"' in sql
        assert mock_to_sql.call_args[1]["name"] == "customer_activity"
        assert mock_to_sql.call_args[1]["if_exists"] == "append"

    def test_refresh_skips_delete_when_table_missing(self, tmp_path):
        df = pd.DataFrame(
            {"user_id": ["1"], "first_order_date": ["2022-01-01"]}
        )
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)
        mock_engine, mock_conn = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.inspect"
        ) as mock_inspect, patch("pandas.DataFrame.to_sql", autospec=True):
            mock_inspect.return_value.has_table.return_value = False
            load_full_refresh_file(mock_engine, file)

        mock_conn.execute.assert_not_called()

    def test_refresh_does_not_touch_watermark(self, tmp_path):
        df = pd.DataFrame(
            {"user_id": ["1"], "first_order_date": ["2022-01-01"]}
        )
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)
        mock_engine, _ = _make_engine()

        with patch(
            "depi_project.etl.silver.load_script.inspect"
        ) as mock_inspect, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ), patch(
            "depi_project.etl.silver.load_script.update_watermark"
        ) as mock_watermark:
            mock_inspect.return_value.has_table.return_value = False
            load_full_refresh_file(mock_engine, file)

        mock_watermark.assert_not_called()

    def test_empty_parquet_skips(self, tmp_path, capsys):
        df = pd.DataFrame({"user_id": pd.array([], dtype="string")})
        file = _write_parquet(tmp_path, "customer_activity.parquet", df)

        with patch(
            "depi_project.etl.silver.load_script.inspect"
        ) as mock_inspect, patch(
            "pandas.DataFrame.to_sql", autospec=True
        ) as mock_to_sql:
            mock_inspect.return_value.has_table.return_value = False
            load_full_refresh_file(MagicMock(), file)

        captured = capsys.readouterr()
        assert "No data found; existing table cleared." in captured.out
        mock_to_sql.assert_not_called()


# =============================================================================
# load_parquet_to_silver
# =============================================================================


class TestLoadParquetToSilver:
    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    def test_raises_if_parquet_dir_missing(self, mock_dir, mock_get_engine):
        mock_dir.exists.return_value = False
        mock_dir.__str__ = lambda self: "/nonexistent"

        with pytest.raises(FileNotFoundError, match="Parquet directory not found"):
            load_parquet_to_silver()

    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    @patch("depi_project.etl.silver.load_script.create_watermark_table")
    def test_prints_message_when_no_files(
        self, mock_create, mock_dir, mock_get_engine, capsys
    ):
        mock_dir.exists.return_value = True
        mock_dir.glob.return_value = []

        load_parquet_to_silver()

        captured = capsys.readouterr()
        assert "No Parquet files found" in captured.out

    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    @patch("depi_project.etl.silver.load_script.create_watermark_table")
    @patch("depi_project.etl.silver.load_script.load_full_refresh_file")
    @patch("depi_project.etl.silver.load_script.load_incremental_file")
    def test_skips_excluded_and_refreshes_no_watermark_files(
        self,
        mock_load,
        mock_refresh,
        mock_create,
        mock_dir,
        mock_get_engine,
        capsys,
    ):
        mock_dir.exists.return_value = True
        mock_engine = mock_get_engine.return_value

        temp_file = MagicMock()
        temp_file.name = "temp.parquet"
        activity_file = MagicMock()
        activity_file.name = "customer_activity.parquet"
        valid_file = MagicMock()
        valid_file.name = "users.parquet"

        mock_dir.glob.return_value = [temp_file, activity_file, valid_file]

        load_parquet_to_silver()

        captured = capsys.readouterr()
        assert "Skipping: temp.parquet" in captured.out
        assert "Skipping: customer_activity.parquet" not in captured.out

        mock_refresh.assert_called_once_with(mock_engine, activity_file)
        mock_load.assert_called_once_with(mock_engine, valid_file)

    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    @patch("depi_project.etl.silver.load_script.create_watermark_table")
    @patch("depi_project.etl.silver.load_script.load_incremental_file")
    def test_reports_and_reraises_load_failures(
        self, mock_load, mock_create, mock_dir, mock_get_engine, capsys
    ):
        mock_dir.exists.return_value = True
        valid_file = MagicMock()
        valid_file.name = "users.parquet"
        mock_dir.glob.return_value = [valid_file]
        mock_load.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            load_parquet_to_silver()

        captured = capsys.readouterr()
        assert "Failed to load users.parquet" in captured.out
        assert "Error: boom" in captured.out

    @patch("depi_project.etl.silver.load_script.get_engine")
    @patch("depi_project.etl.silver.load_script.PARQUET_DIR")
    @patch("depi_project.etl.silver.load_script.create_watermark_table")
    @patch("depi_project.etl.silver.load_script.load_incremental_file")
    def test_loads_customer_reviews_last(
        self, mock_load, mock_create, mock_dir, mock_get_engine
    ):
        mock_dir.exists.return_value = True
        users_file = MagicMock()
        users_file.name = "users.parquet"
        reviews_file = MagicMock()
        reviews_file.name = "customer_reviews.parquet"
        mock_dir.glob.return_value = [reviews_file, users_file]

        load_parquet_to_silver()

        loaded_names = [call.args[1].name for call in mock_load.call_args_list]
        assert loaded_names == ["users.parquet", "customer_reviews.parquet"]
