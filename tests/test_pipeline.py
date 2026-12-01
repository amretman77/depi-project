"""Tests for the simple Extract -> Transform -> Load pipeline."""

from unittest.mock import patch

from depi_project.etl import pipeline


def test_transformers_cover_every_load_table():
    assert set(pipeline.TRANSFORMERS) == set(pipeline.LOAD_ORDER)


@patch("depi_project.etl.pipeline.load_all")
@patch("depi_project.etl.pipeline.transform_all")
@patch("depi_project.etl.pipeline.extract_all")
def test_run_pipeline_connects_the_three_stages(
    mock_extract, mock_transform, mock_load
):
    raw_data = {"users": "raw"}
    cleaned_data = {"users": "clean"}
    mock_extract.return_value = raw_data
    mock_transform.return_value = cleaned_data

    pipeline.run_pipeline()

    mock_extract.assert_called_once_with()
    mock_transform.assert_called_once_with(raw_data)
    mock_load.assert_called_once_with(cleaned_data)
