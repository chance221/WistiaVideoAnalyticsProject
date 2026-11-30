import io
from unittest.mock import MagicMock

from botocore.exceptions import ClientError
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dashboard.data_loader import (
    compute_kpi_summary,
    list_gold_parquet_keys,
    load_all_gold_tables,
    load_gold_table_df,
    prepare_enriched_fact_df,
)


def _df_to_parquet_bytes(df: pd.DataFrame) -> bytes:
  buf = io.BytesIO()
  table = pa.Table.from_pandas(df, preserve_index=False)
  pq.write_table(table, buf)
  return buf.getvalue()


class TestListGoldParquetKeys:
  """Happy and sad path unit tests for `list_gold_parquet_keys`."""

  def test_list_gold_parquet_keys_happy_path_with_pagination(self):
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.side_effect = [
        {
            "Contents": [
                {"Key": "dev/gold/dim_media/data/00001.parquet"},
                {"Key": "dev/gold/dim_media/data/_SUCCESS"},
            ],
            "IsTruncated": True,
            "NextContinuationToken": "tok-1",
        },
        {
            "Contents": [
                {"Key": "dev/gold/dim_media/data/00000.parquet"},
            ],
            "IsTruncated": False,
        },
    ]

    keys = list_gold_parquet_keys(
        bucket="wistia-pipeline-project",
        env="dev",
        table_name="dim_media",
        s3_client=mock_s3,
    )

    assert keys == [
        "dev/gold/dim_media/data/00000.parquet",
        "dev/gold/dim_media/data/00001.parquet",
    ]
    assert mock_s3.list_objects_v2.call_count == 2

  def test_list_gold_parquet_keys_sad_path_invalid_inputs(self):
    with pytest.raises(ValueError, match="bucket must be a non-empty string"):
      list_gold_parquet_keys(bucket="", env="dev", table_name="dim_media")

    with pytest.raises(ValueError, match="Invalid env"):
      list_gold_parquet_keys(bucket="b", env="staging", table_name="dim_media")

    with pytest.raises(ValueError, match="Invalid Gold table_name"):
      list_gold_parquet_keys(bucket="b", env="dev", table_name="unknown_table")

  def test_list_gold_parquet_keys_sad_path_s3_client_error(self):
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "Access Denied"}},
        "ListObjectsV2",
    )

    with pytest.raises(RuntimeError, match="Failed to list Gold Parquet files"):
      list_gold_parquet_keys(
          bucket="wistia-pipeline-project",
          env="dev",
          table_name="dim_media",
          s3_client=mock_s3,
      )


class TestLoadGoldTableDf:
  """Happy and sad path unit tests for `load_gold_table_df` and `load_all_gold_tables`."""

  def test_load_gold_table_df_happy_path_deduplicates_scd1_by_latest_ingested_at(self):
    df_older = pd.DataFrame([
        {
            "media_id": "9k4tbcdfg0",
            "title": "Old Title",
            "channel": "Facebook",
            "duration": 100.0,
            "ingested_at": "2026-11-01T00:00:00+00:00",
        }
    ])
    df_newer = pd.DataFrame([
        {
            "media_id": "9k4tbcdfg0",
            "title": "New Updated Title",
            "channel": "Facebook",
            "duration": 120.0,
            "ingested_at": "2026-11-10T00:00:00+00:00",
        },
        {
            "media_id": "8hunphufxp",
            "title": "YouTube Lead Video",
            "channel": "YouTube",
            "duration": 240.0,
            "ingested_at": "2026-11-10T00:00:00+00:00",
        },
    ])

    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {
        "Contents": [
            {"Key": "dev/gold/dim_media/data/00000.parquet"},
            {"Key": "dev/gold/dim_media/data/00001.parquet"},
        ],
        "IsTruncated": False,
    }
    mock_s3.get_object.side_effect = [
        {"Body": io.BytesIO(_df_to_parquet_bytes(df_older))},
        {"Body": io.BytesIO(_df_to_parquet_bytes(df_newer))},
    ]

    result = load_gold_table_df(
        bucket="wistia-pipeline-project",
        env="dev",
        table_name="dim_media",
        s3_client=mock_s3,
    )

    assert len(result) == 2
    fb_row = result[result["media_id"] == "9k4tbcdfg0"].iloc[0]
    assert fb_row["title"] == "New Updated Title"
    assert fb_row["duration"] == 120.0

  def test_load_gold_table_df_empty_s3_returns_expected_columns(self):
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {"Contents": [], "IsTruncated": False}

    result = load_gold_table_df(
        bucket="wistia-pipeline-project",
        env="dev",
        table_name="dim_visitor",
        s3_client=mock_s3,
    )

    assert result.empty
    assert "visitor_id" in result.columns
    assert "country" in result.columns

  def test_load_gold_table_df_sad_path_get_object_error(self):
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {
        "Contents": [{"Key": "dev/gold/dim_media/data/00000.parquet"}],
        "IsTruncated": False,
    }
    mock_s3.get_object.side_effect = ClientError(
        {"Error": {"Code": "NoSuchKey", "Message": "Key missing"}},
        "GetObject",
    )

    with pytest.raises(RuntimeError, match="Failed to read Gold Parquet data"):
      load_gold_table_df(
          bucket="wistia-pipeline-project",
          env="dev",
          table_name="dim_media",
          s3_client=mock_s3,
      )

  def test_load_all_gold_tables_happy_and_sad_path(self):
    with pytest.raises(ValueError, match="Invalid env"):
      load_all_gold_tables(env="invalid_env")

    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {"Contents": [], "IsTruncated": False}

    tables = load_all_gold_tables(
        env="dev",
        bucket=None,
        s3_client=mock_s3,
    )
    assert set(tables.keys()) == {"dim_media", "dim_visitor", "fact_media_engagement"}
    assert all(df.empty for df in tables.values())


class TestAnalyticsHelpers:
  """Happy and sad path unit tests for `prepare_enriched_fact_df` and `compute_kpi_summary`."""

  def test_prepare_enriched_fact_df_happy_path(self):
    dim_media = pd.DataFrame([
        {
            "media_id": "9k4tbcdfg0",
            "title": "$100M Lead Magnet",
            "channel": "Facebook",
            "duration": 300.0,
            "url": "https://fast.wistia.com/medias/9k4tbcdfg0",
        }
    ])
    fact = pd.DataFrame([
        {
            "engagement_key": "9k4tbcdfg0_2025-01-04",
            "media_id": "9k4tbcdfg0",
            "date": "2025-01-04",
            "daily_event_count": 10,
            "daily_play_count": 8,
            "daily_unique_visitors": 7,
            "daily_watched_percent": 75.0,
            "daily_total_watch_time_seconds": 600.0,
            "daily_avg_watch_time_seconds": 75.0,
            "cumulative_page_loads": 100,
            "cumulative_visitors": 80,
            "cumulative_play_count": 50,
            "cumulative_play_rate": 62,
            "cumulative_watched_percent": 70,
            "overall_engagement_score": 71.5,
            "peak_concurrent_viewers": 12,
        }
    ])

    enriched = prepare_enriched_fact_df(fact, dim_media)
    assert len(enriched) == 1
    assert enriched.iloc[0]["title"] == "$100M Lead Magnet"
    assert enriched.iloc[0]["channel"] == "Facebook"
    assert enriched.iloc[0]["watch_time_minutes"] == 10.0

  def test_prepare_enriched_fact_df_sad_path_invalid_types_and_empty(self):
    with pytest.raises(TypeError, match="must be pandas DataFrames"):
      prepare_enriched_fact_df(None, pd.DataFrame())  # type: ignore[arg-type]

    empty_res = prepare_enriched_fact_df(pd.DataFrame(), pd.DataFrame())
    assert empty_res.empty
    assert "watch_time_minutes" in empty_res.columns

  def test_compute_kpi_summary_happy_and_sad_path(self):
    with pytest.raises(TypeError, match="must be pandas DataFrames"):
      compute_kpi_summary(pd.DataFrame(), "not_a_df", pd.DataFrame())  # type: ignore[arg-type]

    dim_media = pd.DataFrame([
        {"media_id": "9k4tbcdfg0"},
        {"media_id": "8hunphufxp"},
    ])
    dim_visitor = pd.DataFrame([
        {"visitor_id": "v1"},
        {"visitor_id": "v2"},
        {"visitor_id": "v3"},
    ])
    fact = pd.DataFrame([
        {
            "media_id": "9k4tbcdfg0",
            "daily_play_count": 10,
            "daily_event_count": 12,
            "daily_total_watch_time_seconds": 3600.0,
            "daily_watched_percent": 80.0,
            "overall_engagement_score": 70.0,
        },
        {
            "media_id": "8hunphufxp",
            "daily_play_count": 20,
            "daily_event_count": 25,
            "daily_total_watch_time_seconds": 5400.0,
            "daily_watched_percent": 60.0,
            "overall_engagement_score": 50.0,
        },
    ])

    kpis = compute_kpi_summary(dim_media, dim_visitor, fact)
    assert kpis["total_videos"] == 2
    assert kpis["total_unique_visitors"] == 3
    assert kpis["total_plays"] == 30
    assert kpis["total_events"] == 37
    assert kpis["total_watch_hours"] == 2.5
    assert kpis["avg_watched_percent"] == 70.0
    assert kpis["avg_engagement_score"] == 60.0

    empty_kpis = compute_kpi_summary(pd.DataFrame(), pd.DataFrame(), pd.DataFrame())
    assert empty_kpis["total_videos"] == 0
    assert empty_kpis["total_plays"] == 0
    assert empty_kpis["total_watch_hours"] == 0.0
