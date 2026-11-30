"""Data loader and analytics helpers for the Wistia Video Analytics Streamlit app.

Reads Gold Apache Iceberg tables (`dim_media`, `dim_visitor`, `fact_media_engagement`)
from S3 and prepares enriched DataFrames and KPI metrics for visualization.
"""

import io
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError
import pandas as pd
import pyarrow.parquet as pq

from scripts.gold.transformer import GOLD_PRIMARY_KEYS
from scripts.models.config_loader import load_environment_config

VALID_GOLD_TABLES: tuple[str, ...] = (
    "dim_media",
    "dim_visitor",
    "fact_media_engagement",
)

EXPECTED_COLUMNS: dict[str, list[str]] = {
    "dim_media": [
        "media_id",
        "numeric_id",
        "title",
        "url",
        "channel",
        "duration",
        "type",
        "status",
        "archived",
        "thumbnail_url",
        "created_at",
        "updated_at",
        "ingested_at",
    ],
    "dim_visitor": [
        "visitor_id",
        "ip_address",
        "country",
        "region",
        "city",
        "org",
        "email",
        "browser",
        "platform",
        "mobile",
        "last_seen_at",
        "ingested_at",
    ],
    "fact_media_engagement": [
        "engagement_key",
        "media_id",
        "date",
        "daily_event_count",
        "daily_play_count",
        "daily_unique_visitors",
        "daily_watched_percent",
        "daily_total_watch_time_seconds",
        "daily_avg_watch_time_seconds",
        "cumulative_page_loads",
        "cumulative_visitors",
        "cumulative_play_count",
        "cumulative_play_rate",
        "cumulative_watched_percent",
        "overall_engagement_score",
        "peak_concurrent_viewers",
        "ingested_at",
    ],
}


def list_gold_parquet_keys(
    bucket: str,
    env: str,
    table_name: str,
    s3_client: Any = None,
) -> list[str]:
  """Lists all Parquet data file S3 keys for a Gold Iceberg table."""
  if not bucket or not str(bucket).strip():
    raise ValueError("bucket must be a non-empty string")
  if env not in ("dev", "prod"):
    raise ValueError(f"Invalid env '{env}'. Must be 'dev' or 'prod'.")
  if table_name not in VALID_GOLD_TABLES:
    raise ValueError(
        f"Invalid Gold table_name '{table_name}'. Must be one of {VALID_GOLD_TABLES}."
    )

  client = s3_client or boto3.client("s3", region_name="us-east-1")
  prefix = f"{env}/gold/{table_name}/data/"
  keys: list[str] = []
  continuation_token: str | None = None

  try:
    while True:
      kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
      if continuation_token:
        kwargs["ContinuationToken"] = continuation_token
      response = client.list_objects_v2(**kwargs)
      for obj in response.get("Contents", []):
        key = obj.get("Key", "")
        if key.endswith(".parquet"):
          keys.append(key)
      if not response.get("IsTruncated"):
        break
      continuation_token = response.get("NextContinuationToken")
  except (ClientError, BotoCoreError) as exc:
    raise RuntimeError(
        f"Failed to list Gold Parquet files from s3://{bucket}/{prefix}: {exc}"
    ) from exc

  return sorted(keys)


def load_gold_table_df(
    bucket: str,
    env: str,
    table_name: str,
    s3_client: Any = None,
) -> pd.DataFrame:
  """Downloads Parquet files for a Gold Iceberg table from S3 and returns the deduplicated SCD1 DataFrame."""
  keys = list_gold_parquet_keys(
      bucket=bucket,
      env=env,
      table_name=table_name,
      s3_client=s3_client,
  )
  expected_cols = EXPECTED_COLUMNS[table_name]
  if not keys:
    return pd.DataFrame(columns=expected_cols)

  client = s3_client or boto3.client("s3", region_name="us-east-1")
  frames: list[pd.DataFrame] = []

  try:
    for idx, key in enumerate(keys):
      response = client.get_object(Bucket=bucket, Key=key)
      raw_bytes = response["Body"].read()
      table = pq.read_table(io.BytesIO(raw_bytes))
      df_part = table.to_pandas()
      df_part["_file_order"] = idx
      frames.append(df_part)
  except (ClientError, BotoCoreError, OSError) as exc:
    raise RuntimeError(
        f"Failed to read Gold Parquet data for '{table_name}' from s3://{bucket}: {exc}"
    ) from exc

  combined = pd.concat(frames, ignore_index=True)
  pk_col = GOLD_PRIMARY_KEYS[table_name]

  sort_cols: list[str] = []
  if "ingested_at" in combined.columns:
    sort_cols.append("ingested_at")
  if "_file_order" in combined.columns:
    sort_cols.append("_file_order")

  if sort_cols and pk_col in combined.columns:
    combined = combined.sort_values(by=sort_cols, ascending=True)
    combined = combined.drop_duplicates(subset=[pk_col], keep="last")

  if "_file_order" in combined.columns:
    combined = combined.drop(columns=["_file_order"])

  return combined.reset_index(drop=True)


def load_all_gold_tables(
    env: str = "dev",
    bucket: str | None = None,
    s3_client: Any = None,
) -> dict[str, pd.DataFrame]:
  """Loads all three Gold Iceberg tables (`dim_media`, `dim_visitor`, `fact_media_engagement`)."""
  if env not in ("dev", "prod"):
    raise ValueError(f"Invalid env '{env}'. Must be 'dev' or 'prod'.")

  target_bucket = bucket
  if not target_bucket:
    cfg = load_environment_config(env)
    target_bucket = cfg.aws.bucket_name

  client = s3_client or boto3.client("s3", region_name="us-east-1")
  return {
      table_name: load_gold_table_df(
          bucket=target_bucket,
          env=env,
          table_name=table_name,
          s3_client=client,
      )
      for table_name in VALID_GOLD_TABLES
  }


def prepare_enriched_fact_df(
    fact_df: pd.DataFrame,
    dim_media_df: pd.DataFrame,
) -> pd.DataFrame:
  """Enriches `fact_media_engagement` with `title`, `channel`, `duration`, and `url` from `dim_media`."""
  if not isinstance(fact_df, pd.DataFrame) or not isinstance(dim_media_df, pd.DataFrame):
    raise TypeError("fact_df and dim_media_df must be pandas DataFrames")

  if fact_df.empty:
    empty_cols = list(EXPECTED_COLUMNS["fact_media_engagement"]) + [
        "title",
        "channel",
        "duration",
        "url",
        "watch_time_minutes",
    ]
    return pd.DataFrame(columns=empty_cols)

  enriched = fact_df.copy()
  if not dim_media_df.empty and "media_id" in dim_media_df.columns:
    media_cols = [
        c
        for c in ("media_id", "title", "channel", "duration", "url", "thumbnail_url")
        if c in dim_media_df.columns
    ]
    media_lookup = dim_media_df[media_cols].drop_duplicates(subset=["media_id"])
    enriched = enriched.merge(media_lookup, on="media_id", how="left")
  else:
    enriched["title"] = enriched.get("media_id", "Unknown")
    enriched["channel"] = "Direct / Wistia"
    enriched["duration"] = 0.0
    enriched["url"] = ""

  enriched["title"] = enriched["title"].fillna(enriched["media_id"])
  enriched["channel"] = enriched["channel"].fillna("Direct / Wistia")
  enriched["date_dt"] = pd.to_datetime(enriched["date"], errors="coerce")
  enriched["watch_time_minutes"] = (
      pd.to_numeric(enriched["daily_total_watch_time_seconds"], errors="coerce").fillna(0.0)
      / 60.0
  ).round(2)
  if "overall_engagement_score" in enriched.columns:
    eng_series = pd.to_numeric(
        enriched["overall_engagement_score"], errors="coerce"
    ).fillna(0.0)
    enriched["overall_engagement_score"] = eng_series.apply(
        lambda v: round(v * 100.0, 2) if 0.0 < v <= 1.0 else round(v, 2)
    )

  return enriched.sort_values(by=["date", "media_id"], ascending=[True, True]).reset_index(
      drop=True
  )


def compute_kpi_summary(
    dim_media_df: pd.DataFrame,
    dim_visitor_df: pd.DataFrame,
    fact_df: pd.DataFrame,
) -> dict[str, Any]:
  """Computes executive summary KPIs across the filtered Gold DataFrames."""
  if not all(
      isinstance(df, pd.DataFrame) for df in (dim_media_df, dim_visitor_df, fact_df)
  ):
    raise TypeError("All inputs to compute_kpi_summary must be pandas DataFrames")

  total_videos = (
      int(dim_media_df["media_id"].nunique())
      if not dim_media_df.empty and "media_id" in dim_media_df.columns
      else 0
  )
  total_unique_visitors = (
      int(dim_visitor_df["visitor_id"].nunique())
      if not dim_visitor_df.empty and "visitor_id" in dim_visitor_df.columns
      else 0
  )

  if fact_df.empty:
    return {
        "total_videos": total_videos,
        "total_plays": 0,
        "total_events": 0,
        "total_unique_visitors": total_unique_visitors,
        "total_watch_hours": 0.0,
        "avg_watched_percent": 0.0,
        "avg_engagement_score": 0.0,
    }

  total_plays = int(
      pd.to_numeric(fact_df.get("daily_play_count", 0), errors="coerce").fillna(0).sum()
  )
  total_events = int(
      pd.to_numeric(fact_df.get("daily_event_count", 0), errors="coerce").fillna(0).sum()
  )
  total_watch_seconds = float(
      pd.to_numeric(fact_df.get("daily_total_watch_time_seconds", 0.0), errors="coerce")
      .fillna(0.0)
      .sum()
  )
  total_watch_hours = round(total_watch_seconds / 3600.0, 2)

  active_play_rows = fact_df[
      pd.to_numeric(fact_df.get("daily_play_count", 0), errors="coerce").fillna(0) > 0
  ]
  if not active_play_rows.empty and "daily_watched_percent" in active_play_rows.columns:
    avg_watched_percent = round(
        float(
            pd.to_numeric(active_play_rows["daily_watched_percent"], errors="coerce")
            .fillna(0.0)
            .mean()
        ),
        2,
    )
  else:
    avg_watched_percent = 0.0

  if "overall_engagement_score" in fact_df.columns and "media_id" in fact_df.columns:
    per_media_eng = (
        pd.to_numeric(fact_df["overall_engagement_score"], errors="coerce")
        .groupby(fact_df["media_id"])
        .max()
        .dropna()
    )
    if not per_media_eng.empty:
      normalized_eng = per_media_eng.apply(
          lambda v: v * 100.0 if 0.0 < v <= 1.0 else v
      )
      avg_engagement_score = round(float(normalized_eng.mean()), 2)
    else:
      avg_engagement_score = 0.0
  else:
    avg_engagement_score = 0.0

  return {
      "total_videos": total_videos,
      "total_plays": total_plays,
      "total_events": total_events,
      "total_unique_visitors": total_unique_visitors,
      "total_watch_hours": total_watch_hours,
      "avg_watched_percent": avg_watched_percent,
      "avg_engagement_score": avg_engagement_score,
  }
