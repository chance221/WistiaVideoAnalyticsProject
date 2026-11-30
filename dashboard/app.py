"""Streamlit Analytics Dashboard for the Wistia Video Analytics Medallion Pipeline.

Run from the repository root with:
    .\\.venv\\Scripts\\python.exe -m streamlit run dashboard/app.py
"""

from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
  sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.data_loader import (
    compute_kpi_summary,
    load_all_gold_tables,
    prepare_enriched_fact_df,
)


@st.cache_data(ttl=300, show_spinner=False)
def fetch_cached_gold_tables(env: str) -> dict[str, pd.DataFrame]:
  """Loads and caches the Gold Iceberg tables from S3 for 5 minutes."""
  return load_all_gold_tables(env=env)


def render_dashboard() -> None:
  """Main entry point to render the Streamlit Wistia Video Analytics dashboard."""
  st.set_page_config(
      page_title="Wistia Video Analytics — Gold Lakehouse Dashboard",
      page_icon="🎬",
      layout="wide",
      initial_sidebar_state="expanded",
  )

  st.title("🎬 Wistia Video Analytics — Gold Iceberg Dashboard")
  st.caption(
      "Medallion Architecture (`Bronze` → `Silver` → `Gold` Apache Iceberg v2 on AWS S3 & Glue)"
  )

  with st.sidebar:
    st.header("⚙️ Data & Filter Controls")
    selected_env = st.selectbox(
        "Environment (`wistia_gold_<env>`)",
        options=["prod", "dev"],
        index=0,
        help="Switch between the Production and Development Gold Iceberg tables in S3.",
    )
    if st.button("🔄 Refresh Gold Data from S3", use_container_width=True):
      st.cache_data.clear()

  try:
    with st.spinner(f"Loading Gold Iceberg tables (`wistia_gold_{selected_env}`) from S3..."):
      tables = fetch_cached_gold_tables(selected_env)
  except Exception as exc:
    st.error(f"Unable to load Gold Iceberg tables for `{selected_env}`: {exc}")
    return

  dim_media_df = tables["dim_media"]
  dim_visitor_df = tables["dim_visitor"]
  fact_df = tables["fact_media_engagement"]

  if dim_media_df.empty and fact_df.empty:
    st.warning(
        f"No Gold Iceberg records found in `s3://wistia-pipeline-project/{selected_env}/gold/`. "
        f"Try switching the Environment selector in the sidebar or running `WistiaMedallionGlueJob`."
    )
    return

  enriched_fact_df = prepare_enriched_fact_df(fact_df, dim_media_df)

  with st.sidebar:
    st.divider()
    channels = (
        sorted(dim_media_df["channel"].dropna().unique().tolist())
        if not dim_media_df.empty and "channel" in dim_media_df.columns
        else []
    )
    selected_channels = st.multiselect(
        "Filter by Channel",
        options=channels,
        default=channels,
    )

    filtered_media_df = (
        dim_media_df[dim_media_df["channel"].isin(selected_channels)]
        if selected_channels and not dim_media_df.empty
        else dim_media_df
    )

    video_titles = (
        sorted(filtered_media_df["title"].dropna().unique().tolist())
        if not filtered_media_df.empty and "title" in filtered_media_df.columns
        else []
    )
    selected_titles = st.multiselect(
        "Filter by Video Title",
        options=video_titles,
        default=video_titles,
    )

    if selected_titles and not filtered_media_df.empty:
      filtered_media_df = filtered_media_df[
          filtered_media_df["title"].isin(selected_titles)
      ]

    active_media_ids = (
        filtered_media_df["media_id"].unique().tolist()
        if not filtered_media_df.empty
        else []
    )
    filtered_fact_df = (
        enriched_fact_df[enriched_fact_df["media_id"].isin(active_media_ids)]
        if active_media_ids and not enriched_fact_df.empty
        else enriched_fact_df.iloc[0:0]
    )

    if not filtered_fact_df.empty and "date_dt" in filtered_fact_df.columns:
      valid_dates = filtered_fact_df["date_dt"].dropna()
      if not valid_dates.empty:
        min_date = valid_dates.min().date()
        max_date = valid_dates.max().date()
        date_range = st.date_input(
            "Date Range (`fact_media_engagement`)",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date,
        )
        if isinstance(date_range, (tuple, list)) and len(date_range) == 2:
          start_d, end_d = date_range
          filtered_fact_df = filtered_fact_df[
              (filtered_fact_df["date_dt"].dt.date >= start_d)
              & (filtered_fact_df["date_dt"].dt.date <= end_d)
          ]

  kpis = compute_kpi_summary(
      dim_media_df=filtered_media_df,
      dim_visitor_df=dim_visitor_df,
      fact_df=filtered_fact_df,
  )

  col1, col2, col3, col4, col5, col6 = st.columns(6)
  col1.metric("📹 Active Videos", f"{kpis['total_videos']:,}")
  col2.metric("▶️ Total Plays", f"{kpis['total_plays']:,}")
  col3.metric("👥 Unique Visitors", f"{kpis['total_unique_visitors']:,}")
  col4.metric("⏱️ Total Watch Hours", f"{kpis['total_watch_hours']:,.2f} hrs")
  col5.metric("📊 Avg Daily Watched %", f"{kpis['avg_watched_percent']:.1f}%")
  col6.metric("⭐ Overall Engagement", f"{kpis['avg_engagement_score']:.1f}%")

  st.divider()

  tab_overview, tab_trends, tab_visitors, tab_explorer = st.tabs([
      "🏆 Channel & Video Comparison",
      "📈 Daily Engagement Trends",
      "🌍 Audience & Visitor Insights",
      "🗂️ Gold Iceberg Table Explorer",
  ])

  with tab_overview:
    st.subheader("Video & Channel Performance Comparison")
    if not filtered_fact_df.empty:
      video_summary = (
          filtered_fact_df.groupby(["media_id", "title", "channel"], as_index=False)
          .agg(
              total_daily_plays=("daily_play_count", "sum"),
              total_daily_events=("daily_event_count", "sum"),
              total_watch_minutes=("watch_time_minutes", "sum"),
              avg_daily_watched_pct=("daily_watched_percent", "mean"),
              cumulative_page_loads=("cumulative_page_loads", "max"),
              cumulative_visitors=("cumulative_visitors", "max"),
              cumulative_play_count=("cumulative_play_count", "max"),
              cumulative_play_rate=("cumulative_play_rate", "max"),
              overall_engagement_score=("overall_engagement_score", "max"),
              peak_concurrent_viewers=("peak_concurrent_viewers", "max"),
          )
          .sort_values(by="total_daily_plays", ascending=False)
      )
      video_summary["total_watch_minutes"] = video_summary["total_watch_minutes"].round(1)
      video_summary["avg_daily_watched_pct"] = video_summary["avg_daily_watched_pct"].round(1)

      c_left, c_right = st.columns(2)
      with c_left:
        fig_plays = px.bar(
            video_summary,
            x="title",
            y="total_daily_plays",
            color="channel",
            text_auto=True,
            title="Total Plays by Video & Channel",
            labels={"title": "Video Title", "total_daily_plays": "Total Plays", "channel": "Channel"},
        )
        st.plotly_chart(fig_plays, use_container_width=True)

      with c_right:
        fig_eng = px.bar(
            video_summary,
            x="title",
            y=["overall_engagement_score", "cumulative_play_rate"],
            barmode="group",
            text_auto=True,
            title="Lifetime Engagement Score (%) vs. Play Click Rate (%)",
            labels={"title": "Video Title", "value": "Percentage (%)", "variable": "Metric"},
        )
        st.plotly_chart(fig_eng, use_container_width=True)

      st.markdown("#### Video Scorecard (`dim_media` + `fact_media_engagement`)")
      st.dataframe(video_summary, use_container_width=True, hide_index=True)
    else:
      st.info("No engagement rows match the current filter selection.")

  with tab_trends:
    st.subheader("Daily Engagement Trends Over Time")
    if not filtered_fact_df.empty:
      t_col1, t_col2 = st.columns(2)
      with t_col1:
        fig_daily_plays = px.line(
            filtered_fact_df,
            x="date",
            y="daily_play_count",
            color="title",
            markers=True,
            title="Daily Play Count Over Time",
            labels={"date": "Date", "daily_play_count": "Daily Plays", "title": "Video"},
        )
        st.plotly_chart(fig_daily_plays, use_container_width=True)

      with t_col2:
        fig_daily_watch = px.line(
            filtered_fact_df,
            x="date",
            y="watch_time_minutes",
            color="title",
            markers=True,
            title="Daily Watch Time (Minutes) Over Time",
            labels={"date": "Date", "watch_time_minutes": "Watch Time (Min)", "title": "Video"},
        )
        st.plotly_chart(fig_daily_watch, use_container_width=True)

      t_col3, t_col4 = st.columns(2)
      with t_col3:
        fig_daily_vis = px.bar(
            filtered_fact_df,
            x="date",
            y="daily_unique_visitors",
            color="channel",
            barmode="group",
            title="Daily Unique Visitors by Channel",
            labels={"date": "Date", "daily_unique_visitors": "Unique Visitors", "channel": "Channel"},
        )
        st.plotly_chart(fig_daily_vis, use_container_width=True)

      with t_col4:
        active_watch_df = filtered_fact_df[filtered_fact_df["daily_play_count"] > 0]
        fig_watched_pct = px.scatter(
            active_watch_df,
            x="date",
            y="daily_watched_percent",
            size="daily_play_count",
            color="title",
            title="Daily Average Watched % (Active Play Days, Sized by Plays)",
            labels={"date": "Date", "daily_watched_percent": "Avg Watched %", "title": "Video"},
        )
        st.plotly_chart(fig_watched_pct, use_container_width=True)
    else:
      st.info("No daily trend data available for the selected date range.")

  with tab_visitors:
    st.subheader("Visitor Demographics & Technology Breakdown (`dim_visitor`)")
    if not dim_visitor_df.empty:
      v_col1, v_col2, v_col3 = st.columns(3)

      with v_col1:
        top_countries = (
            dim_visitor_df["country"]
            .fillna("Unknown")
            .replace("", "Unknown")
            .value_counts()
            .head(10)
            .reset_index()
        )
        top_countries.columns = ["country", "visitors"]
        fig_country = px.bar(
            top_countries,
            x="visitors",
            y="country",
            orientation="h",
            text_auto=True,
            title="Top 10 Visitor Countries",
        )
        fig_country.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig_country, use_container_width=True)

      with v_col2:
        top_platforms = (
            dim_visitor_df["platform"]
            .fillna("Unknown")
            .replace("", "Unknown")
            .value_counts()
            .head(10)
            .reset_index()
        )
        top_platforms.columns = ["platform", "visitors"]
        fig_platform = px.pie(
            top_platforms,
            names="platform",
            values="visitors",
            hole=0.4,
            title="Visitor Operating Systems / Platforms",
        )
        st.plotly_chart(fig_platform, use_container_width=True)

      with v_col3:
        top_browsers = (
            dim_visitor_df["browser"]
            .fillna("Unknown")
            .replace("", "Unknown")
            .value_counts()
            .head(10)
            .reset_index()
        )
        top_browsers.columns = ["browser", "visitors"]
        fig_browser = px.pie(
            top_browsers,
            names="browser",
            values="visitors",
            hole=0.4,
            title="Visitor Browsers",
        )
        st.plotly_chart(fig_browser, use_container_width=True)

      st.markdown("#### Top Visitor Organizations & Regions")
      top_locations = (
          dim_visitor_df.groupby(["country", "region", "city"], dropna=False)
          .size()
          .reset_index(name="visitor_count")
          .sort_values(by="visitor_count", ascending=False)
          .head(20)
      )
      st.dataframe(top_locations, use_container_width=True, hide_index=True)
    else:
      st.info("No records found in `dim_visitor`.")

  with tab_explorer:
    st.subheader(f"Gold Iceberg Tables (`wistia_gold_{selected_env}`)")
    st.markdown("##### 1. `dim_media` (PK: `media_id`)")
    st.dataframe(filtered_media_df, use_container_width=True, hide_index=True)

    st.markdown("##### 2. `fact_media_engagement` (PK: `engagement_key`)")
    st.dataframe(filtered_fact_df, use_container_width=True, hide_index=True)

    st.markdown(f"##### 3. `dim_visitor` (PK: `visitor_id` — {len(dim_visitor_df):,} rows)")
    st.dataframe(dim_visitor_df.head(500), use_container_width=True, hide_index=True)


if __name__ == "__main__":
  render_dashboard()
