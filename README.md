![Architecture Diagram](images/WistaVideoAnalyticsPipelineArchitecture.jpg)

# Wistia Video Analytics Pipeline — Architecture & Design Notes

## Overview
The goal of this Medallion data pipeline is to ingest Wistia Video Analytics API data through an automated batch workflow, validate and quarantine malformed payloads, and transform the data into Apache Iceberg tables (SCD Type 1) to uncover insights into viewer engagement across videos. 

Wistia provides data using a API calls that allow access to the requested video data for up to two years. Because we wanted accurate up to date data without the additional overhead of streaming a simple AWS Lambda job was coupled with Amazon Event Bridge to set up to pull the data hourly using an API key stored in the secrets manager. The alternative of a webhook would have worked a little better so we can just set up an ingestion endpoint but periodice API calls work just as well, if the data grows we can always schedule the API pull to occur more frequently to reduce the size of the payload. The lambda job runs daily, but with the size of the data it would be inefficient to run the silver and gold transform layers at the same cadence and so silver and gold transforms were set up to run weekly. This was also created using event bridge and easily can be updated in AWS if more frequent runs are required. 

The api call itself implemnts web scraping best practices when it comes to pagination and retries. You never want to overload requests with the maximum number of results, and not attempt retries for temperory errors. With this in mind the calls implement exponential backoff with full jitter, that will automatically retry the process within lambdas execution time to ensure the process can complete and write to logs if a failure does occur. In the event of a failure a message is sent to an SNS topic which emails the subscribed recipient notifying them of the failure URL and the failure reason.   

If the call succeeds the body of the message is stored in the S3 bronze bucket for later processing in its original json format. All messages validated using Pydantic to ensure all required properties are available for pipeline processing before creating a spark session. Alternatives to Pydantic include attrs and cattrs which use class decorators instead of requiring you to inherit a BaseModel (which can clash with some field names conventions). If an issue with any data in the message body that causes an error the record is quarentined and stored in a SQS queue.

Because this is fully unstructured json data I felt the storage format would be perfect for Iceberg which allows SQL syntax to write queries against the data. The bronze layer is a data lake using .json while the silver and gold layers are in Iceberg tables in a S3 bucket. That along with snapshots that get produced along with faster partition reads made this the bestter choice thatn sticking with just the .parquet file. Data Lake was considered but this is wholly a choice for databricks users , while Apache Iceberg is much more flexible when it comes to schema updates. 

The gold layer is queried by Streamlit to provide robust visualizations (screenshot at end of Readme) used to help marketing understand which videos performed better and when. Streamlit was selected due to its amazing ability to create roubust visualizations as a web application, and doesn't require any additional licensing for use. It also is able to dynamically update based on filters selected by the users, and created using pure python (with PyIceberg). All other alternatives either had  an issue with connecting to S3 Visulizations, or has additional costs. 

No secrets are kept in the repository. A CI/CD pipeline was created to manage the repository and provide a gated production envrionment that pushes all the recorded changes to AWS via python wheel, where file referencing is always predictible and the modern, efficient and secure way to push packaged Pyspark jobs with multiple dependencies to AWS Glue. 




---

## Medallion Layers

1. **Bronze Layer (Daily Raw Ingestion — AWS EventBridge + AWS Lambda):**
   * Triggered once daily by **Amazon EventBridge**.
   * Executes [`scripts/raw/raw_ingest.py`](scripts/raw/raw_ingest.py) in **AWS Lambda**, pulling the previous day's incremental window (`start_date` / `end_date` in `YYYY-MM-DD` format) across Wistia endpoints (`media_views`, `media_engagement`, `media_events`, `media_metadata`) with automatic pagination.
   * Uses exponential backoff with full jitter ([`scripts/raw/api_utils.py`](scripts/raw/api_utils.py)) for transient errors (`408`, `429`, `5xx`, network timeouts) and triggers **AWS SNS email alerts** via `on_giveup` ([`scripts/aws/sns_client.py`](scripts/aws/sns_client.py)) if a non-transient error occurs or retries are exhausted.
   * Writes unaltered raw JSON payloads to S3 partitioned by environment and ingestion date:
     `s3://wistia-pipeline-project/<env>/bronze/<endpoint>/year=YYYY/month=MM/day=DD/<media_id>_<timestamp>.json`

2. **Silver & Quarantine Layers (Weekly Validation & Normalization — AWS Glue + Pydantic + Apache Iceberg):**
   * Validates Bronze JSON payloads against strict **Pydantic v2** schemas ([`scripts/models/config_models.py`](scripts/models/config_models.py) & [`scripts/silver/validator.py`](scripts/silver/validator.py)).
   * **Silver Quarantine:** Any record failing Pydantic schema validation is routed with its error trace and `"layer": "silver"` metadata to `s3://wistia-pipeline-project/<env>/quarantine/silver/<endpoint>/year=YYYY/month=MM/day=DD/`.
   * **Silver Iceberg (SCD Type 1):** Valid records are flattened, deduplicated by primary key (`hashed_id`, `media_id`, or `event_key`), and merged (`MERGE INTO`) into **Apache Iceberg v2** tables in `s3://wistia-pipeline-project/<env>/silver/<endpoint>/`.

3. **Gold Layer (Weekly Dimensional & Fact Modeling — AWS Glue + Apache Iceberg):**
   * Transforms Silver Iceberg tables into analytics-ready star-schema Iceberg tables ([`scripts/gold/transformer.py`](scripts/gold/transformer.py) & [`scripts/gold/silver_to_gold.py`](scripts/gold/silver_to_gold.py)) for downstream **Streamlit** consumption:
     * `dim_media` (PK: `media_id`)
     * `dim_visitor` (PK: `visitor_id`)
     * `fact_media_engagement` (PK: `engagement_key` = `<media_id>_<date>`)
   * **Gold Quarantine:** Any record missing required Gold business keys or containing invalid numeric metrics is isolated without halting the job and routed with `"layer": "gold"` metadata to `s3://wistia-pipeline-project/<env>/quarantine/gold/<table_name>/year=YYYY/month=MM/day=DD/`.

---

## Why Bronze Runs Daily (Lambda) While Silver & Gold Run Weekly (Every 7 Days in AWS Glue)

A key architectural decision in this project balances **data freshness/auditability** against **cloud compute cost optimization**:

* **Daily Bronze Ingestion on AWS Lambda ($0 Compute Cost):**
  * Calling external REST APIs and writing raw JSON files to S3 is an I/O-bound task with a small memory footprint (`256 MB`).
  * AWS Lambda includes a perpetual **Free Tier** (1,000,000 requests and 400,000 GB-seconds per month). Running the Bronze Lambda daily captures incremental daily snapshots (`year=YYYY/month=MM/day=DD`) and daily cumulative view progressions in S3 at **$0.00/month** in compute spend.
* **Weekly (7-Day) Silver & Gold Transformations on AWS Glue (~85% Compute Cost Reduction):**
  * Unlike AWS Lambda, **AWS Glue PySpark jobs have no free tier** and bill per DPU-hour (minimum 2 `G.1X` workers) with cluster cold-start overhead on every run.
  * Because the daily Lambda job already lands each day's raw JSON cleanly into Hive-partitioned S3 folders (`year=YYYY/month=MM/day=DD`) and our data volume per day is modest, spinning up a distributed Spark cluster every single day would waste compute budget on cluster startup time.
  * By scheduling the **AWS Glue PySpark + Apache Iceberg SCD Type 1 job once every 7 days** (using Glue `FLEX` execution and combining Bronze→Silver and Silver→Gold into a single warm Spark session in [`scripts/aws/glue_spark.py`](scripts/aws/glue_spark.py)), a full week of daily Bronze partitions is validated, deduplicated, and merged into Silver and Gold Iceberg tables in a single ~90-second run—reducing AWS Glue DPU compute spend by **~85%** (to **<$0.10/month**) without losing any daily granularity.
* **Latest-Snapshot S3 Filtering for Cumulative Endpoints (`select_latest_s3_keys_per_media`):**
  * Three of the four Wistia endpoints (`media_views`, `media_engagement`, and `media_metadata`) return point-in-time lifetime cumulative totals per video (`hashed_id` / `media_id`), whereas `media_events` returns incremental daily viewer sessions (`event_key`).
  * In the **Bronze Layer**, AWS Lambda still captures all 4 endpoints daily ($0.00 Lambda compute cost and <$0.0001/month in S3 storage for ~36 KB/day of JSON), preserving a daily raw audit trail in S3 if historical progression analysis is ever needed.
  * In the **Silver Layer** ([`scripts/silver/bronze_to_silver.py`](scripts/silver/bronze_to_silver.py)), [`select_latest_s3_keys_per_media`](scripts/silver/bronze_to_silver.py) filters the S3 key list for `media_views`, `media_engagement`, and `media_metadata` before downloading so AWS Glue **only downloads and validates the single newest S3 file per `media_id`** (while still reading all daily partition files for `media_events`). This eliminates redundant S3 `GetObject` calls and Pydantic parsing over superseded snapshots, keeping Glue execution time and DPU cost minimal as the Bronze history grows over months and years.

---

## Single-Session vs. Decoupled Stage Execution (`--STAGE all | silver | gold`)

In large enterprise environments, Bronze→Silver and Silver→Gold are often split into separate Glue jobs for failure isolation and independent backfills, at the cost of paying for **two** Spark cluster cold starts and requiring an external state-machine orchestrator (such as AWS Step Functions or Glue Workflows).

To achieve **both cost efficiency and isolated stage replayability**, [`scripts/aws/glue_spark.py`](scripts/aws/glue_spark.py) supports a configurable `--STAGE` job parameter:

* `--STAGE all` *(default for weekly scheduled runs)*: Executes **Bronze → Silver → Gold** inside a **single warm Spark session**, passing validated Silver records directly into Gold and cutting AWS Glue DPU startup costs in half.
* `--STAGE silver`: Runs **only Bronze → Silver** (Pydantic validation, S3 Silver Quarantine routing, and Silver Iceberg SCD Type 1 upserts).
* `--STAGE gold`: Runs **only Silver → Gold**, reading directly from the existing `wistia_silver_<env>` Iceberg tables via [`read_silver_table_records`](scripts/gold/silver_to_gold.py) and upserting `dim_media`, `dim_visitor`, and `fact_media_engagement` (+ Gold Quarantine routing) without re-scanning raw Bronze JSON files in S3.

---

## Running the Streamlit Analytics Dashboard

The Streamlit dashboard ([`dashboard/app.py`](dashboard/app.py) & [`dashboard/data_loader.py`](dashboard/data_loader.py)) connects directly to the Gold Apache Iceberg tables (`dim_media`, `dim_visitor`, `fact_media_engagement`) in S3 (`s3://wistia-pipeline-project/<env>/gold/`).

Run the dashboard from the repository root:

```powershell
.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py
```

Then open **`http://localhost:8501`** in your browser. Use the sidebar controls to switch between **`prod`** and **`dev`** environments, filter by **Channel** (`Facebook`, `YouTube`), filter by **Video Title**, or adjust the **Date Range**.


---

## Streamlit Visualizations
</br>
</br>

### Video & Channel Performance Comparison
![Architecture Diagram](images/Streamlit1.jpg)
</br>
</br>

### Daily Engagement Trends Over Time
![Architecture Diagram](images/Streamlit2.jpg)
</br>
</br>


### Visitor Demographics & Technology Breakdown
![Architecture Diagram](images/Streamlit3.jpg)

