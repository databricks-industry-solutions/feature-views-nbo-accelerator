# Databricks notebook source
# MAGIC %md
# MAGIC # 11 · Monitor the ranker with data profiling (Lakehouse Monitoring)
# MAGIC
# MAGIC Notebook 09 turns on the inference table of the route-optimized ranker, so every request and response lands in
# MAGIC `nbo_ranker_realtime_payload`. This notebook:
# MAGIC
# MAGIC 1. creates `nbo_ranker_realtime_inference_log`, a view with one row per scored offer (request time, the
# MAGIC    request-time features, and the predicted P(accept)), and
# MAGIC 2. creates data profiles on the inference table (TimeSeries) and on that view (InferenceLog). Each builds
# MAGIC    profile and drift metric tables and a monitoring dashboard, refreshed daily.
# MAGIC
# MAGIC The inference table fills a few minutes to about an hour after the first requests, so run the Lakeshore Bank tab
# MAGIC (or any ranking traffic) first. Re-running is safe: the view is replaced and an existing profile is refreshed.

# COMMAND ----------
dbutils.widgets.text("catalog", "fins_industry_solutions")
dbutils.widgets.text("schema", "")  # blank -> auto-derive nbo_<user>
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
import re as _re
_user = spark.sql("SELECT current_user()").first()[0]
if not schema:
    schema = "nbo_" + _re.sub(r"[^a-z0-9]+", "_", _user.split("@")[0].lower()).strip("_")
PAYLOAD = f"{catalog}.{schema}.nbo_ranker_realtime_payload"
VIEW = f"{catalog}.{schema}.nbo_ranker_realtime_inference_log"
print(PAYLOAD, "->", VIEW)

# COMMAND ----------
# MAGIC %md ## 1 · One row per scored offer
# MAGIC The app sends `dataframe_records` (one record per offer) and the endpoint returns `predictions` in the same order,
# MAGIC so `posexplode` pairs each record with its score.

# COMMAND ----------
import time
deadline = time.time() + 60 * 60
while "request_time" not in [c.name for c in spark.table(PAYLOAD).schema]:
    if time.time() > deadline:
        raise RuntimeError(f"{PAYLOAD} has no rows yet: send ranking traffic, then re-run this notebook.")
    print("waiting for the first inference table rows...")
    time.sleep(60)

RECORD = ("struct<customer_id:string, offer_id:string, product_category:string, base_reward:double, "
          "tier_requirement:double, ctx_goal:string, ctx_credit:string, ctx_income:double, "
          "ctx_card_spend:double, ctx_session_cat_views:double>")
spark.sql(f"""
CREATE OR REPLACE VIEW {VIEW}
COMMENT 'One row per offer scored by nbo-ranker-realtime, unpacked from its inference table for data profiling.'
AS
SELECT
  p.databricks_request_id AS request_id,
  CAST(p.request_time AS TIMESTAMP) AS request_time,
  p.served_entity_id,
  p.execution_duration_ms,
  r.pos AS record_index,
  r.rec.customer_id,
  r.rec.offer_id,
  r.rec.product_category,
  r.rec.base_reward,
  r.rec.tier_requirement,
  r.rec.ctx_goal,
  r.rec.ctx_credit,
  r.rec.ctx_income,
  r.rec.ctx_card_spend,
  r.rec.ctx_session_cat_views,
  element_at(from_json(p.response, 'struct<predictions:array<double>>').predictions, r.pos + 1) AS score
FROM {PAYLOAD} p
LATERAL VIEW posexplode(from_json(p.request, 'struct<dataframe_records:array<{RECORD}>>').dataframe_records) r AS pos, rec
WHERE p.status_code = 200
""")
display(spark.sql(f"SELECT count(*) AS rows, count(DISTINCT request_id) AS requests, max(request_time) AS last FROM {VIEW}"))

# COMMAND ----------
# MAGIC %md ## 2 · Data profiles on the inference table and the inference log
# MAGIC - **`nbo_ranker_realtime_payload`** (the inference table itself): a TimeSeries profile on `request_time`, so the
# MAGIC   table's Quality tab shows request volume, status codes, latency, and the served model over time.
# MAGIC - **`nbo_ranker_realtime_inference_log`** (the view above): an InferenceLog profile, regression on `score` (the
# MAGIC   served P(accept)), tracking score and request-time feature drift per served model, sliced by offer and visitor
# MAGIC   context. Labels arrive later, if ever, so it has no label column.

# COMMAND ----------
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, ResourceDoesNotExist
from databricks.sdk.service.catalog import (
    MonitorCronSchedule, MonitorInferenceLog, MonitorInferenceLogProblemType, MonitorTimeSeries,
)
w = WorkspaceClient()
DAILY = MonitorCronSchedule(quartz_cron_expression="0 0 6 * * ?", timezone_id="UTC")
PROFILES = {
    PAYLOAD: dict(
        time_series=MonitorTimeSeries(timestamp_col="request_time", granularities=["1 hour", "1 day"]),
        slicing_exprs=["status_code", "served_entity_id"],
    ),
    VIEW: dict(
        inference_log=MonitorInferenceLog(
            problem_type=MonitorInferenceLogProblemType.PROBLEM_TYPE_REGRESSION,
            prediction_col="score", timestamp_col="request_time", model_id_col="served_entity_id",
            granularities=["1 hour", "1 day"],
        ),
        slicing_exprs=["product_category", "ctx_goal", "ctx_credit"],
    ),
}
for table, profile in PROFILES.items():
    try:
        monitor = w.quality_monitors.get(table_name=table)
        print(f"{table}: profile exists ({monitor.status})")
    except (NotFound, ResourceDoesNotExist):
        monitor = w.quality_monitors.create(
            table_name=table,
            assets_dir=f"/Workspace/Users/{_user}/nbo_monitoring/{table.split('.')[-1]}",
            output_schema_name=f"{catalog}.{schema}",
            schedule=DAILY,
            **profile,
        )
        print(f"{table}: created profile ({monitor.status})")

# Wait for each profile to become active, then refresh it so its dashboard has data now. A profile allows one
# refresh at a time: creating it queues one, and a scheduled or earlier refresh may still be running, so reuse that
# one instead of starting another (run_refresh fails while a refresh is pending or running).
for table in PROFILES:
    for _ in range(60):
        monitor = w.quality_monitors.get(table_name=table)
        if str(monitor.status).endswith("ACTIVE"):
            break
        time.sleep(10)
    active = [r for r in (w.quality_monitors.list_refreshes(table_name=table).refreshes or [])
              if str(r.state).split(".")[-1] in ("PENDING", "RUNNING")]
    refresh = active[0] if active else w.quality_monitors.run_refresh(table_name=table)
    print(f"{table}: refresh {refresh.refresh_id} {'already ' + str(refresh.state).split('.')[-1].lower() if active else 'started'}, "
          f"dashboard {w.config.host}/dashboardsv3/{monitor.dashboard_id}/published")
