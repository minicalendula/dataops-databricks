# Databricks notebook source
# MAGIC %md
# MAGIC # 운영 데이터 품질 점검 (매 파이프라인 실행 후)
# MAGIC
# MAGIC | 점검 | 기준 | 실패 시 |
# MAGIC |---|---|---|
# MAGIC | Gold 비어 있음 | 행 수 > 0 | 잡 실패 → 알림 |
# MAGIC | Silver 신선도 | 최신 `sequence_by` 값이 `freshness_hours` 이내 | 경고 |
# MAGIC | 격리 비율 | 최근 실행 격리 행 / Bronze 유입 < `max_quarantine_ratio` | 잡 실패 |
# MAGIC | warn 규칙 위반 | 이벤트 로그 집계 | 기록 |
# MAGIC
# MAGIC 결과는 `<catalog>.meta.dq_results`에 누적되어 대시보드/알림에 사용됩니다.

# COMMAND ----------

import json
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("env", "")
dbutils.widgets.text("pipeline_id", "")
dbutils.widgets.text("freshness_hours", "36")
dbutils.widgets.text("max_quarantine_ratio", "0.05")
dbutils.widgets.text("schema_suffix", "")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
pipeline_id = dbutils.widgets.get("pipeline_id")
freshness_hours = float(dbutils.widgets.get("freshness_hours"))
max_q = float(dbutils.widgets.get("max_quarantine_ratio"))
run_ts = datetime.now(timezone.utc)
suffix = dbutils.widgets.get("schema_suffix")
L = {layer: f"{catalog}.{layer}{suffix}" for layer in ("bronze", "silver", "gold", "meta")}

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {L['meta']}.dq_results (
    run_ts TIMESTAMP, env STRING, check_name STRING, target STRING,
    metric DOUBLE, threshold DOUBLE, severity STRING, passed BOOLEAN, detail STRING)
""")
rows = []

# COMMAND ----------

tables = spark.sql(f"SELECT table_id, silver_table, bronze_table, config_json FROM {L['meta']}.table_config WHERE active").collect()
gold = [r.name for r in spark.sql(f"SELECT name FROM {L['meta']}.gold_config WHERE active").collect()]

# Gold 비어 있음
for g in gold:
    n = spark.table(f"{L['gold']}.{g}").count()
    rows.append(("gold_not_empty", f"gold.{g}", float(n), 1.0, "error", n > 0, ""))

# Silver 신선도
for t in tables:
    seq = json.loads(t.config_json)["silver"]["sequence_by"]
    latest = spark.sql(f"SELECT max({seq}) FROM {L['silver']}.{t.silver_table}").first()[0]
    if latest is None:
        rows.append(("silver_freshness", f"silver.{t.silver_table}", None, freshness_hours, "warn", False, "데이터 없음"))
        continue
    age_h = (run_ts.replace(tzinfo=None) - latest).total_seconds() / 3600
    rows.append(("silver_freshness", f"silver.{t.silver_table}", round(age_h, 2), freshness_hours, "warn", age_h <= freshness_hours, f"latest={latest}"))

# 격리 비율 (최근 24시간 유입 기준)
for t in tables:
    qt = f"{L['silver']}.{t.silver_table}_quarantine"
    if not spark.catalog.tableExists(qt):
        continue
    inflow = spark.sql(f"SELECT count(*) FROM {L['bronze']}.{t.bronze_table} WHERE _ingest_ts >= current_timestamp() - INTERVAL 24 HOURS").first()[0]
    quarantined = spark.sql(f"SELECT count(*) FROM {qt} WHERE _quarantined_at >= current_timestamp() - INTERVAL 24 HOURS").first()[0]
    ratio = (quarantined / inflow) if inflow else 0.0
    rows.append(("quarantine_ratio", qt, round(ratio, 4), max_q, "error", ratio <= max_q, f"{quarantined}/{inflow}"))

# COMMAND ----------

# warn 규칙 위반 집계 (최근 업데이트)
if pipeline_id:
    warn_df = spark.sql(f"""
      WITH latest AS (
        SELECT origin.update_id AS update_id FROM event_log('{pipeline_id}')
        WHERE event_type = 'create_update' ORDER BY timestamp DESC LIMIT 1)
      SELECT e.dataset, e.name, sum(e.failed_records) failed, sum(e.passed_records) passed FROM (
        SELECT explode(from_json(details:flow_progress:data_quality:expectations,
          'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) e
        FROM event_log('{pipeline_id}')
        WHERE event_type = 'flow_progress' AND origin.update_id = (SELECT update_id FROM latest)) GROUP BY 1, 2""")
    for r in warn_df.collect():
        total = (r.failed or 0) + (r.passed or 0)
        rate = (r.failed or 0) / total if total else 0.0
        rows.append(("expectation_rate", f"{r.dataset}.{r.name}", round(rate, 4), None, "info", True, f"failed={r.failed}"))

# COMMAND ----------

df = spark.createDataFrame(
    [(run_ts, env, *r) for r in rows],
    "run_ts timestamp, env string, check_name string, target string, metric double, threshold double, severity string, passed boolean, detail string",
)
df.write.mode("append").saveAsTable(f"{L['meta']}.dq_results")
display(df.orderBy("passed", "severity"))

errors = [r for r in rows if r[4] == "error" and not r[5]]
if errors:
    raise AssertionError("데이터 품질 점검 실패:\n" + "\n".join(f"- {r[0]} {r[1]}: {r[2]} (기준 {r[3]}) {r[6]}" for r in errors))
