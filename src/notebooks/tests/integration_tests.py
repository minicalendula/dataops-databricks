# Databricks notebook source
# MAGIC %md
# MAGIC # 통합 테스트 3단계 - 결과 검증 (QA/Staging)
# MAGIC
# MAGIC 1. `tests/fixtures/expected.yml`의 레이어별 건수
# MAGIC 2. 비즈니스 규칙 검증 SQL
# MAGIC 3. 파이프라인 이벤트 로그의 expectation 결과 (fail 규칙 위반 0건)
# MAGIC 4. 스키마 계약과 실제 Silver 스키마 일치
# MAGIC
# MAGIC 하나라도 실패하면 예외로 잡을 실패시켜 **Prod 배포를 막습니다.**

# COMMAND ----------

import json
import os
import sys

import yaml

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("env", "")
dbutils.widgets.text("bundle_root", "")
dbutils.widgets.text("pipeline_id", "")
dbutils.widgets.text("schema_suffix", "")

catalog = dbutils.widgets.get("catalog")
bundle_root = dbutils.widgets.get("bundle_root")
pipeline_id = dbutils.widgets.get("pipeline_id")
suffix = dbutils.widgets.get("schema_suffix")
L = {layer: f"{catalog}.{layer}{suffix}" for layer in ("bronze", "silver", "gold", "meta")}   # 레이어 -> 스키마
sys.path.insert(0, os.path.join(bundle_root, "src"))

with open(os.path.join(bundle_root, "tests", "fixtures", "expected.yml"), encoding="utf-8") as f:
    expected = yaml.safe_load(f)

results = []  # (category, name, expected, actual, passed)

# COMMAND ----------

# MAGIC %md ## 1. 건수

# COMMAND ----------

for table, exp in expected["row_counts"].items():
    try:
        layer, name = table.split(".", 1)
        actual = spark.table(f"{L[layer]}.{name}").count()
    except Exception as e:
        actual = f"ERROR: {e.__class__.__name__}"
    results.append(("row_count", table, exp, actual, actual == exp))

# COMMAND ----------

# MAGIC %md ## 2. 비즈니스 규칙

# COMMAND ----------

for chk in expected["checks"]:
    try:
        actual = spark.sql(chk["sql"].format(**L)).first()[0]
    except Exception as e:
        actual = f"ERROR: {e.__class__.__name__}: {e}"[:200]
    ok = actual == chk["expect"] or (isinstance(chk["expect"], float) and isinstance(actual, (int, float)) and abs(actual - chk["expect"]) < 1e-6)
    results.append(("business_rule", chk["name"], chk["expect"], actual, ok))

# COMMAND ----------

# MAGIC %md ## 3. 파이프라인 이벤트 로그 - expectation 결과

# COMMAND ----------

exp_df = spark.sql(f"""
  WITH latest AS (
    SELECT origin.update_id AS update_id FROM event_log('{pipeline_id}')
    WHERE event_type = 'create_update' ORDER BY timestamp DESC LIMIT 1
  ),
  progress AS (
    SELECT explode(from_json(details:flow_progress:data_quality:expectations,
             'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
    FROM event_log('{pipeline_id}')
    WHERE event_type = 'flow_progress' AND origin.update_id = (SELECT update_id FROM latest)
  )
  SELECT e.dataset, e.name, sum(e.passed_records) AS passed, sum(e.failed_records) AS failed
  FROM progress GROUP BY 1, 2 ORDER BY 1, 2
""")
display(exp_df)

# fail 규칙은 위반 시 파이프라인이 실패하므로 여기 도달했다면 0건이어야 한다. 그래도 명시적으로 확인.
fail_rules = {r[0] for r in spark.sql(f"SELECT rule_name FROM {L['meta']}.quality_rules WHERE active AND action = 'fail'").collect()}
for r in exp_df.collect():
    if r["name"] in fail_rules:
        results.append(("expectation_fail_rule", f"{r['dataset']}.{r['name']}", 0, r["failed"], r["failed"] == 0))
results.append(("expectation_metrics", "이벤트 로그에 expectation 지표 존재", True, exp_df.count() > 0, exp_df.count() > 0))

# COMMAND ----------

# MAGIC %md ## 4. 스키마 계약 일치

# COMMAND ----------

from dataops.config import load_table_configs

for cfg in load_table_configs(os.path.join(bundle_root, "conf")):
    if not cfg.active:
        continue
    actual = {f.name: f.dataType.simpleString() for f in spark.table(f"{L['silver']}.{cfg.silver_table}").schema}
    for col in cfg.schema:
        if col.name in (cfg.silver.get("except_columns") or []):
            continue
        a = actual.get(col.name)
        results.append(("schema_contract", f"{cfg.silver_table}.{col.name}", col.type, a, a == col.type.replace(" ", "")))

# COMMAND ----------

# MAGIC %md ## 결과

# COMMAND ----------

res_df = spark.createDataFrame(
    [(c, n, str(e), str(a), bool(p)) for c, n, e, a, p in results],
    "category string, name string, expected string, actual string, passed boolean",
)
display(res_df.orderBy("passed", "category"))

failed = [r for r in results if not r[4]]
print(f"전체 {len(results)}건 / 실패 {len(failed)}건")
if failed:
    raise AssertionError("통합 테스트 실패:\n" + "\n".join(f"- [{c}] {n}: expected={e}, actual={a}" for c, n, e, a, _ in failed))

dbutils.notebook.exit(json.dumps({"total": len(results), "failed": 0}))
