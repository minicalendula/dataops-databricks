# Databricks notebook source
# MAGIC %md
# MAGIC # 통합 테스트 1단계 - 픽스처 적재
# MAGIC 랜딩 볼륨의 테스트 대상 폴더를 비우고 `tests/fixtures`의 파일을 복사합니다.
# MAGIC **Prod에서는 실행할 수 없습니다.**

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("env", "")
dbutils.widgets.text("bundle_root", "")
dbutils.widgets.text("schema_suffix", "")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
bundle_root = dbutils.widgets.get("bundle_root")

if env == "prod" or catalog.endswith("_prod"):
    raise RuntimeError("픽스처 적재는 운영 환경에서 금지됩니다.")

# COMMAND ----------

import os

fixtures = os.path.join(bundle_root, "tests", "fixtures")
landing = f"/Volumes/{catalog}/bronze{dbutils.widgets.get('schema_suffix')}/landing"
copied = 0
for root, _, files in os.walk(fixtures):
    rel = os.path.relpath(root, fixtures)
    data_files = [f for f in files if f.endswith((".json", ".csv", ".parquet"))]
    if rel == "." or not data_files:
        continue
    target = f"{landing}/{rel}"
    dbutils.fs.rm(target, recurse=True)   # full refresh 시 픽스처만 읽히도록 초기화
    dbutils.fs.mkdirs(target)
    for f in sorted(data_files):
        dbutils.fs.cp(f"file:{os.path.join(root, f)}", f"{target}/{f}")
        copied += 1
        print(f"copied {rel}/{f}")

assert copied > 0, f"픽스처 파일이 없습니다: {fixtures}"
dbutils.notebook.exit(str(copied))
