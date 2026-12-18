# Databricks notebook source
# MAGIC %md
# MAGIC # 01. 메타 자동 구성 - Dev
# MAGIC
# MAGIC - 카탈로그 `dataops_dev` 생성 (없으면)
# MAGIC - 개발자 그룹에 카탈로그 ALL PRIVILEGES
# MAGIC - 샘플 데이터 적재 허용 (`seed_sample_data` 위젯)
# MAGIC - 개발자가 직접 실행하거나 `databricks bundle run meta_setup_job -t dev`로 실행

# COMMAND ----------

# MAGIC %run ./00_meta_setup_common

# COMMAND ----------

dbutils.widgets.text("bundle_root", "", "번들 루트 (${workspace.file_path})")
dbutils.widgets.text("git_sha", "manual", "Git 커밋 SHA")
dbutils.widgets.dropdown("seed_sample_data", "true", ["true", "false"], "샘플 데이터 적재")
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"], "Dry run (SQL만 출력)")
dbutils.widgets.text("schema_suffix", "", "스키마 접미사 (예: _jdoe, 비우면 현재 사용자)")

ENV = "dev"
bundle_root = dbutils.widgets.get("bundle_root")
if not bundle_root:
    # 대화형 실행: 노트북 위치(.../src/notebooks/meta)에서 번들 루트를 역산
    nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    bundle_root = "/Workspace" + nb_path.split("/src/notebooks/meta")[0]
schema_suffix = dbutils.widgets.get("schema_suffix")
if not schema_suffix:
    # 번들의 ${workspace.current_user.short_name}과 같은 규칙: 이메일 @ 앞부분, 영숫자 외 문자는 _
    import re
    user = spark.sql("SELECT current_user()").first()[0]
    schema_suffix = "_" + re.sub(r"[^a-zA-Z0-9]", "_", user.split("@")[0]).lower()
print(f"bundle_root = {bundle_root}, schema_suffix = {schema_suffix}")

# COMMAND ----------

counts = run_meta_setup(
    env=ENV,
    bundle_root=bundle_root,
    git_sha=dbutils.widgets.get("git_sha"),
    dry_run=dbutils.widgets.get("dry_run") == "true",
    allow_seed=dbutils.widgets.get("seed_sample_data") == "true",
    schema_suffix=schema_suffix,
)

# COMMAND ----------

# MAGIC %md ### 결과 확인

# COMMAND ----------

meta_schema = f"dataops_dev.meta{schema_suffix}"
display(spark.sql(f"SELECT table_id, bronze_table, silver_table, scd_type, schema_version, active, git_sha, updated_at FROM {meta_schema}.table_config ORDER BY table_id"))
display(spark.sql(f"SELECT * FROM {meta_schema}.deployment_log ORDER BY deployed_at DESC LIMIT 5"))

dbutils.notebook.exit(json.dumps({"env": ENV, **counts}))
