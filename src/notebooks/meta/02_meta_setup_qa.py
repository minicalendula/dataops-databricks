# Databricks notebook source
# MAGIC %md
# MAGIC # 02. 메타 자동 구성 - Test(QA) / Staging
# MAGIC
# MAGIC - CD 워크플로가 main 머지 후 `sp-dataops-qa`로 실행
# MAGIC - 샘플 데이터는 적재하지 않음 (통합 테스트 잡이 픽스처를 적재)
# MAGIC - 사람에게는 읽기 권한만 부여
# MAGIC - **스키마 드리프트 점검**: 레지스트리에 등록된 이전 버전과 비교해 파괴적 변경을 리포트

# COMMAND ----------

# MAGIC %run ./00_meta_setup_common

# COMMAND ----------

dbutils.widgets.text("bundle_root", "", "번들 루트")
dbutils.widgets.text("git_sha", "manual", "Git 커밋 SHA")
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"], "Dry run")

ENV = "qa"
bundle_root = dbutils.widgets.get("bundle_root")
git_sha = dbutils.widgets.get("git_sha")
assert bundle_root, "QA는 번들 잡으로만 실행합니다 (bundle_root 필요)"

# COMMAND ----------

# MAGIC %md ### 사전 점검: 이전 등록 스키마 대비 변경 리포트

# COMMAND ----------

conf_dir = init_paths(bundle_root)
from dataops.config import ColumnSpec, load_table_configs
from dataops.schema import compare_schemas

catalog = "dataops_qa"
report = []
if spark.catalog.tableExists(f"{catalog}.meta.schema_registry"):
    latest = {
        r.table_id: r
        for r in spark.sql(f"""
            SELECT table_id, schema_version, columns_json FROM (
              SELECT *, row_number() OVER (PARTITION BY table_id ORDER BY schema_version DESC) rn
              FROM {catalog}.meta.schema_registry) WHERE rn = 1""").collect()
    }
    for t in load_table_configs(conf_dir):
        prev = latest.get(t.table_id)
        if not prev or prev.schema_version == t.schema_version:
            continue
        old = [ColumnSpec(**c) for c in json.loads(prev.columns_json)]
        for ch in compare_schemas(old, t.schema):
            report.append((t.table_id, prev.schema_version, t.schema_version, ch.kind, ch.column, ch.detail, ch.breaking))

if report:
    display(spark.createDataFrame(report, "table_id string, from_v int, to_v int, kind string, column string, detail string, breaking boolean"))
    breaking = [r for r in report if r[-1]]
    if breaking:
        # CI(check_schema_compat.py)가 PR 단계에서 이미 승인 라벨을 확인했으므로 여기서는 경고만 남긴다.
        # 파괴적 변경이 있는 Silver 테이블은 통합 테스트 잡이 full refresh로 재구성한다.
        print(f"경고: 파괴적 스키마 변경 {len(breaking)}건 - full refresh 대상")
else:
    print("스키마 버전 변경 없음")

# COMMAND ----------

counts = run_meta_setup(env=ENV, bundle_root=bundle_root, git_sha=git_sha,
                        dry_run=dbutils.widgets.get("dry_run") == "true", allow_seed=False)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"env": ENV, "schema_changes": len(report), **counts}))
