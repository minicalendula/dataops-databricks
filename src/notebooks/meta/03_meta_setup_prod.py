# Databricks notebook source
# MAGIC %md
# MAGIC # 03. 메타 자동 구성 - Prod
# MAGIC
# MAGIC 안전장치
# MAGIC 1. **CD 전용**: `git_sha`가 비어 있거나 `manual`이면 중단 (사람의 수동 실행 차단)
# MAGIC 2. **QA 선행 검증**: 같은 `git_sha`가 QA `deployment_log`에 SUCCESS로 있어야 진행
# MAGIC 3. 카탈로그는 생성하지 않고 존재만 확인 (`manage_catalog: false`)
# MAGIC 4. 샘플 데이터 적재 금지
# MAGIC 5. 실행 계정이 운영 서비스 프린시펄인지 확인

# COMMAND ----------

# MAGIC %run ./00_meta_setup_common

# COMMAND ----------

dbutils.widgets.text("bundle_root", "", "번들 루트")
dbutils.widgets.text("git_sha", "", "Git 커밋 SHA (CD가 주입)")
dbutils.widgets.text("expected_principal", "", "운영 서비스 프린시펄 Application ID (선택)")
dbutils.widgets.text("qa_catalog", "dataops_qa", "QA 검증 확인용 카탈로그")

ENV = "prod"
bundle_root = dbutils.widgets.get("bundle_root")
git_sha = dbutils.widgets.get("git_sha").strip()

# COMMAND ----------

# MAGIC %md ### 안전장치 점검

# COMMAND ----------

if not bundle_root:
    raise RuntimeError("Prod 메타 구성은 번들 잡으로만 실행합니다.")
if git_sha in ("", "manual"):
    raise RuntimeError("Prod 메타 구성은 CD 파이프라인에서 커밋 SHA와 함께만 실행할 수 있습니다.")

current = spark.sql("SELECT current_user()").first()[0]
expected = dbutils.widgets.get("expected_principal").strip()
if expected and current != expected:
    raise RuntimeError(f"실행 계정 불일치: {current} (기대값 {expected})")

# QA 선행 검증: 같은 메타스토어를 공유하므로 운영 SP에 QA meta.deployment_log 읽기 권한(SELECT)만 부여해 둔다.
qa_catalog = dbutils.widgets.get("qa_catalog")
try:
    qa_ok = spark.sql(f"""
        SELECT count(*) FROM {qa_catalog}.meta.deployment_log
        WHERE git_sha = '{git_sha}' AND status = 'SUCCESS'""").first()[0] > 0
except Exception as e:
    raise RuntimeError(f"QA 배포 이력을 확인할 수 없습니다: {e}")
if not qa_ok:
    raise RuntimeError(f"커밋 {git_sha[:12]}는 QA에서 검증된 이력이 없습니다. QA를 먼저 통과해야 합니다.")
print(f"안전장치 통과: 실행계정={current}, 커밋={git_sha[:12]} (QA 검증됨)")

# COMMAND ----------

counts = run_meta_setup(env=ENV, bundle_root=bundle_root, git_sha=git_sha, dry_run=False, allow_seed=False)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"env": ENV, "git_sha": git_sha, **counts}))
