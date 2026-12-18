# Databricks notebook source
# MAGIC %md
# MAGIC # 00. 메타 자동 구성 - 공통 라이브러리
# MAGIC
# MAGIC 환경별 노트북(`01_meta_setup_dev`, `02_meta_setup_qa`, `03_meta_setup_prod`)이 `%run`으로 불러 쓰는 함수 모음입니다.
# MAGIC 이 노트북은 단독으로 실행하지 않습니다.
# MAGIC
# MAGIC | 단계 | 함수 | 내용 |
# MAGIC |---|---|---|
# MAGIC | 1 | `load_metadata` | Git의 `conf/` YAML 로딩·검증 |
# MAGIC | 2 | `ensure_catalog_and_schemas` | 카탈로그·스키마·태그 |
# MAGIC | 3 | `ensure_landing_volume` | 랜딩 볼륨과 소스별 폴더 |
# MAGIC | 4 | `ensure_meta_tables` | 메타 테이블 DDL |
# MAGIC | 5 | `sync_metadata` | YAML → 메타 테이블 MERGE, 스키마 레지스트리 이력 |
# MAGIC | 6 | `apply_grants` | 권한 부여 |
# MAGIC | 7 | `log_deployment` | 배포 이력 기록 |
# MAGIC
# MAGIC 모든 단계는 **멱등**입니다. 매 배포마다 다시 실행해도 결과가 같습니다.

# COMMAND ----------

import hashlib
import json
import os
import sys
from dataclasses import asdict
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T


def init_paths(bundle_root: str) -> str:
    """번들 루트 기준으로 src를 import 경로에 추가하고 conf 디렉터리를 반환한다."""
    src = os.path.join(bundle_root, "src")
    if src not in sys.path:
        sys.path.insert(0, src)
    return os.path.join(bundle_root, "conf")


def q(name: str) -> str:
    """식별자 백틱 인용."""
    return f"`{name.replace('`', '``')}`"


def sch(env_cfg: dict, layer: str) -> str:
    """레이어 -> 실제 스키마 이름. dev는 개발자별 접미사(_jdoe)로 격리, qa/prod는 접미사 없음."""
    return f"{layer}{env_cfg.get('schema_suffix', '')}"


def fq(env_cfg: dict, layer: str, table: str = "") -> str:
    base = f"{q(env_cfg['catalog'])}.{q(sch(env_cfg, layer))}"
    return f"{base}.{q(table)}" if table else base


def sql(stmt: str, dry_run: bool = False):
    print(("[DRY-RUN] " if dry_run else "") + stmt.strip().splitlines()[0][:160])
    if not dry_run:
        return spark.sql(stmt)


# COMMAND ----------

# MAGIC %md ## 1. 메타데이터 로딩

# COMMAND ----------


def load_metadata(conf_dir: str, env: str) -> dict:
    from dataops.config import load_env_config, load_gold_configs, load_table_configs

    env_cfg = load_env_config(conf_dir, env)
    tables = load_table_configs(conf_dir)
    gold = load_gold_configs(conf_dir)

    from dataops.gold_logic import REGISTRY

    unknown = [g.function for g in gold if g.function not in REGISTRY]
    if unknown:
        raise ValueError(f"gold_tables.yml에 정의됐지만 구현이 없는 함수: {unknown}")

    print(f"환경={env} 카탈로그={env_cfg['catalog']} 테이블={len(tables)} Gold={len(gold)}")
    return {"env": env_cfg, "tables": tables, "gold": gold}


# COMMAND ----------

# MAGIC %md ## 2. 카탈로그 · 스키마

# COMMAND ----------


def ensure_catalog_and_schemas(env_cfg: dict, dry_run: bool = False):
    cat = env_cfg["catalog"]
    if env_cfg.get("manage_catalog"):
        root = env_cfg.get("catalog_storage_root")
        loc = f" MANAGED LOCATION '{root}'" if root else ""
        sql(f"CREATE CATALOG IF NOT EXISTS {q(cat)}{loc} COMMENT 'DataOps {env_cfg['env']} catalog'", dry_run)
    else:
        exists = spark.sql(f"SHOW CATALOGS LIKE '{cat}'").count() > 0
        if not exists:
            raise RuntimeError(f"카탈로그 {cat}이 없습니다. 운영 카탈로그는 플랫폼팀이 사전 생성해야 합니다.")

    def tags_sql(tags: dict) -> str:
        return ", ".join(f"'{k}' = '{v}'" for k, v in tags.items())

    tags = env_cfg.get("tags", {})
    if tags:
        sql(f"ALTER CATALOG {q(cat)} SET TAGS ({tags_sql(tags)})", dry_run)

    comments = {
        "bronze": "원시 데이터 (Auto Loader 수집, 변경 없음)",
        "silver": "정제 데이터 (스키마 계약 적용, 품질 검증, CDC 반영)",
        "gold": "큐레이션 데이터 (비즈니스 집계, 분석/BI 제공)",
        "meta": "DataOps 메타데이터 (파이프라인 구성, 품질 규칙, 스키마 레지스트리, 배포 이력)",
    }
    for s in env_cfg["schemas"]:
        sql(f"CREATE SCHEMA IF NOT EXISTS {fq(env_cfg, s)} COMMENT '{comments.get(s, s)}'", dry_run)
        sql(f"ALTER SCHEMA {fq(env_cfg, s)} SET TAGS ({tags_sql(dict(tags, layer=s))})", dry_run)


# COMMAND ----------

# MAGIC %md ## 3. 랜딩 볼륨

# COMMAND ----------


def ensure_landing_volume(env_cfg: dict, tables: list, dry_run: bool = False) -> str:
    cat, vol = env_cfg["catalog"], env_cfg["landing_volume"]
    sql(f"CREATE VOLUME IF NOT EXISTS {fq(env_cfg, 'bronze', vol)} COMMENT '소스 시스템 랜딩 영역'", dry_run)
    base = f"/Volumes/{cat}/{sch(env_cfg, 'bronze')}/{vol}"
    if not dry_run:
        for t in tables:
            dbutils.fs.mkdirs(f"{base}/{t.bronze['source_subdir']}")
        # Auto Loader 스키마/체크포인트 보관용
        dbutils.fs.mkdirs(f"{base}/_schemas")
    return base


# COMMAND ----------

# MAGIC %md ## 4. 메타 테이블

# COMMAND ----------

META_DDL = {
    "table_config": """
        table_id STRING NOT NULL, domain STRING, description STRING, owner STRING,
        bronze_table STRING, silver_table STRING, scd_type INT,
        schema_version INT, active BOOLEAN,
        config_json STRING COMMENT 'parse_table_config()로 복원 가능한 전체 정의',
        config_hash STRING, git_sha STRING, updated_at TIMESTAMP,
        CONSTRAINT pk_table_config PRIMARY KEY (table_id)""",
    "quality_rules": """
        table_id STRING NOT NULL, layer STRING NOT NULL, rule_name STRING NOT NULL,
        expr STRING, action STRING, active BOOLEAN, git_sha STRING, updated_at TIMESTAMP""",
    "schema_registry": """
        table_id STRING NOT NULL, schema_version INT NOT NULL, columns_json STRING,
        ddl STRING, git_sha STRING, registered_at TIMESTAMP""",
    "gold_config": """
        name STRING NOT NULL, description STRING, function STRING, inputs_json STRING,
        rules_json STRING, active BOOLEAN, git_sha STRING, updated_at TIMESTAMP""",
    "deployment_log": """
        deployed_at TIMESTAMP, env STRING, git_sha STRING, deployed_by STRING,
        tables_active INT, gold_active INT, status STRING, message STRING""",
}


def ensure_meta_tables(env_cfg: dict, dry_run: bool = False):
    for name, cols in META_DDL.items():
        sql(
            f"CREATE TABLE IF NOT EXISTS {fq(env_cfg, 'meta', name)} ({cols}) "
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.feature.allowColumnDefaults' = 'supported')",
            dry_run,
        )


# COMMAND ----------

# MAGIC %md ## 5. 메타데이터 동기화 (YAML → 메타 테이블)

# COMMAND ----------


def _hash(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()[:16]


def _config_to_raw(t) -> dict:
    """TableConfig -> YAML 원형 dict (파이프라인이 parse_table_config로 복원)."""
    d = asdict(t)
    return d


def sync_metadata(meta: dict, git_sha: str, dry_run: bool = False) -> dict:
    from dataops.schema import ddl

    env_cfg = meta["env"]
    now = datetime.now(timezone.utc)

    cfg_rows, rule_rows, schema_rows = [], [], []
    for t in meta["tables"]:
        raw = _config_to_raw(t)
        cfg_rows.append((
            t.table_id, t.domain, t.description, t.owner, t.bronze_table, t.silver_table,
            int(t.silver["scd_type"]), t.schema_version, t.active,
            json.dumps(raw, ensure_ascii=False), _hash(raw), git_sha, now,
        ))
        for r in t.quality_rules:
            rule_rows.append((t.table_id, "silver", r.name, r.expr, r.action, True, git_sha, now))
        schema_rows.append((
            t.table_id, t.schema_version,
            json.dumps([asdict(c) for c in t.schema], ensure_ascii=False), ddl(t.schema), git_sha, now,
        ))

    gold_rows = []
    for g in meta["gold"]:
        gold_rows.append((
            g.name, g.description, g.function, json.dumps(g.inputs),
            json.dumps([asdict(r) for r in g.quality_rules], ensure_ascii=False), g.active, git_sha, now,
        ))
        for r in g.quality_rules:
            rule_rows.append((g.name, "gold", r.name, r.expr, r.action, True, git_sha, now))

    if dry_run:
        print(f"[DRY-RUN] table_config {len(cfg_rows)}건, rules {len(rule_rows)}건, schema {len(schema_rows)}건, gold {len(gold_rows)}건")
        return {"tables": len(cfg_rows), "gold": len(gold_rows)}

    def tmp(rows, table):
        target_schema = spark.table(fq(env_cfg, "meta", table)).schema
        nullable = T.StructType([T.StructField(f.name, f.dataType, True) for f in target_schema.fields])
        df = spark.createDataFrame(rows, nullable)
        view = f"_src_{table}"
        df.createOrReplaceTempView(view)
        return view

    # table_config: 변경된 정의만 갱신(config_hash 비교), YAML에서 사라진 테이블은 비활성화
    v = tmp(cfg_rows, "table_config")
    spark.sql(f"""
        MERGE INTO {fq(env_cfg, 'meta', 'table_config')} t
        USING {v} s ON t.table_id = s.table_id
        WHEN MATCHED AND t.config_hash <> s.config_hash THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t.active THEN UPDATE SET t.active = false, t.updated_at = current_timestamp(), t.git_sha = '{git_sha}'
    """)

    # quality_rules: 현재 정의로 전체 동기화 (삭제된 규칙은 active=false로 이력 보존)
    v = tmp(rule_rows, "quality_rules")
    spark.sql(f"""
        MERGE INTO {fq(env_cfg, 'meta', 'quality_rules')} t
        USING {v} s ON t.table_id = s.table_id AND t.layer = s.layer AND t.rule_name = s.rule_name
        WHEN MATCHED AND (t.expr <> s.expr OR t.action <> s.action OR NOT t.active) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t.active THEN UPDATE SET t.active = false, t.updated_at = current_timestamp()
    """)

    # schema_registry: 새 버전만 추가 (append-only 이력)
    v = tmp(schema_rows, "schema_registry")
    spark.sql(f"""
        MERGE INTO {fq(env_cfg, 'meta', 'schema_registry')} t
        USING {v} s ON t.table_id = s.table_id AND t.schema_version = s.schema_version
        WHEN NOT MATCHED THEN INSERT *
    """)

    v = tmp(gold_rows, "gold_config")
    spark.sql(f"""
        MERGE INTO {fq(env_cfg, 'meta', 'gold_config')} t
        USING {v} s ON t.name = s.name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t.active THEN UPDATE SET t.active = false, t.updated_at = current_timestamp()
    """)

    active_t = spark.table(fq(env_cfg, "meta", "table_config")).where("active").count()
    active_g = spark.table(fq(env_cfg, "meta", "gold_config")).where("active").count()
    print(f"동기화 완료: 활성 테이블 {active_t}, 활성 Gold {active_g}")
    return {"tables": active_t, "gold": active_g}


# COMMAND ----------

# MAGIC %md ## 6. 권한

# COMMAND ----------


def apply_grants(env_cfg: dict, dry_run: bool = False):
    cat = env_cfg["catalog"]
    grants = env_cfg.get("grants", {})
    for principal, privs in (grants.get("catalog") or {}).items():
        sql(f"GRANT {', '.join(privs)} ON CATALOG {q(cat)} TO {q(principal)}", dry_run)
    for schema, mapping in (grants.get("schemas") or {}).items():
        for principal, privs in mapping.items():
            if "USE CATALOG" not in str(grants.get("catalog", {}).get(principal, [])):
                sql(f"GRANT USE CATALOG ON CATALOG {q(cat)} TO {q(principal)}", dry_run)
            sql(f"GRANT {', '.join(privs)} ON SCHEMA {fq(env_cfg, schema)} TO {q(principal)}", dry_run)


# COMMAND ----------

# MAGIC %md ## 7. 배포 이력

# COMMAND ----------


def log_deployment(env_cfg: dict, git_sha: str, counts: dict, status: str, message: str = "", dry_run: bool = False):
    if dry_run:
        return
    user = spark.sql("SELECT current_user()").first()[0]
    spark.createDataFrame(
        [(datetime.now(timezone.utc), env_cfg["env"], git_sha, user, counts.get("tables", 0), counts.get("gold", 0), status, message[:2000])],
        spark.table(fq(env_cfg, "meta", "deployment_log")).schema,
    ).write.mode("append").saveAsTable(fq(env_cfg, "meta", "deployment_log"))


# COMMAND ----------

# MAGIC %md ## 8. 샘플 데이터 (Dev 전용)

# COMMAND ----------


def seed_sample_data(landing_base: str):
    """Dev 개발용 소량 샘플을 랜딩 볼륨에 기록한다."""
    orders = [
        {"order_id": "O-1001", "customer_id": "C-001", "order_date": "2026-12-01", "product_id": "P-10", "quantity": 2, "unit_price": "15000.00", "discount_pct": "10.00", "channel": "ONLINE", "op": "I", "updated_at": "2026-12-01T09:00:00"},
        {"order_id": "O-1002", "customer_id": "C-002", "order_date": "2026-12-01", "product_id": "P-11", "quantity": 1, "unit_price": "320000.00", "discount_pct": None, "channel": "STORE", "op": "I", "updated_at": "2026-12-01T10:00:00"},
        {"order_id": "O-1003", "customer_id": None, "order_date": "2026-12-02", "product_id": "P-10", "quantity": 1, "unit_price": "15000.00", "discount_pct": None, "channel": "ONLINE", "op": "I", "updated_at": "2026-12-02T11:00:00"},
    ]
    dbutils.fs.put(
        f"{landing_base}/erp/sales_orders/sample_{datetime.now():%Y%m%d%H%M%S}.json",
        "\n".join(json.dumps(o, ensure_ascii=False) for o in orders),
        overwrite=True,
    )
    customers = "customer_id,customer_name,email,segment,region,updated_at\n" \
                "C-001,한빛전자,buyer@hanbit.example,ENTERPRISE,SEOUL,2026-11-30T00:00:00\n" \
                "C-002,가람상사,ops@garam.example,SMB,BUSAN,2026-11-30T00:00:00\n"
    dbutils.fs.put(f"{landing_base}/crm/customers/sample_{datetime.now():%Y%m%d%H%M%S}.csv", customers, overwrite=True)
    print("샘플 데이터 적재 완료")


# COMMAND ----------


def run_meta_setup(env: str, bundle_root: str, git_sha: str, dry_run: bool = False,
                   allow_seed: bool = False, schema_suffix: str = ""):
    """환경별 노트북이 호출하는 진입점."""
    conf_dir = init_paths(bundle_root)
    meta = load_metadata(conf_dir, env)
    env_cfg = meta["env"]
    if schema_suffix and env != "dev":
        raise ValueError("schema_suffix는 dev 환경에서만 사용합니다.")
    env_cfg["schema_suffix"] = schema_suffix
    print(f"스키마: {[sch(env_cfg, s) for s in env_cfg['schemas']]}")
    counts = {}
    try:
        ensure_catalog_and_schemas(env_cfg, dry_run)
        base = ensure_landing_volume(env_cfg, meta["tables"], dry_run)
        ensure_meta_tables(env_cfg, dry_run)
        counts = sync_metadata(meta, git_sha, dry_run)
        apply_grants(env_cfg, dry_run)
        if allow_seed and env_cfg.get("seed_sample_data") and not dry_run:
            seed_sample_data(base)
        log_deployment(env_cfg, git_sha, counts, "SUCCESS", dry_run=dry_run)
    except Exception as e:  # 실패도 이력에 남긴다
        try:
            log_deployment(env_cfg, git_sha, counts, "FAILED", str(e), dry_run=dry_run)
        finally:
            raise
    return counts
