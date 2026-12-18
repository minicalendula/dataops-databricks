# Lakeflow Spark Declarative Pipelines - SILVER (정제)
# 테이블마다:
#   1) <id>_silver_prep  : 스키마 계약 형변환 + 문자열 표준화 + 품질 규칙(expectations)
#   2) silver.<table>    : AUTO CDC로 키 기준 upsert/delete (SCD1 또는 SCD2)
#   3) silver.<table>_quarantine : drop 규칙 위반 행과 위반 규칙명 보관
import sys

from pyspark import pipelines as dp
from pyspark.sql import functions as F

sys.path.append(spark.conf.get("bundle.sourcePath"))

from dataops.pipeline_meta import active_tables, settings, with_expectations  # noqa: E402
from dataops.quality import expectations_by_action, quarantine_condition, violated_rules_expr  # noqa: E402
from dataops.transforms import METADATA_COLUMNS, silver_prepare  # noqa: E402

S = settings(spark)


def define_silver(cfg):
    s = cfg.silver
    bronze_fq = S.fq("bronze", cfg.bronze_table)
    silver_fq = S.fq("silver", s["table"])
    prep_view = f"{cfg.table_id}_silver_prep"
    exp = expectations_by_action(cfg.quality_rules)

    # 1) 정제 + 품질 규칙 ------------------------------------------------------
    def _prep():
        return silver_prepare(spark.readStream.table(bronze_fq), cfg)

    dp.temporary_view(name=prep_view, comment=f"{cfg.table_id} 정제 뷰 (schema v{cfg.schema_version})")(
        with_expectations(exp)(_prep)
    )

    # 2) CDC 적용 대상 ---------------------------------------------------------
    dp.create_streaming_table(
        name=silver_fq,
        comment=f"[Silver] {cfg.description} | keys={s['keys']} | SCD{s['scd_type']} | schema v{cfg.schema_version}",
        table_properties={
            "quality": "silver",
            "dataops.table_id": cfg.table_id,
            "dataops.schema_version": str(cfg.schema_version),
            "delta.enableChangeDataFeed": "true",
        },
        cluster_by_auto=True,
    )

    available = {c.name for c in cfg.schema} | set(METADATA_COLUMNS)
    except_cols = [c for c in (s.get("except_columns") or []) if c in available]
    cdc_args = dict(
        target=silver_fq,
        source=prep_view,
        keys=list(s["keys"]),
        sequence_by=F.col(s["sequence_by"]),
        stored_as_scd_type=int(s["scd_type"]),
    )
    if s.get("delete_condition"):
        cdc_args["apply_as_deletes"] = F.expr(s["delete_condition"])
    if except_cols:
        cdc_args["except_column_list"] = except_cols
    if int(s["scd_type"]) == 2 and s.get("track_history_columns"):
        cdc_args["track_history_column_list"] = list(s["track_history_columns"])
    dp.create_auto_cdc_flow(**cdc_args)

    # 3) 격리(quarantine) ------------------------------------------------------
    cond = quarantine_condition(cfg.quality_rules)
    if cond:
        @dp.table(
            name=S.fq("silver", f"{s['table']}_quarantine"),
            comment=f"[Quarantine] {cfg.table_id} drop 규칙 위반 행",
            table_properties={"quality": "quarantine", "dataops.table_id": cfg.table_id},
        )
        def _quarantine():
            return (
                silver_prepare(spark.readStream.table(bronze_fq), cfg)
                .where(cond)
                .withColumn("_violated_rules", F.expr(violated_rules_expr(cfg.quality_rules)))
                .withColumn("_quarantined_at", F.current_timestamp())
            )


for _cfg in active_tables(spark, S):
    define_silver(_cfg)
