# Lakeflow Spark Declarative Pipelines - BRONZE (원시)
# 메타 테이블의 활성 테이블마다 Auto Loader 스트리밍 테이블을 자동 생성한다.
# - 원본은 변경하지 않고 그대로 적재 (+ 감사 컬럼 _source_file, _ingest_ts)
# - 새 컬럼은 자동 추가(addNewColumns), 타입 불일치 값은 _rescued_data로 보존
import sys

from pyspark import pipelines as dp

sys.path.append(spark.conf.get("bundle.sourcePath"))

from dataops.pipeline_meta import active_tables, settings  # noqa: E402
from dataops.transforms import add_ingest_metadata  # noqa: E402

S = settings(spark)


def define_bronze(cfg):
    b = cfg.bronze
    source_path = S.landing_path(b["source_subdir"])
    props = {
        "quality": "bronze",
        "dataops.table_id": cfg.table_id,
        "dataops.owner": cfg.owner,
        # 운영 Bronze는 원본 파일 보존 기간이 지나면 재적재가 불가능하므로 full refresh를 막는다
        "pipelines.reset.allowed": "false" if S.env == "prod" else "true",
    }

    @dp.table(
        name=S.fq("bronze", b["table"]),
        comment=f"[Bronze] {cfg.description} (source: {b['source_subdir']})",
        table_properties=props,
        cluster_by_auto=True,
    )
    def _bronze():
        reader = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", b["source_format"])
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        )
        for k, v in (b.get("options") or {}).items():
            reader = reader.option(k, str(v))
        return add_ingest_metadata(reader.load(source_path))


for _cfg in active_tables(spark, S):
    define_bronze(_cfg)
