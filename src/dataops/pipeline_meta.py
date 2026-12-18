"""파이프라인 실행 시점에 메타 테이블에서 활성 테이블 정의를 읽는다.

메타 테이블은 메타 자동 구성 잡이 Git의 YAML로부터 채운다.
흐름: Git(conf/*.yml) --meta_setup_job--> {catalog}.meta.* --pipeline--> bronze/silver/gold
"""
from __future__ import annotations

import json
from dataclasses import dataclass

from dataops.config import GoldTableConfig, QualityRule, TableConfig, parse_table_config


@dataclass(frozen=True)
class PipelineSettings:
    env: str
    catalog: str
    meta_schema: str
    schema_suffix: str = ""

    def schema(self, layer: str) -> str:
        """레이어 이름 -> 실제 스키마 이름 (dev: silver_jdoe, qa/prod: silver)."""
        return f"{layer}{self.schema_suffix}"

    def fq(self, layer: str, table: str) -> str:
        return f"{self.catalog}.{self.schema(layer)}.{table}"

    def ref(self, layer_dot_table: str) -> str:
        """'silver.sales_orders' 형태 참조 -> 완전한 이름."""
        layer, table = layer_dot_table.split(".", 1)
        return self.fq(layer, table)

    def landing_path(self, subdir: str, volume: str = "landing") -> str:
        return f"/Volumes/{self.catalog}/{self.schema('bronze')}/{volume}/{subdir}"


def settings(spark) -> PipelineSettings:
    return PipelineSettings(
        env=spark.conf.get("dataops.env"),
        catalog=spark.conf.get("dataops.catalog"),
        meta_schema=spark.conf.get("dataops.meta_schema", "meta"),
        schema_suffix=spark.conf.get("dataops.schema_suffix", ""),
    )


def active_tables(spark, s: PipelineSettings) -> list[TableConfig]:
    rows = (
        spark.read.table(s.fq(s.meta_schema, "table_config"))
        .where("active")
        .select("table_id", "config_json")
        .orderBy("table_id")
        .collect()
    )
    return [parse_table_config(json.loads(r.config_json), source=f"meta:{r.table_id}") for r in rows]


def active_gold(spark, s: PipelineSettings) -> list[GoldTableConfig]:
    rows = spark.read.table(s.fq(s.meta_schema, "gold_config")).where("active").orderBy("name").collect()
    return [
        GoldTableConfig(
            name=r.name,
            description=r.description or "",
            function=r.function,
            inputs=json.loads(r.inputs_json),
            active=True,
            quality_rules=[QualityRule(**x) for x in json.loads(r.rules_json or "[]")],
        )
        for r in rows
    ]


def with_expectations(exp: dict[str, dict[str, str]]):
    """expectations_by_action() 결과를 Lakeflow expectation 데코레이터로 적용한다."""
    from pyspark import pipelines as dp

    def deco(fn):
        if exp.get("warn"):
            fn = dp.expect_all(exp["warn"])(fn)
        if exp.get("drop"):
            fn = dp.expect_all_or_drop(exp["drop"])(fn)
        if exp.get("fail"):
            fn = dp.expect_all_or_fail(exp["fail"])(fn)
        return fn

    return deco
