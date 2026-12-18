"""픽스처 -> Silver(정제/품질/CDC 근사) -> Gold 를 로컬에서 재현해 expected.yml 기대값을 검증한다.

Lakeflow AUTO CDC 자체는 QA 통합 테스트에서 검증하고, 여기서는 같은 변환/품질/Gold 함수가
픽스처에 대해 기대값을 내는지만 빠르게 확인한다 (기대값 파일의 오류를 PR 단계에서 발견).
"""
import os

import pytest
import yaml
from pyspark.sql import Window
from pyspark.sql import functions as F

from dataops.config import load_table_configs
from dataops.gold_logic import customer_sales_360, daily_sales_summary
from dataops.quality import expectations_by_action, quarantine_condition
from dataops.transforms import silver_prepare

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
FIX = os.path.join(ROOT, "tests", "fixtures")


@pytest.fixture(scope="module")
def flow(spark, conf_dir):
    cfgs = {c.table_id: c for c in load_table_configs(conf_dir)}
    raw = {
        "sales_orders": spark.read.json(os.path.join(FIX, "erp", "sales_orders")),
        "customers": spark.read.option("header", "true").csv(os.path.join(FIX, "crm", "customers")),
    }
    out = {}
    for tid, df in raw.items():
        cfg = cfgs[tid]
        out[f"bronze.{cfg.bronze_table}"] = df
        prep = silver_prepare(df, cfg)
        exp = expectations_by_action(cfg.quality_rules)
        for e in exp["fail"].values():
            assert prep.where(f"NOT coalesce(({e}), false)").count() == 0, f"fail 규칙 위반: {e}"
        cond = quarantine_condition(cfg.quality_rules)
        out[f"silver.{cfg.silver_table}_quarantine"] = prep.where(cond)
        clean = prep.where(f"NOT ({cond})")
        keys, seq = cfg.silver["keys"], cfg.silver["sequence_by"]
        if int(cfg.silver["scd_type"]) == 1:
            w = Window.partitionBy(*keys).orderBy(F.col(seq).desc())
            latest = clean.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
            if cfg.silver.get("delete_condition"):
                latest = latest.where(f"NOT ({cfg.silver['delete_condition']})")
            out[f"silver.{cfg.silver_table}"] = latest
        else:
            w = Window.partitionBy(*keys).orderBy(seq)
            out[f"silver.{cfg.silver_table}"] = clean.withColumn("__START_AT", F.col(seq)).withColumn(
                "__END_AT", F.lead(seq).over(w)
            )
    out["gold.daily_sales_summary"] = daily_sales_summary(out["silver.sales_orders"])
    out["gold.customer_sales_360"] = customer_sales_360(out["silver.sales_orders"], out["silver.customers"])
    return out


def test_row_counts_match_expected(flow):
    with open(os.path.join(FIX, "expected.yml"), encoding="utf-8") as f:
        expected = yaml.safe_load(f)["row_counts"]
    actual = {k: flow[k].count() for k in expected}
    assert actual == expected


def test_business_values(flow):
    assert flow["silver.sales_orders"].where("order_id = 'O-1'").first().quantity == 3
    assert float(flow["gold.daily_sales_summary"].agg(F.sum("net_revenue")).first()[0]) == 77000.0
    c1 = flow["gold.customer_sales_360"].where("customer_id = 'C-1'").first()
    assert c1.segment == "ENTERPRISE" and c1.value_tier == "STANDARD"
