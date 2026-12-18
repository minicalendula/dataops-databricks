import copy
from datetime import date
from decimal import Decimal

from dataops.config import parse_table_config
from dataops.transforms import silver_prepare, standardize_strings

CFG = parse_table_config(
    {
        "table_id": "orders",
        "bronze": {"table": "orders_raw", "source_format": "json", "source_subdir": "erp/orders"},
        "silver": {"table": "orders", "keys": ["order_id"], "sequence_by": "updated_at", "scd_type": 1},
        "schema_version": 1,
        "schema": [
            {"name": "order_id", "type": "string", "nullable": False},
            {"name": "order_date", "type": "date", "nullable": False},
            {"name": "unit_price", "type": "decimal(18,2)", "nullable": False},
            {"name": "discount_pct", "type": "decimal(5,2)", "nullable": True},
            {"name": "updated_at", "type": "timestamp", "nullable": False},
        ],
    }
)


def test_standardize_strings(spark):
    df = spark.createDataFrame([(" a ", "  ", "_keep ")], "x string, y string, _meta string")
    r = standardize_strings(df).first()
    assert (r.x, r.y, r._meta) == ("a", None, "_keep ")


def test_silver_prepare_casts_and_selects(spark):
    df = spark.createDataFrame(
        [("O-1", "2026-12-01", "1500.50", "2026-12-01T09:00:00", "extra", "f.json")],
        "order_id string, order_date string, unit_price string, updated_at string, junk string, _source_file string",
    )
    out = silver_prepare(df, CFG)
    assert out.columns == ["order_id", "order_date", "unit_price", "discount_pct", "updated_at", "_source_file"]
    r = out.first()
    assert r.order_date == date(2026, 12, 1)
    assert r.unit_price == Decimal("1500.50")
    assert r.discount_pct is None       # 원본에 없는 신규 계약 컬럼 -> NULL


def test_silver_prepare_bad_value_becomes_null(spark):
    df = spark.createDataFrame([("O-1", "not-a-date", "abc", "2026-12-01T09:00:00")],
                               "order_id string, order_date string, unit_price string, updated_at string")
    r = silver_prepare(df, copy.deepcopy(CFG)).first()
    assert r.order_date is None and r.unit_price is None   # try_cast -> 품질 규칙이 걸러냄
