"""Gold 비즈니스 로직 테스트. 로직을 바꾸는 PR은 이 파일의 기대값도 함께 바꿔야 한다."""
from datetime import date, datetime
from decimal import Decimal

import pytest

from dataops.gold_logic import customer_sales_360, daily_sales_summary

ORDERS_SCHEMA = "order_id string, customer_id string, order_date date, quantity int, unit_price decimal(18,2), discount_pct decimal(5,2), channel string"


@pytest.fixture
def orders(spark):
    d1, d2 = date(2026, 12, 1), date(2026, 12, 2)
    return spark.createDataFrame(
        [
            ("O-1", "C-1", d1, 3, Decimal("10000.00"), Decimal("10.00"), "ONLINE"),
            ("O-2", "C-2", d1, 1, Decimal("50000.00"), None, "STORE"),
            ("O-3", "C-1", d2, 2, Decimal("600000.00"), None, None),
        ],
        ORDERS_SCHEMA,
    )


def test_daily_sales_summary(orders):
    rows = {(r.order_date, r.channel): r for r in daily_sales_summary(orders).collect()}
    online = rows[(date(2026, 12, 1), "ONLINE")]
    assert online.order_count == 1 and online.total_quantity == 3
    assert online.gross_revenue == Decimal("30000.00")
    assert online.net_revenue == Decimal("27000.00")         # 10% 할인
    assert rows[(date(2026, 12, 2), "UNKNOWN")].net_revenue == Decimal("1200000.00")   # 채널 NULL -> UNKNOWN


def test_customer_sales_360_uses_current_scd2_row(spark, orders):
    customers = spark.createDataFrame(
        [
            ("C-1", "한빛전자", "SMB", "SEOUL", datetime(2026, 11, 1), datetime(2026, 12, 1)),
            ("C-1", "한빛전자", "ENTERPRISE", "SEOUL", datetime(2026, 12, 1), None),
            ("C-2", "가람상사", "CONSUMER", "BUSAN", datetime(2026, 11, 1), None),
            ("C-9", "신규고객", "SMB", "DAEGU", datetime(2026, 11, 1), None),
        ],
        "customer_id string, customer_name string, segment string, region string, __START_AT timestamp, __END_AT timestamp",
    )
    rows = {r.customer_id: r for r in customer_sales_360(orders, customers).collect()}
    assert len(rows) == 3                                  # 현재 행만
    assert rows["C-1"].segment == "ENTERPRISE"
    assert rows["C-1"].lifetime_net_revenue == Decimal("1227000.00")
    assert rows["C-1"].value_tier == "PLATINUM"
    assert rows["C-2"].value_tier == "STANDARD"
    assert rows["C-9"].lifetime_orders == 0 and rows["C-9"].value_tier == "PROSPECT"
