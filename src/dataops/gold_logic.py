"""Gold(큐레이션) 비즈니스 로직.

규칙
- 함수 하나 = Gold 테이블 하나. 입력은 conf/gold/gold_tables.yml의 inputs 키 이름과 같은 키워드 인자.
- 순수 DataFrame 변환만 한다 (테이블 읽기/쓰기 금지) -> 로컬 단위 테스트 가능.
- 비즈니스 로직 변경은 반드시 tests/unit/test_gold_logic.py 테스트 수정/추가와 함께 PR로 제출.
"""
from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

REGISTRY: dict[str, Callable[..., DataFrame]] = {}


def gold(fn: Callable[..., DataFrame]) -> Callable[..., DataFrame]:
    REGISTRY[fn.__name__] = fn
    return fn


def _net_amount() -> F.Column:
    discount = F.coalesce(F.col("discount_pct"), F.lit(0)) / F.lit(100)
    return F.round(F.col("quantity") * F.col("unit_price") * (F.lit(1) - discount), 2)


@gold
def daily_sales_summary(orders: DataFrame) -> DataFrame:
    """일자/채널별 주문 수, 수량, 총매출, 할인 후 순매출."""
    return (
        orders.withColumn("channel", F.coalesce(F.col("channel"), F.lit("UNKNOWN")))
        .withColumn("gross_amount", F.col("quantity") * F.col("unit_price"))
        .withColumn("net_amount", _net_amount())
        .groupBy("order_date", "channel")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("quantity").cast("bigint").alias("total_quantity"),
            F.round(F.sum("gross_amount"), 2).cast("decimal(18,2)").alias("gross_revenue"),
            F.round(F.sum("net_amount"), 2).cast("decimal(18,2)").alias("net_revenue"),
        )
    )


@gold
def customer_sales_360(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """고객 현재 속성 + 누적 구매 지표.

    customers가 SCD2이면 현재 행(__END_AT IS NULL)만 사용한다.
    """
    if "__END_AT" in customers.columns:
        customers = customers.where(F.col("__END_AT").isNull())
    agg = (
        orders.withColumn("net_amount", _net_amount())
        .groupBy("customer_id")
        .agg(
            F.countDistinct("order_id").alias("lifetime_orders"),
            F.round(F.sum("net_amount"), 2).cast("decimal(18,2)").alias("lifetime_net_revenue"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
    )
    return (
        customers.select("customer_id", "customer_name", "segment", "region")
        .join(agg, "customer_id", "left")
        .fillna({"lifetime_orders": 0})
        .withColumn("lifetime_net_revenue", F.coalesce(F.col("lifetime_net_revenue"), F.lit(0).cast("decimal(18,2)")))
        .withColumn(
            "value_tier",
            F.when(F.col("lifetime_net_revenue") >= 1_000_000, "PLATINUM")
            .when(F.col("lifetime_net_revenue") >= 100_000, "GOLD")
            .when(F.col("lifetime_net_revenue") > 0, "STANDARD")
            .otherwise("PROSPECT"),
        )
    )
