"""Bronze/Silver 공통 변환 (DataFrame -> DataFrame, 부작용 없음)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dataops.config import TableConfig
from dataops.schema import cast_expressions

METADATA_COLUMNS = ["_source_file", "_ingest_ts", "_rescued_data"]


def add_ingest_metadata(df: DataFrame, source_file_col: str = "_metadata.file_path") -> DataFrame:
    """Bronze 적재 시 감사 컬럼 추가."""
    return df.withColumn("_source_file", F.col(source_file_col)).withColumn("_ingest_ts", F.current_timestamp())


def standardize_strings(df: DataFrame) -> DataFrame:
    """문자열 컬럼 앞뒤 공백 제거, 빈 문자열은 NULL."""
    for name, dtype in df.dtypes:
        if dtype == "string" and not name.startswith("_"):
            df = df.withColumn(name, F.when(F.trim(F.col(name)) == "", None).otherwise(F.trim(F.col(name))))
    return df


def conform_to_contract(df: DataFrame, cfg: TableConfig) -> DataFrame:
    """스키마 계약대로 컬럼 선택 + 형변환. 계약에 없는 컬럼은 버리고 감사 컬럼은 유지한다.

    원본에 계약 컬럼이 없으면 NULL로 채워(try_cast) 스키마 추가 배포와 데이터 도착 순서가
    어긋나도 파이프라인이 실패하지 않게 한다.
    """
    present = set(df.columns)
    for c in cfg.schema:
        if c.name not in present:
            df = df.withColumn(c.name, F.lit(None).cast("string"))
    keep_meta = [c for c in METADATA_COLUMNS if c in present]
    return df.selectExpr(*cast_expressions(cfg.schema), *keep_meta)


def silver_prepare(df: DataFrame, cfg: TableConfig) -> DataFrame:
    """Bronze -> Silver 정제 전처리 (CDC 적용 전)."""
    return conform_to_contract(standardize_strings(df), cfg)
