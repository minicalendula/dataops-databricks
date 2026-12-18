import os

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
CONF = os.path.join(ROOT, "conf")


@pytest.fixture(scope="session")
def conf_dir():
    return CONF


@pytest.fixture(scope="session")
def spark():
    """로컬 PySpark 세션 (CI 러너에서 Databricks 비용 없이 실행)."""
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("dataops-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()
