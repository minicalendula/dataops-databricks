# Lakeflow Spark Declarative Pipelines - GOLD (큐레이션)
# gold_config 메타의 각 항목을 materialized view로 생성한다.
# 비즈니스 로직은 dataops.gold_logic의 순수 함수 (단위 테스트 대상).
import sys

from pyspark import pipelines as dp

sys.path.append(spark.conf.get("bundle.sourcePath"))

from dataops.gold_logic import REGISTRY  # noqa: E402
from dataops.pipeline_meta import active_gold, settings, with_expectations  # noqa: E402
from dataops.quality import expectations_by_action  # noqa: E402

S = settings(spark)


def define_gold(g):
    if g.function not in REGISTRY:
        raise ValueError(f"Gold '{g.name}': 함수 '{g.function}' 미구현")
    fn = REGISTRY[g.function]
    exp = expectations_by_action(g.quality_rules)

    def _gold():
        # inputs 값은 '<schema>.<table>' (같은 카탈로그). 같은 파이프라인의 테이블이면 의존성이 자동 연결된다.
        frames = {arg: spark.read.table(S.ref(ref)) for arg, ref in g.inputs.items()}
        return fn(**frames)

    dp.materialized_view(
        name=S.fq("gold", g.name),
        comment=f"[Gold] {g.description} (logic: gold_logic.{g.function})",
        table_properties={"quality": "gold", "dataops.function": g.function},
    )(with_expectations(exp)(_gold))


for _g in active_gold(spark, S):
    define_gold(_g)
