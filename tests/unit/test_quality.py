from dataops.config import QualityRule as R
from dataops.quality import expectations_by_action, quarantine_condition, violated_rules_expr

RULES = [
    R("id_nn", "id IS NOT NULL", "fail"),
    R("qty_pos", "qty > 0", "drop"),
    R("cust_nn", "cust IS NOT NULL", "drop"),
    R("note_len", "length(note) < 10", "warn"),
]


def test_split_by_action():
    e = expectations_by_action(RULES)
    assert e["fail"] == {"id_nn": "id IS NOT NULL"}
    assert set(e["drop"]) == {"qty_pos", "cust_nn"}
    assert set(e["warn"]) == {"note_len"}


def test_quarantine_none_without_drop_rules():
    assert quarantine_condition([RULES[0], RULES[3]]) is None


def test_quarantine_matches_lakeflow_semantics(spark):
    """drop 규칙 위반 또는 NULL 평가 행만 격리되고, 위반 규칙명이 기록되어야 함."""
    df = spark.createDataFrame(
        [("a", 1, "c1"), ("b", 0, "c1"), ("c", None, "c1"), ("d", 2, None)],
        "id string, qty int, cust string",
    )
    q = df.where(quarantine_condition(RULES)).selectExpr("id", f"{violated_rules_expr(RULES)} AS v").collect()
    got = {r.id: sorted(r.v) for r in q}
    assert got == {"b": ["qty_pos"], "c": ["qty_pos"], "d": ["cust_nn"]}
