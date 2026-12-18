"""품질 규칙 -> Lakeflow expectations 변환."""
from __future__ import annotations

from dataops.config import QualityRule


def expectations_by_action(rules: list[QualityRule]) -> dict[str, dict[str, str]]:
    """{'warn': {name: expr}, 'drop': {...}, 'fail': {...}} 형태로 분리.

    Lakeflow의 expect_all / expect_all_or_drop / expect_all_or_fail 인자로 그대로 쓴다.
    """
    out: dict[str, dict[str, str]] = {"warn": {}, "drop": {}, "fail": {}}
    for r in rules:
        out[r.action][r.name] = r.expr
    return out


def quarantine_condition(rules: list[QualityRule]) -> str | None:
    """drop 규칙 중 하나라도 위반한 행을 고르는 SQL 조건. 격리(quarantine) 테이블에 사용.

    NULL 평가도 위반으로 본다 (Lakeflow expectation과 동일한 의미).
    """
    drop = [r.expr for r in rules if r.action == "drop"]
    if not drop:
        return None
    return " OR ".join(f"NOT coalesce(({e}), false)" for e in drop)


def violated_rules_expr(rules: list[QualityRule]) -> str:
    """위반한 drop 규칙 이름 배열을 만드는 SQL 식 (격리 테이블의 진단 컬럼)."""
    drop = [r for r in rules if r.action == "drop"]
    if not drop:
        return "array()"
    items = ", ".join(f"IF(coalesce(({r.expr}), false), NULL, '{r.name}')" for r in drop)
    return f"filter(array({items}), x -> x IS NOT NULL)"
