"""스키마 계약: Spark 타입 변환, 정제 시 형변환, 버전 간 호환성 검사."""
from __future__ import annotations

import re
from dataclasses import dataclass

from dataops.config import ColumnSpec

# 손실 없는 확장(widening)만 비파괴 변경으로 인정
_WIDENING = {
    ("byte", "short"), ("byte", "int"), ("byte", "bigint"),
    ("short", "int"), ("short", "bigint"),
    ("int", "bigint"), ("int", "double"),
    ("float", "double"),
    ("date", "timestamp"),
}
_DECIMAL = re.compile(r"decimal\((\d+),\s*(\d+)\)")


def ddl(columns: list[ColumnSpec]) -> str:
    """스키마 계약 -> Spark DDL 문자열 (예: 'order_id STRING NOT NULL, ...')."""
    parts = []
    for c in columns:
        parts.append(f"`{c.name}` {c.type.upper()}{'' if c.nullable else ' NOT NULL'}")
    return ", ".join(parts)


def cast_expressions(columns: list[ColumnSpec]) -> list[str]:
    """Silver 정제용 selectExpr 목록. 원본에 없는 컬럼은 try_cast(NULL)로 채운다."""
    return [f"try_cast(`{c.name}` AS {c.type}) AS `{c.name}`" for c in columns]


def _is_widening(old: str, new: str) -> bool:
    if old == new:
        return True
    if (old, new) in _WIDENING:
        return True
    mo, mn = _DECIMAL.fullmatch(old), _DECIMAL.fullmatch(new)
    if mo and mn:
        p1, s1 = map(int, mo.groups())
        p2, s2 = map(int, mn.groups())
        # 정수부와 소수부가 모두 줄지 않아야 함
        return s2 >= s1 and (p2 - s2) >= (p1 - s1)
    return False


@dataclass
class SchemaChange:
    kind: str          # added | removed | type_changed | nullability_changed
    column: str
    detail: str
    breaking: bool


def compare_schemas(old: list[ColumnSpec], new: list[ColumnSpec]) -> list[SchemaChange]:
    """두 스키마 계약을 비교해 변경 목록을 반환한다.

    파괴적 변경(breaking): 컬럼 삭제, 축소 형변환, nullable -> NOT NULL, NOT NULL 신규 컬럼.
    비파괴 변경: nullable 신규 컬럼, 확장 형변환, NOT NULL -> nullable.
    """
    o = {c.name: c for c in old}
    n = {c.name: c for c in new}
    changes: list[SchemaChange] = []

    for name in o.keys() - n.keys():
        changes.append(SchemaChange("removed", name, f"컬럼 삭제 ({o[name].type})", True))
    for name in n.keys() - o.keys():
        c = n[name]
        changes.append(SchemaChange("added", name, f"컬럼 추가 ({c.type}, nullable={c.nullable})", not c.nullable))
    for name in o.keys() & n.keys():
        a, b = o[name], n[name]
        if a.type != b.type:
            changes.append(SchemaChange("type_changed", name, f"{a.type} -> {b.type}", not _is_widening(a.type, b.type)))
        if a.nullable != b.nullable:
            changes.append(
                SchemaChange("nullability_changed", name, f"nullable {a.nullable} -> {b.nullable}", a.nullable and not b.nullable)
            )
    return sorted(changes, key=lambda c: (not c.breaking, c.column))
