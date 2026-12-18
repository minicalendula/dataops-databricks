import pytest

from dataops.config import ColumnSpec as C
from dataops.schema import compare_schemas, ddl

OLD = [C("id", "string", False), C("qty", "int", False), C("price", "decimal(18,2)", False), C("note", "string", True)]


def kinds(changes):
    return {(c.kind, c.column, c.breaking) for c in changes}


def test_no_change():
    assert compare_schemas(OLD, OLD) == []


def test_add_nullable_column_is_safe():
    ch = compare_schemas(OLD, OLD + [C("discount", "decimal(5,2)", True)])
    assert kinds(ch) == {("added", "discount", False)}


def test_add_not_null_column_is_breaking():
    ch = compare_schemas(OLD, OLD + [C("region", "string", False)])
    assert kinds(ch) == {("added", "region", True)}


def test_remove_column_is_breaking():
    ch = compare_schemas(OLD, OLD[:-1])
    assert kinds(ch) == {("removed", "note", True)}


@pytest.mark.parametrize(
    "old,new,breaking",
    [
        ("int", "bigint", False),
        ("bigint", "int", True),
        ("decimal(18,2)", "decimal(20,2)", False),
        ("decimal(18,2)", "decimal(18,4)", True),   # 정수부 축소
        ("decimal(18,2)", "decimal(22,4)", False),
        ("string", "int", True),
        ("date", "timestamp", False),
    ],
)
def test_type_changes(old, new, breaking):
    ch = compare_schemas([C("x", old)], [C("x", new)])
    assert ch[0].kind == "type_changed" and ch[0].breaking is breaking


def test_nullability():
    assert compare_schemas([C("x", "int", True)], [C("x", "int", False)])[0].breaking is True
    assert compare_schemas([C("x", "int", False)], [C("x", "int", True)])[0].breaking is False


def test_ddl():
    assert ddl(OLD[:2]) == "`id` STRING NOT NULL, `qty` INT NOT NULL"


def test_repo_sales_orders_v2_change_is_non_breaking(conf_dir):
    """sales_orders v1->v2 (discount_pct 추가)는 비파괴 변경이어야 함 (예시 회귀 테스트)."""
    from dataops.config import load_table_configs

    v2 = next(t for t in load_table_configs(conf_dir) if t.table_id == "sales_orders")
    v1 = [c for c in v2.schema if c.name != "discount_pct"]
    assert not any(c.breaking for c in compare_schemas(v1, v2.schema))
