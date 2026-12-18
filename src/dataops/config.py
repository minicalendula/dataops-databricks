"""메타데이터(YAML) 로딩과 검증."""
from __future__ import annotations

import glob
import os
from dataclasses import dataclass, field
from typing import Any

import yaml

VALID_ACTIONS = {"warn", "drop", "fail"}
VALID_SCD = {1, 2}
VALID_FORMATS = {"json", "csv", "parquet", "avro", "orc", "text", "xml"}


class MetadataError(ValueError):
    """메타데이터 정의 오류."""


@dataclass(frozen=True)
class QualityRule:
    name: str
    expr: str
    action: str


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    type: str
    nullable: bool = True


@dataclass
class TableConfig:
    table_id: str
    domain: str
    description: str
    active: bool
    owner: str
    bronze: dict[str, Any]
    silver: dict[str, Any]
    schema_version: int
    schema: list[ColumnSpec]
    quality_rules: list[QualityRule] = field(default_factory=list)

    @property
    def bronze_table(self) -> str:
        return self.bronze["table"]

    @property
    def silver_table(self) -> str:
        return self.silver["table"]


@dataclass
class GoldTableConfig:
    name: str
    description: str
    function: str
    inputs: dict[str, str]
    active: bool = True
    quality_rules: list[QualityRule] = field(default_factory=list)


def _rules(raw: list[dict] | None, where: str) -> list[QualityRule]:
    rules = []
    seen = set()
    for r in raw or []:
        missing = {"name", "expr", "action"} - set(r)
        if missing:
            raise MetadataError(f"{where}: 품질 규칙에 {sorted(missing)} 누락")
        if r["action"] not in VALID_ACTIONS:
            raise MetadataError(f"{where}: 규칙 '{r['name']}'의 action '{r['action']}'은 {sorted(VALID_ACTIONS)} 중 하나여야 함")
        if r["name"] in seen:
            raise MetadataError(f"{where}: 규칙 이름 중복 '{r['name']}'")
        seen.add(r["name"])
        rules.append(QualityRule(r["name"], r["expr"], r["action"]))
    return rules


def parse_table_config(raw: dict, source: str = "<memory>") -> TableConfig:
    """YAML dict -> TableConfig. 필수 항목과 상호 일관성을 검증한다."""
    for key in ("table_id", "bronze", "silver", "schema", "schema_version"):
        if key not in raw:
            raise MetadataError(f"{source}: 필수 항목 '{key}' 누락")

    bronze, silver = raw["bronze"], raw["silver"]
    for key in ("table", "source_format", "source_subdir"):
        if key not in bronze:
            raise MetadataError(f"{source}: bronze.{key} 누락")
    if bronze["source_format"] not in VALID_FORMATS:
        raise MetadataError(f"{source}: 지원하지 않는 source_format '{bronze['source_format']}'")
    for key in ("table", "keys", "sequence_by", "scd_type"):
        if key not in silver:
            raise MetadataError(f"{source}: silver.{key} 누락")
    if int(silver["scd_type"]) not in VALID_SCD:
        raise MetadataError(f"{source}: scd_type은 1 또는 2")

    schema = [ColumnSpec(c["name"], str(c["type"]).lower(), bool(c.get("nullable", True))) for c in raw["schema"]]
    names = [c.name for c in schema]
    if len(names) != len(set(names)):
        raise MetadataError(f"{source}: 스키마 컬럼명 중복")
    for k in list(silver["keys"]) + [silver["sequence_by"]]:
        if k not in names:
            raise MetadataError(f"{source}: 키/시퀀스 컬럼 '{k}'이 schema에 없음")
    for c in schema:
        if c.name in silver["keys"] and c.nullable:
            raise MetadataError(f"{source}: 키 컬럼 '{c.name}'은 nullable=false 여야 함")

    return TableConfig(
        table_id=raw["table_id"],
        domain=raw.get("domain", "default"),
        description=raw.get("description", ""),
        active=bool(raw.get("active", True)),
        owner=raw.get("owner", ""),
        bronze=bronze,
        silver=silver,
        schema_version=int(raw["schema_version"]),
        schema=schema,
        quality_rules=_rules(raw.get("quality_rules"), source),
    )


def load_table_configs(conf_dir: str) -> list[TableConfig]:
    """conf/tables/*.yml 전체 로딩. table_id 중복 검사 포함."""
    configs = []
    for path in sorted(glob.glob(os.path.join(conf_dir, "tables", "*.yml"))):
        with open(path, encoding="utf-8") as f:
            configs.append(parse_table_config(yaml.safe_load(f), source=os.path.basename(path)))
    ids = [c.table_id for c in configs]
    dup = {i for i in ids if ids.count(i) > 1}
    if dup:
        raise MetadataError(f"table_id 중복: {sorted(dup)}")
    return configs


def load_gold_configs(conf_dir: str) -> list[GoldTableConfig]:
    path = os.path.join(conf_dir, "gold", "gold_tables.yml")
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    out = []
    for g in raw.get("gold_tables", []):
        out.append(
            GoldTableConfig(
                name=g["name"],
                description=g.get("description", ""),
                function=g["function"],
                inputs=g["inputs"],
                active=bool(g.get("active", True)),
                quality_rules=_rules(g.get("quality_rules"), f"gold:{g['name']}"),
            )
        )
    return out


def load_env_config(conf_dir: str, env: str) -> dict:
    path = os.path.join(conf_dir, "env", f"{env}.yml")
    if not os.path.exists(path):
        raise MetadataError(f"환경 설정 파일 없음: {path}")
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if cfg.get("env") != env:
        raise MetadataError(f"{path}: env 값 불일치 ({cfg.get('env')} != {env})")
    return cfg
