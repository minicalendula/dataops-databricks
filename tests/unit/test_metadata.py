"""메타데이터(YAML) 정합성 테스트: 잘못된 정의가 main에 들어오지 못하게 한다."""
import copy

import pytest

from dataops.config import MetadataError, load_env_config, load_gold_configs, load_table_configs, parse_table_config
from dataops.gold_logic import REGISTRY

ENVS = ["dev", "qa", "prod"]


def test_all_table_configs_valid(conf_dir):
    configs = load_table_configs(conf_dir)
    assert configs, "conf/tables에 테이블 정의가 하나 이상 있어야 함"


@pytest.mark.parametrize("env", ENVS)
def test_env_configs_valid(conf_dir, env):
    cfg = load_env_config(conf_dir, env)
    assert cfg["catalog"].endswith(f"_{env}")
    assert {"bronze", "silver", "gold", "meta"} <= set(cfg["schemas"])


def test_prod_safety_flags(conf_dir):
    prod = load_env_config(conf_dir, "prod")
    assert prod["seed_sample_data"] is False, "운영에 샘플 데이터 적재 금지"
    assert prod["manage_catalog"] is False, "운영 카탈로그는 플랫폼팀이 관리"
    for principal, privs in (prod.get("grants", {}).get("catalog") or {}).items():
        assert "ALL PRIVILEGES" not in privs, f"운영에서 {principal}에 ALL PRIVILEGES 금지"


def test_gold_functions_implemented(conf_dir):
    for g in load_gold_configs(conf_dir):
        assert g.function in REGISTRY, f"gold '{g.name}'의 함수 '{g.function}' 미구현"


def test_gold_inputs_reference_known_silver_tables(conf_dir):
    silver = {f"silver.{t.silver_table}" for t in load_table_configs(conf_dir)}
    for g in load_gold_configs(conf_dir):
        for ref in g.inputs.values():
            assert ref in silver, f"gold '{g.name}' 입력 '{ref}'이 정의된 Silver 테이블이 아님"


BASE = {
    "table_id": "t",
    "bronze": {"table": "t_raw", "source_format": "json", "source_subdir": "x/t"},
    "silver": {"table": "t", "keys": ["id"], "sequence_by": "ts", "scd_type": 1},
    "schema_version": 1,
    "schema": [{"name": "id", "type": "string", "nullable": False}, {"name": "ts", "type": "timestamp", "nullable": False}],
    "quality_rules": [{"name": "r1", "expr": "id IS NOT NULL", "action": "fail"}],
}


def _with(**patch):
    raw = copy.deepcopy(BASE)
    for k, v in patch.items():
        raw[k] = v
    return raw


def test_parse_minimal():
    cfg = parse_table_config(copy.deepcopy(BASE))
    assert cfg.silver_table == "t" and cfg.quality_rules[0].action == "fail"


@pytest.mark.parametrize(
    "raw,msg",
    [
        (_with(silver={**BASE["silver"], "keys": ["nope"]}), "schema에 없음"),
        (_with(silver={**BASE["silver"], "scd_type": 3}), "scd_type"),
        (_with(quality_rules=[{"name": "r", "expr": "1=1", "action": "explode"}]), "action"),
        (_with(bronze={**BASE["bronze"], "source_format": "xlsx"}), "source_format"),
        (_with(schema=[{"name": "id", "type": "string", "nullable": True}, {"name": "ts", "type": "timestamp"}]), "nullable=false"),
    ],
)
def test_parse_rejects_invalid(raw, msg):
    with pytest.raises(MetadataError, match=msg):
        parse_table_config(raw)


def test_config_roundtrip_through_meta_table():
    """메타 노트북이 asdict()로 저장한 JSON을 파이프라인이 다시 파싱할 수 있어야 함."""
    import json
    from dataclasses import asdict

    cfg = parse_table_config(copy.deepcopy(BASE))
    again = parse_table_config(json.loads(json.dumps(asdict(cfg))))
    assert again == cfg


def test_pipeline_settings_schema_suffix():
    from dataops.pipeline_meta import PipelineSettings

    dev = PipelineSettings(env="dev", catalog="dataops_dev", meta_schema="meta", schema_suffix="_jdoe")
    assert dev.fq("silver", "orders") == "dataops_dev.silver_jdoe.orders"
    assert dev.ref("silver.sales_orders") == "dataops_dev.silver_jdoe.sales_orders"
    assert dev.landing_path("erp/x") == "/Volumes/dataops_dev/bronze_jdoe/landing/erp/x"
    prod = PipelineSettings(env="prod", catalog="dataops_prod", meta_schema="meta")
    assert prod.fq("gold", "kpi") == "dataops_prod.gold.kpi"


def test_all_yaml_files_parse(conf_dir):
    """번들/설정/픽스처 YAML 문법 오류를 PR 단계에서 잡는다."""
    import glob
    import os

    import yaml

    root = os.path.dirname(conf_dir)
    files = [f for f in glob.glob(os.path.join(root, "**", "*.yml"), recursive=True) if "/.git/" not in f]
    assert files
    for f in files:
        with open(f, encoding="utf-8") as fh:
            yaml.safe_load(fh)


def test_expected_fixture_counts_cover_all_layers(conf_dir):
    import os

    import yaml

    with open(os.path.join(os.path.dirname(conf_dir), "tests", "fixtures", "expected.yml"), encoding="utf-8") as fh:
        exp = yaml.safe_load(fh)
    layers = {k.split(".")[0] for k in exp["row_counts"]}
    assert layers == {"bronze", "silver", "gold"}
