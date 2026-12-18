#!/usr/bin/env python3
"""PR 스키마 호환성 검사 (CI).

base 브랜치(main)의 conf/tables/*.yml 과 PR의 정의를 비교한다.
- 스키마가 바뀌었는데 schema_version을 올리지 않으면 실패
- 파괴적 변경(컬럼 삭제, 축소 형변환, NOT NULL 추가)은 PR에 'schema-breaking-change' 라벨이 있어야 통과
- 결과를 Markdown으로 출력 (GitHub Step Summary / PR 코멘트용)

사용: python scripts/check_schema_compat.py --base origin/main [--allow-breaking]
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys

import yaml

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from dataops.config import parse_table_config  # noqa: E402
from dataops.schema import compare_schemas  # noqa: E402


def git_show(ref: str, path: str) -> str | None:
    try:
        return subprocess.check_output(["git", "show", f"{ref}:{path}"], stderr=subprocess.DEVNULL, text=True)
    except subprocess.CalledProcessError:
        return None


def changed_table_files(base: str) -> list[str]:
    out = subprocess.check_output(["git", "diff", "--name-only", f"{base}...HEAD", "--", "conf/tables/"], text=True)
    return [p for p in out.splitlines() if p.endswith(".yml")]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="origin/main")
    ap.add_argument("--allow-breaking", action="store_true", help="PR에 schema-breaking-change 라벨이 있을 때")
    ap.add_argument("--report", default=os.environ.get("GITHUB_STEP_SUMMARY"))
    args = ap.parse_args()

    lines = ["## 스키마 호환성 검사", ""]
    errors: list[str] = []
    files = changed_table_files(args.base)
    if not files:
        lines.append("변경된 테이블 메타데이터 없음.")

    for path in files:
        new_txt = open(path, encoding="utf-8").read() if os.path.exists(path) else None
        old_txt = git_show(args.base, path)
        if new_txt is None:
            lines.append(f"### `{path}` 삭제됨")
            msg = f"{path}: 테이블 정의 삭제는 파괴적 변경"
            (errors.append(msg) if not args.allow_breaking else lines.append(f"- 허용됨(라벨): {msg}"))
            continue
        new = parse_table_config(yaml.safe_load(new_txt), source=path)
        if old_txt is None:
            lines.append(f"### `{new.table_id}` 신규 테이블 (v{new.schema_version})")
            continue
        old = parse_table_config(yaml.safe_load(old_txt), source=f"{args.base}:{path}")
        changes = compare_schemas(old.schema, new.schema)
        lines.append(f"### `{new.table_id}` v{old.schema_version} → v{new.schema_version}")
        if not changes:
            lines.append("스키마 변경 없음 (규칙/옵션만 변경).")
            continue
        lines += ["", "| 구분 | 컬럼 | 내용 | 파괴적 |", "|---|---|---|---|"]
        for c in changes:
            lines.append(f"| {c.kind} | `{c.column}` | {c.detail} | {'예' if c.breaking else '아니오'} |")
        if new.schema_version <= old.schema_version:
            errors.append(f"{new.table_id}: 스키마가 변경되었으므로 schema_version을 {old.schema_version + 1} 이상으로 올려야 합니다")
        breaking = [c for c in changes if c.breaking]
        if breaking and not args.allow_breaking:
            errors.append(
                f"{new.table_id}: 파괴적 변경 {len(breaking)}건 "
                f"({', '.join(c.column for c in breaking)}). 데이터 소유자 승인 후 PR에 'schema-breaking-change' 라벨을 붙이세요"
            )

    lines.append("")
    lines += [f"- ❌ {e}" for e in errors] or ["- ✅ 통과"]
    report = "\n".join(lines)
    print(report)
    if args.report:
        with open(args.report, "a", encoding="utf-8") as f:
            f.write(report + "\n")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
