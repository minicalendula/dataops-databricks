## 변경 요약
<!-- 무엇을, 왜 바꾸는지 -->

## 변경 유형
- [ ] 데이터 변환 (Bronze/Silver 정제 로직)
- [ ] 스키마 변경 (`conf/tables/*.yml` schema / schema_version)
- [ ] 비즈니스 로직 (Gold, `gold_logic.py`)
- [ ] 품질 규칙 추가/변경
- [ ] 신규 소스 테이블
- [ ] 파이프라인/잡/인프라 설정 (`databricks.yml`, `resources/`)

## 체크리스트
- [ ] 스키마를 바꿨다면 `schema_version`을 올렸다
- [ ] 파괴적 스키마 변경이면 데이터 소유자 승인을 받고 `schema-breaking-change` 라벨을 붙였다
- [ ] 비즈니스 로직을 바꿨다면 `tests/unit/test_gold_logic.py`를 수정/추가했다
- [ ] 픽스처 결과가 바뀌면 `tests/fixtures/expected.yml`도 수정했다
- [ ] Dev(본인 스키마)에서 파이프라인을 실행해 확인했다

## 영향 범위 / 롤백 방법
<!-- 영향받는 Gold 테이블, 다운스트림 대시보드, full refresh 필요 여부, 롤백 시 되돌릴 커밋 -->
