# Azure Databricks DataOps - Medallion (Bronze / Silver / Gold)

메타데이터 기반 Lakeflow 파이프라인과 GitHub Actions CI/CD로 구성된 DataOps 저장소입니다.
모든 변경은 **PR → 자동 테스트 → QA(스테이징) 배포·통합 테스트 → 승인 → Prod** 순서로만 운영에 반영됩니다.

## 구조

```
databricks.yml                      번들 정의 (dev / qa / prod 타깃, 환경 변수)
resources/
  medallion.pipeline.yml            Lakeflow 파이프라인 (bronze.py, silver.py, gold.py)
  jobs.yml                          메타 구성 잡 / 운영 오케스트레이션 잡 / 통합 테스트 잡
conf/
  env/{dev,qa,prod}.yml             환경별 카탈로그·권한·안전 플래그
  tables/*.yml                      테이블 메타: 소스, 키, SCD, 스키마 계약, 품질 규칙
  gold/gold_tables.yml              Gold 테이블 ↔ 비즈니스 로직 함수 매핑
src/
  dataops/                          공통 라이브러리 (단위 테스트 대상)
    config.py  schema.py  quality.py  transforms.py  gold_logic.py  pipeline_meta.py
  pipelines/                        Lakeflow 파이프라인 소스 (메타 테이블을 읽어 테이블 자동 생성)
    bronze.py  silver.py  gold.py
  notebooks/meta/                   메타 자동 구성 노트북
    00_meta_setup_common.py         공통 함수
    01_meta_setup_dev.py            Dev
    02_meta_setup_qa.py             Test(QA) / Staging
    03_meta_setup_prod.py           Prod (CD 전용, QA 검증 이력 확인)
  notebooks/tests/                  픽스처 적재, 통합 테스트, 운영 품질 점검
scripts/check_schema_compat.py      PR 스키마 호환성 검사
tests/unit/                         단위 테스트 (로컬 PySpark)
tests/fixtures/                     통합 테스트 입력 데이터 + expected.yml
.github/workflows/pr-ci.yml         PR: lint, 단위 테스트, 스키마 검사, Dev 배포·통합 테스트
.github/workflows/cd.yml            main: QA 배포·통합 테스트 → 승인 → Prod 배포
```

## 데이터 흐름

```
Git conf/*.yml ──(meta_setup_job)──▶ <catalog>.meta.*  ──(pipeline)──▶ bronze ▶ silver ▶ gold
                                     table_config                      Auto     AUTO CDC   Materialized
                                     quality_rules                     Loader   + 품질규칙  View
                                     schema_registry                            + 격리
                                     gold_config / deployment_log
```

## 최초 설정

1. **Azure**: 환경별 Databricks 워크스페이스 3개, ADLS Gen2, Unity Catalog 메타스토어(공유), 외부 위치.
2. **Entra ID 서비스 프린시펄** `sp-dataops-dev`, `sp-dataops-qa`, `sp-dataops-prod` 생성 후 Databricks 계정에 추가, 각 워크스페이스에 할당.
3. **카탈로그**: `dataops_prod`는 플랫폼팀이 생성하고 `sp-dataops-prod`에 소유권 또는 `ALL PRIVILEGES` 부여. dev/qa는 SP에 `CREATE CATALOG` 권한을 주거나 미리 생성.
   카탈로그-워크스페이스 바인딩으로 각 카탈로그를 해당 환경 워크스페이스에만 노출.
4. `sp-dataops-prod`에 `dataops_qa.meta.deployment_log` `SELECT` 권한 (Prod 노트북의 QA 검증 확인용).
5. **GitHub OIDC 페더레이션 정책** (SP별 1개):
   ```bash
   databricks account service-principal-federation-policy create <SP_NUMERIC_ID> --json '{
     "oidc_policy": {
       "issuer": "https://token.actions.githubusercontent.com",
       "audiences": ["<DATABRICKS_ACCOUNT_ID>"],
       "subject": "repo:<org>/dataops-databricks:environment:prod"
     }}'
   ```
6. **GitHub Environments** `dev`, `qa`, `prod` 생성, 각각 변수 `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`(SP Application ID) 등록.
   `prod`: Required reviewers, Deployment branches = `main`만. `qa`: Deployment branches = `main`만.
7. **브랜치 보호(main)**: PR 필수, 승인 1명 이상 + Code Owners, 필수 상태 검사
   `Lint & Unit tests`, `Schema compatibility`, `Bundle validate & Dev integration test`, 직접 push 금지.
8. `databricks.yml`의 워크스페이스 URL, SP ID, `origin_url`, `CODEOWNERS`의 팀 이름을 실제 값으로 교체.

## 개발자 작업 흐름

```bash
git checkout -b feature/add-returns-table
# conf/tables/returns.yml 추가, 필요 시 gold_logic.py + 테스트 수정
pip install -e ".[dev]" && pytest                      # 로컬 단위 테스트
databricks bundle deploy -t dev                        # 내 스키마(bronze_<me> ...)에 배포
databricks bundle run meta_setup_job -t dev            # 메타 구성 (+ 샘플 데이터)
databricks bundle run integration_test_job -t dev      # 픽스처로 전체 검증
git push && gh pr create                               # PR CI 자동 실행
```

## 자주 하는 변경

| 변경 | 수정 파일 | 비고 |
|---|---|---|
| 신규 소스 테이블 | `conf/tables/<id>.yml`, 픽스처, `expected.yml` | 파이프라인 코드 수정 불필요 |
| 컬럼 추가 (nullable) | `schema`, `schema_version` +1 | 비파괴, 자동 통과 |
| 컬럼 삭제/타입 축소 | 위 + `schema-breaking-change` 라벨 | 소유자 승인, QA full refresh |
| 품질 규칙 | `quality_rules` | action: warn / drop / fail |
| 비즈니스 로직 | `gold_logic.py`, `test_gold_logic.py` | CODEOWNERS로 분석팀 리뷰 |
| 신규 Gold | `gold_logic.py` 함수 + `conf/gold/gold_tables.yml` | |

## 롤백

이전 커밋으로 `git revert` → PR → 동일 파이프라인으로 재배포. 데이터는 Delta Time Travel
(`RESTORE TABLE ... TO VERSION AS OF n`)로 복구하고 `meta.deployment_log`에서 배포 시점을 확인합니다.
