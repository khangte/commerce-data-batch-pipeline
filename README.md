# Commerce Data Batch Pipeline

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.3.1-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18.6-4169E1?logo=postgresql&logoColor=white)
![dbt](https://img.shields.io/badge/dbt--core-1.12.3-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-1.5.5-FFF000?logo=duckdb&logoColor=black)
![Parquet](https://img.shields.io/badge/Storage-Parquet%20%2B%20SeaweedFS-5B8DEF)
![Metabase](https://img.shields.io/badge/Metabase-0.63-509EE3?logo=metabase&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-local-2496ED?logo=docker&logoColor=white)

Olist 공개 데이터로 변경, 지연, 중복, 실패가 생기는 OLTP 원천을 재현하고, 증분 EL(SeaweedFS Parquet Lake 적재)부터 dbt + DuckDB 변환(Star Schema), 품질 Gate, Dashboard까지 잇는 로컬 ELT 배치 파이프라인입니다.

## 프로젝트 개요

- 기간: 2026.09 ~ 2026.11
- **목적:** 배치 파이프라인의 증분 처리와 데이터 정합성을 코드와 테스트로 검증
- **입력 데이터:** Olist 주문 Seed + 결정적 Synthetic Generator의 주문, 결제, 구독 변경
- **처리 범위:** 증분 수집 → Bronze → Staging, Intermediate → Mart → Publish → Serving → BI
- **검증:** 장애 주입 시나리오 R-01~R-15, dbt Test, Mart Hash 비교, 새 Clone 재현(`scripts/verify_clean_clone.sh`)

## 아키텍처

![파이프라인 아키텍처](images/architecture/architecture.png)

- `warehouse_pipeline_dag` Task 순서

| 계층 | 책임 |
| --- | --- |
| Source DB | Olist 호환 Naming, 현재 서비스 상태, OLTP 무결성 |
| Ingestion | 수집 중 변경 차단, 범위 고정, 추출, 기본 검증, Bronze Commit | 
| Bronze | 재처리 가능한 Source 관측 이력 | 분석용 표준화 |
| dbt + DuckDB | 표준화, 최신 상태, 이력(SCD2), Dimension/Fact |
| Metadata DB | 제어 상태와 실행 증적, Commit 여부의 단일 기준 |
| Metabase | 검증된 Mart와 운영 기록 조회 |

## 기술 스택

| 영역 | 기술 |
| --- | --- |
| 언어, 패키지 | Python 3.12, uv (`uv.lock` 전체 고정) |
| Source, Metadata | PostgreSQL 18.6 |
| 오케스트레이션 | Apache Airflow 3.3.1 (LocalExecutor) |
| Object Storage | SeaweedFS 4.45 (S3 호환) |
| 저장 형식 | Parquet (PyArrow 25.0.1) |
| Warehouse | DuckDB 1.5.5 |
| 변환 | dbt-core 1.12.3, dbt-duckdb 1.11.0 |
| BI | Metabase 0.63 |
| 실행 환경 | Docker Compose, WSL2 |
| 테스트 | pytest, ruff, dbt Test |

### 기술 선택 이유

- **PostgreSQL:** 원천, Pipeline Metadata, Airflow Metadata를 실제 Transaction, Lock 계약으로 검증
  - `FOR UPDATE`, `FOR SHARE`로 Lease Fencing, Watermark CAS 구현
  - 단일 Container에 DB를 역할별로 분리해 운영 복잡도 억제
- **Apache Airflow:** 원천 변경 → 수집 → 변환 → 게시의 Task 의존성과 재시도 관리
  - Table별 Dynamic Task Mapping으로 추출 병렬화
  - `all_done` Trigger Rule로 실패 실행에도 Lease 해제와 Run report 기록
- **SeaweedFS:** S3 Upload, HEAD, 최종 Key 충돌, Object-Metadata 불일치를 로컬에서 재현
  - 로컬 파일 시스템만 쓰면 분산 Commit 실패 경로 검증 불가
  - AWS S3는 비용, Credential, 네트워크 의존으로 재현성 저하
- **Parquet:** Decimal, UTC Timestamp Type 계약 유지, DuckDB 반복 조회에 적합
  - Object 단위 재실행, Manifest, Orphan 복구의 증적 경계 확보
  - Row Group Pruning으로 M Scale Filtered Scan Median 22.2% 단축
- **DuckDB:** Source, Metadata와 분리된 파일 기반 분석 Warehouse
  - Build 파일에서 검증 후 `os.replace`로 원자 교체하는 Publish 구조 가능
  - Single-writer 제약은 `max_active_runs=1`과 dbt 단일 Process로 관리
- **dbt:** Staging → Intermediate → Mart 계층, Grain, 관계, 상태 전이를 Test로 선언
  - Test 심각도와 `group`으로 게시 차단 범위를 도메인 단위로 분리
- **Metabase:** Mart만 담은 Serving 파일을 읽기 전용으로 조회
  - 운영 Dashboard는 `metabase_ops_ro` 역할로 Run report View만 조회

- 대안 비교: [ADR 001~003](docs/adr/), [ADR 006](docs/adr/006-use-single-postgres-container.md), [ADR 012](docs/adr/012-metabase-serving-strategy.md)

## 기술 구현 및 개선

### 원천 변경 시뮬레이션

- Olist CSV를 PostgreSQL `commerce_source`에 Seed
- 결정적 Generator가 같은 Seed로 같은 주문, 결제, 구독 변경 생성
- 주문 상태 전이, 늦게 도착한 주문, 결제, 구독 결제 실패, 재시도 재현
- Commit Fence로 중복 적용과 성공 기록 유실 복구

### 증분 수집과 동시성 제어

- Table별 Cursor(`updated_at` + PK) 기반 증분 추출, 실행 시작 시 상한 고정
- 검증 통과 Row는 Bronze Parquet, 실패 Row는 Quarantine으로 분리
- 수집이 Source Mutation Lease를 쥐는 동안 Generator의 원천 변경 차단
- Version 기반 CAS로 Lease 소유권 검증, 상실 시 `LeaseOwnershipLostError`로 중단
- Lease 해제 실패는 기록만 하고 원래 오류 보존
- 같은 Batch 재시도 시 Metadata에 기록 없는 미확정 Object만 정리 후 재추출

### 멱등 처리와 Commit 기준

| 장치 | 내용 |
| --- | --- |
| Batch Identity | `(dag_id, logical_date)`로 표준 Batch ID 생성, 재실행도 같은 Batch로 식별 |
| Commit 기준 | Metadata `bronze_objects`의 `COMMITTED` Object만 공식 Bronze로 인정 |
| Watermark CAS | `COMMITTED` Bronze 범위만 가리키고 Compare-and-Swap으로 갱신, 실패 Batch는 미전진 |
| 불변 Bronze | Commit된 Object 수정, 덮어쓰기, 삭제 금지, 재처리는 새 Object 추가 |
| 명시적 읽기 목록 | dbt는 `COMMITTED` Object만 `read_parquet([...])` 목록으로 조회, Prefix Glob 미사용 |
| 영향 Key 증분 | `int_affected_*_keys`의 주문, 결제 Key만 `delete+insert`로 교체 |
| Watermark Guard | dbt 결과에 `error`, `fail`, `skipped`가 있으면 처리 Watermark 미전진 |

### Star Schema 모델링

| 테이블 | Grain (한 행) | 비고 |
| --- | --- | --- |
| `fct_order` | 주문 1건 | 배송 Measure 포함 |
| `fct_order_item` | 주문 상품 Line 1건 | 주문 합계와 일치 Test |
| `fct_order_payment` | 주문의 결제 수단 Line 1건 | 주문 결제 합계 검증 |
| `fct_subscription_payment` | 구독 청구 회차의 결제 시도 1건 | 재시도는 같은 회차의 다른 `attempt_sequence` |
| `dim_customer` | 고객 등급 Version | SCD Type 2 |
| `dim_subscription` | 구독 계약 상태 Version | SCD Type 2 |
| `dim_product`, `dim_seller` | 상품, 판매자 | Type 1 |
| `dim_date` | 일자 | Date Spine |

- SCD2 Surrogate Key: `md5(business_key | valid_from | attribute_hash)`
- 미래 예정 컬럼은 Hash 제외가 아니라 Model에서 제거, 구간 값 고정 계약 유지
- 서로 다른 Grain의 다대다 Join 후 `SUM` 금지, Intermediate에서 목표 Grain으로 사전 집계
- dbt Profile `TimeZone: 'UTC'` 고정, 실행 환경과 무관한 Key, 날짜 보장
- Report Model: `rpt_customer_order_activity_daily`, `rpt_membership_tier_performance`, `rpt_subscription_funnel_daily`, `rpt_subscription_payment_outcomes_daily`
- Grain, Unique Key, Measure 계약 정본: [`docs/reference/mart-grain.md`](docs/reference/mart-grain.md)

### 게시, Serving과 운영 관측

- Build 파일에서 `dbt build` 후 Gate 통과분만 Published 파일로 원자 교체
- 실패 Build는 `failed/`에 최근 3개 보존
- Mart만 Serving 파일로 Export 후 Metabase 연결 경로 재지정
- Metabase Dashboard: Sales, Product, Customer
- 운영 Dashboard `Pipeline Operations Status`: 실패한 실행까지 Run report로 표시
- `domain_publish_alert`가 부분 게시, 도메인 지연, 전체 차단, 행 수 급감 시 DagRun을 `failed`로 전환
- 재현 절차: [`docs/bi/dashboards.md`](docs/bi/dashboards.md), 게시 SLO: [`docs/reference/publish-slo.md`](docs/reference/publish-slo.md)

### 장애 주입 검증 (R-01 ~ R-15)

| 범주 | 시나리오 |
| --- | --- |
| 수집 Commit | 중복 Batch(R-01), 업로드 실패(R-02), Metadata 실패(R-03), Watermark CAS 충돌(R-04), Lease 만료(R-05), 고아 Object(R-06), Manifest 손상(R-07) |
| 지연, 이력 | 늦은 주문(R-08), 늦은 결제(R-09), 고객 이력 변경(R-10) |
| 재처리, 복구 | 스케줄 누락(R-11), Backfill Replay(R-12), 재추출(R-13), dbt 실패(R-14), Source 연결 실패(R-15) |

- 시나리오별 복구 결과를 증적 JSON으로 기록
- dbt Singular Test 30여 개, pytest 테스트 함수 555개
- 원인, 조치: [Runbook](docs/runbooks/README.md)

### Benchmark (S 100K, M 1M, L 5M 주문)

- 변수 1개만 바꾸는 A/B 설계, Raw 값, Median, `result_hash` 함께 기록
- 실험: Extract, File Format(CSV vs Parquet), Full vs Filtered Scan, Cold vs Warm Cache
- Filtered Scan: Row Group Pruning으로 읽은 Row 6,000,000 → 1,000,000, M Scale Median -22.2%
- 상세: [`docs/benchmarks/`](docs/benchmarks/)

## 문제 해결 경험

### 1. Publish Gate dbt group 도메인별 게시 전환: 정상 도메인 Fact 보류 5행 → 0행

- **문제**: dbt Test 하나만 실패해도 Publish Gate가 전체 게시를 막아, 구독 도메인 실패에 정상 주문까지 미게시
- **해결**: dbt `group`으로 도메인을 나누고 실패한 도메인 Mart Table만 직전 게시 값으로 되돌린 뒤 게시
- **결과**: 보류 주문 5행 → 0행, 부분 게시 다음 실행의 Mart Table 13개 Hash가 한 번에 게시한 결과와 일치

<details>
<summary>상세 보기</summary>

**아키텍처**

![dbt group 도메인 분리 Publish Gate 흐름](images/portfolio/problem1-publish-gate-domain-split-flow.png)

**문제 정의**

- 구독 도메인만 실패한 실행에서 정상 주문 5행까지 미게시되어 주문 시각 600초 지연
- 실패가 고쳐질 때까지 매 실행 같은 차단이 반복돼 구독과 무관한 주문 지표도 함께 멈춤
- 일관성을 우선하기 위해 초기 Publish Gate는 dbt Test 하나만 실패해도 전체 게시를 막고 마지막 성공 Mart를 유지하도록 만든 것이 원인

**해결 과정**

- 지표 계층 `rpt_*`는 `severity: warn`으로 낮추고 Fact, Dimension은 `error` 유지
- dbt `group`으로 모델을 `orders`, `subscriptions`, `shared` 도메인으로 나누고, 실패가 한 도메인에만 있으면 그 도메인 Mart Table만 직전 게시 값으로 되돌린 뒤 게시
- `shared` 실패, 두 도메인 동시 실패, 복원 뒤 공유 Dimension 경계 Test 실패는 전체 차단 유지

**결과**

- 같은 Baseline 사본에서 분리 기능만 끄고 켠 비교에서 보류 주문 5행 → 0행, 구독 도메인만 보류
- 공유 Dimension 경계가 깨지는 조건을 주입하면 전체 차단으로 전환, 게시본 Hash는 Baseline과 동일
- 부분 게시 다음 실행에서 Mart Table 13개 Hash가 한 번에 게시한 결과와 모두 일치
- Airflow `warehouse_pipeline_dag`에서도 구독만 보류되고 `fct_order` 99,849 → 99,869행 게시

- [ADR 020, severity 분리](docs/adr/020-split-publish-gate-by-severity.md), [ADR 021, 도메인 분리](docs/adr/021-split-publish-gate-by-domain.md), [벤치마크 08, 도메인 분리](docs/benchmarks/08-publish-gate-domain-split.md)

</details>

---

### 2. 고객 SCD2 계정과 사람 Grain 분리: Contract 위반 122건 → 0건

- **문제**: 고객 SCD2에서 같은 사람, 같은 `updated_at`에 Hash가 다른 행이 생겨 Contract 검사 122건 실패
- **해결**: 계정 단위 주소 `city`, `state`를 SCD2에서 분리하고, 사람 단위 속성만 PK `customer_unique_id` 테이블로 관리
- **결과**: Contract 위반 122건 → 0건, 속성 변경 이력 구간 겹침 0건

<details>
<summary>상세 보기</summary>

**아키텍처**

![고객 SCD2 계정과 사람 Grain 분리 구조](images/portfolio/problem2-scd2-grain-split-v2.png)

**문제 정의**

- 고객 SCD2 구축 중 `int_customer_history` Contract 검사에서 같은 사람, 같은 `updated_at`에 Hash가 다른 행 122건 발생
- Olist는 주문마다 `customer_id` 계정을 새로 발급해, 재구매 고객 2,997명 중 122명이 계정마다 다른 주소를 동시에 사용하고 이 수가 실패 122건과 일치
- 사람 단위 `customer_unique_id`를 Key로 잡으면서 계정마다 고정되고 사람 단위로는 여러 개인 주소 `city`, `state`를 추적 속성에 넣은 것을 원인으로 판단

**해결 과정**

- 주문 시각으로 `updated_at`을 만들면 검사는 통과하지만, 동시에 사용하는 주소가 이사한 것처럼 기록되기 때문에 기각
- `customer_id` 단위 속성인 `city`, `state`를 SCD2에서 분리해 `int_orders_enriched`에서 주문 시점 계정 값으로 사용
- SCD2에는 사람 단위 속성만 남기고, 이를 PK `customer_unique_id`인 사람 단위 테이블로 분리해 한 사람 한 값을 DB 제약으로 보장

**결과**

- 분리 후 사람 단위 속성 변경 1건을 증분 수집한 검증에서, 원래 Contract 검사를 포함한 dbt build 모델 48개와 Test 통과
- 속성이 바뀐 사람의 `dim_customer`에 변경 전후 이력 두 행이 끊김 없이 이어지고, 구간 겹침 0건

- [아키텍처 01, Membership Grain 분리](docs/architecture/01-membership-grain-separation.md), [아키텍처 04, 멤버십 테이블 분리 비교](docs/architecture/04-membership-table-split-comparison.md)

</details>

---

### 3. Bronze 같은 Batch 재시도 미확정 Object 삭제 후 재업로드: Airflow 2번째 시도 99,881행 수집

- **문제**: Object 일부가 올라간 뒤 업로드가 실패하면 같은 `batch_id` 재시도가 `FileExistsError`로 매번 실패
- **해결**: Metadata에 Commit 기록이 없는 Batch는 Lease 재확인 후 자기 Key 4개만 삭제하고 재업로드
- **결과**: `manifest.json` PUT 503 주입 후 Airflow `try_number=2` 재시도 `SUCCESS`, 99,881행 수집

<details>
<summary>상세 보기</summary>

**아키텍처**

![같은 Batch 재시도 시 미확정 Object 삭제 후 재업로드 흐름](images/portfolio/problem4-same-batch-retry-flow.png)

**문제 정의**

- 수집 중 Object 일부가 올라간 뒤 업로드가 실패하면, 같은 `batch_id` 재시도가 `FileExistsError`로 매번 실패
- 첫 실패는 재시도 가능으로 분류되어 Airflow가 재시도하지만 결과가 같아 해당 시간대 DagRun 실패
- Object Key를 `batch_id`로 고정하고 업로드가 기존 Key를 거부하는데, Metadata Commit 전에 남은 미확정 Object를 정리하는 경로가 없는 것을 원인으로 판단

**해결 과정**

- 남은 Object를 Hash로 재사용하는 안은 시도마다 `_run_id`, `_ingested_at`이 달라 Byte가 같을 수 없어 기각
- `COMMITTED` 행이 없는 Object는 dbt가 읽지 않으므로, 업로드 전 Metadata에 해당 Batch 기록이 없으면 미확정 Object로 판단
- Table Lease 소유를 다시 확인한 뒤 자기 Batch Key 4개만 삭제하고 재업로드
- 기존 Key 거부와 `IfNoneMatch="*"` 조건부 PUT은 유지해 Commit된 Object 덮어쓰기 차단

**결과**

- Airflow 스케줄러의 진단 DAG에서 `manifest.json` PUT 503 주입 후 `try_number=2` 재시도 `SUCCESS`, 99,881행 수집, `COMMITTED` 1행
- Bronze PUT 503, Commit `OperationalError` 주입에서도 같은 `batch_id` 재시도 `SUCCESS`
- 검증 전후 기존 Bronze 메타데이터 585행, Object 1,177개 변화 없음

- [ADR 014, Metadata Commit 권한](docs/adr/014-use-metadata-as-bronze-commit-authority.md), [ADR 023, 같은 Batch 재시도](docs/adr/023-same-batch-retry-clears-uncommitted-objects.md)

</details>


## 실행 방법

- 사전 요구사항: Python 3.12.x, uv 0.12.9+, Docker Desktop (WSL 사용 시 WSL Integration 활성화)

### 초기화

```bash
git clone <repo-url> && cd commerce-data-batch-pipeline
./scripts/init.sh          # .env 생성(기존 .env 유지), uv sync --frozen, compose 검증
```

### Source 구성 (Olist Seed)

```bash
uv run python scripts/download_dataset.py
docker compose up -d postgres
uv run python -m src.seed --seeded-at 2026-09-03T00:00:00Z
```

### 수동 실행: 변경 생성 → Bronze 수집 → Publish → Serving

```bash
docker compose up -d --wait postgres seaweedfs
uv run python -m src.generator --seed 7 --logical-date 2026-09-04T00:00:00Z --orders 20 --initialize-metadata
uv run python -m src.ingestion --dag-id manual_run --logical-date 2026-09-04T00:00:00Z \
  --tables customers customer_subscriptions customer_membership_tiers subscription_payments \
           products sellers orders order_items order_payments
uv run python -m src.warehouse.publish --pipeline-name manual_run   # dbt build + test → 통과 시 교체
uv run python -m src.warehouse.publish --recover-only               # 중단된 Publish 복구
uv run python -m src.serving export                                # Serving Export → Metabase 재지정 → 정리
```

- dbt는 Source DB가 아니라 수집된 Bronze를 읽으므로 Publish 전 수집 필요

### Airflow 자동 실행

```bash
docker compose --profile airflow up -d      # api-server, scheduler, dag-processor
docker compose --profile bi up -d metabase  # Dashboard
```

- Airflow UI에서 `source_simulation_dag` 활성화 → Generator 실행 뒤 `warehouse_pipeline_dag` Trigger
- 접속 정보와 환경 변수: `.env.example`

### 검증

```bash
uv run ruff check .
uv run pytest

# 통합 테스트: Airflow와 다른 상태 변경 테스트를 멈춘 뒤 격리 사본 준비
# 다시 실행하면 기존 격리 DB, 버킷의 테스트 데이터 삭제
./scripts/setup_test_isolation.sh
COMMERCE_SOURCE_DB=commerce_source_it PIPELINE_METADATA_DB=pipeline_metadata_it SEAWEEDFS_BUCKET=commerce-lake-it RUN_POSTGRES_INTEGRATION=1 RUN_SEAWEEDFS_INTEGRATION=1 uv run pytest tests/integration

# 새 Clone 기준 Seed → Generator → Ingestion → Publish → Integration (메인 Stack 먼저 down)
docker compose down
./scripts/verify_clean_clone.sh
```

- Reliability Suite: [Runbook](docs/runbooks/README.md), Benchmark 재현: [`docs/benchmarks/00-environment.md`](docs/benchmarks/00-environment.md)
- Dashboard 재생성: `uv run python scripts/metabase_snapshot.py` ([안내](docs/bi/dashboards.md))

### Metabase 비밀번호 리셋

- 로그인 계정은 `.env`가 아니라 첫 접속 setup 값이며 앱 DB(`metabase_app`)에 저장

```bash
# 1) 관리자 이메일 확인
docker compose exec postgres psql -U "$METABASE_DB_USER" -d "$METABASE_DB_NAME" \
  -c "select email, is_superuser from core_user;"

# 2) Metabase 중지 후 리셋 토큰 발급 (이미지 ENTRYPOINT가 인자를 가로채므로 비움)
docker compose --profile bi stop metabase
docker compose --profile bi run --rm --no-deps --entrypoint "" metabase \
  java -jar /app/metabase.jar reset-password <이메일>

# 3) 재시작
docker compose --profile bi up -d metabase
```

- 출력된 토큰으로 `http://localhost:3000/auth/reset_password/<토큰>` 접속 후 새 비밀번호 설정
- DuckDB driver 로딩 에러 로그는 리셋에 영향 없음
- `.env`, Raw/Generated Data, DuckDB Warehouse, Airflow Log는 Git 미포함

## 폴더 구조

```text
.
├── airflow/dags/        # source_simulation_dag, warehouse_pipeline_dag
├── dbt/                 # models(staging, intermediate, marts), macros, tests
├── sql/                 # metadata, source 스키마 DDL
├── src/
│   ├── seed/            # Olist CSV → PostgreSQL Seed
│   ├── generator/       # 결정적 Synthetic Generator, Source Lease
│   ├── ingestion/       # 증분 추출, Bronze Commit, Manifest, Quarantine, 재처리
│   ├── warehouse/       # dbt 실행, Publish Gate, Mart Hash
│   ├── serving/         # Serving Export, Metabase 재지정
│   ├── observability/   # Run report 수집, 판정
│   ├── benchmark/       # Benchmark 실험 Harness
│   └── common/          # 공용 설정, Lease, Row Hash
├── tests/               # unit, integration, reliability
├── metabase/            # Dashboard Query, Driver Image
├── scripts/             # init, clean-clone 검증, 데이터 다운로드
├── images/              # 아키텍처 원본(drawio)과 PNG
└── docs/                # phases, adr, runbooks, troubleshooting, benchmarks, bi, reference
```

## 한계

### 실행 환경, 규모

- **단일 노드:** WSL2, Docker Compose 로컬 환경 기준. 클라우드 배포, 다중 노드, 노드 장애 미검증
- **Single-writer:** DuckDB 제약으로 `warehouse_pipeline_dag`는 `max_active_runs=1`, 실행 간 병렬 처리 없음
- **게시 비용:** 변경량이 아니라 Warehouse 전체 크기에 비례(파일 복사). 1GB 초과 시 Snapshot 기반 Table Format 전환 필요
- **Benchmark 범위:** L Scale(5M 주문) Extract 미실행. 원천 영구 누적으로 Scale 간 비교 무효, Setup 외삽 약 20시간 이상

### 데이터 정합성

- **SCD2 관측:** 원천이 현재 상태만 보관해 수집 사이의 중간 변경은 복원 불가
- **부분 게시 시점:** 보류 도메인은 직전 게시 시점, 나머지는 최신 시점으로 도메인 간 시점 불일치
- **지표 경고 게시:** `rpt_*` Test 경고 시 지표와 Fact가 어긋날 수 있고 Run report로만 드러남

### 운영 범위

- **알림:** Slack, 메일 등 외부 알림 채널 없음. 실패는 Airflow DagRun 상태와 운영 Dashboard로만 확인
- **Orphan 재조정:** 재시도가 소진된 미확정 Object는 `python -m src.ingestion.bronze.orphan`으로 수동 재조정
- **데이터 범위:** Olist Seed와 합성 변경만 사용, 실제 서비스 데이터 미연동
