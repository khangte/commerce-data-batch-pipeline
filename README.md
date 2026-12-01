# Commerce Data Batch Pipeline

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.3.1-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18.6-4169E1?logo=postgresql&logoColor=white)
![dbt](https://img.shields.io/badge/dbt--core-1.12.3-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-1.5.5-FFF000?logo=duckdb&logoColor=black)
![Parquet](https://img.shields.io/badge/Storage-Parquet%20%2B%20SeaweedFS-5B8DEF)
![Metabase](https://img.shields.io/badge/Metabase-0.63-509EE3?logo=metabase&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-local-2496ED?logo=docker&logoColor=white)

주문, 결제, 구독 데이터를 PostgreSQL에서 증분 수집해 SeaweedFS(Data Lake)에 Parquet으로 저장하고, DuckDB(Data Warehouse)에서 dbt로 Star Schema Mart를 구축하는 로컬 배치 ELT 파이프라인입니다.

구조가 갖춰진 Olist 공개 주문 데이터를 원천으로 사용해 수집, 변환, 모델링에 집중했고, 늦게 도착하는 데이터, 같은 배치의 중복 실행, 업로드 실패를 재현해 증분 처리와 데이터 정합성을 검증했습니다.

**개발 기간** 2026.09 ~ 2026.11

## 아키텍처

![파이프라인 아키텍처](images/architecture/architecture.png)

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

- **SeaweedFS**로 S3 호환 저장소를 로컬에 구성해 업로드 실패, 동일 경로 충돌, 파일과 메타데이터의 불일치를 재현
- **Parquet**으로 소수 타입과 UTC 시각 타입을 유지하고, 조회 조건과 맞지 않는 행 그룹은 읽기에서 제외
- **DuckDB**의 파일 기반 저장 구조를 활용해 별도 파일에서 변환과 검증을 마친 뒤 게시 파일을 한 번에 교체
- **dbt**로 변환 모델 간 의존성을 관리하고, 각 모델의 행 고유성, 관계, 상태 전이 규칙을 테스트로 검증

## 기술 구현

### 증분 수집과 변환

- 수집 중에는 변경 생성기의 쓰기를 막고, 테이블별로 수집 상한을 고정한 뒤 `updated_at`과 기본 키를 기준으로 마지막 수집 위치 이후의 변경분을 읽음
- 검증을 통과한 행은 Bronze Parquet에 저장하고, 검증에 실패한 행은 별도로 격리
- PostgreSQL에 `COMMITTED`로 기록된 파일만 dbt의 입력으로 사용하고, 수집 위치도 확정된 범위까지만 갱신
- dbt는 변경의 영향을 받은 주문과 결제 키를 계산해 해당 키의 행만 교체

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

- 주문, 상품, 결제처럼 한 행의 기준이 다른 테이블은 목표 집계 단위에 맞춰 먼저 집계한 뒤 결합해 이중 집계를 방지. [테이블별 행 기준과 지표 정의](docs/reference/mart-grain.md)

### 게시

- 게시된 분석 테이블만 읽기 전용 조회 파일로 내보냄

## 문제 해결 경험

### 1. Publish Gate dbt group 도메인별 게시 전환: 전체 게시 차단 → 실패 도메인만 보류

- **문제**: dbt 테스트 하나만 실패해도 Publish Gate가 전체 게시를 막아, 구독 도메인 실패에 정상 주문까지 미게시
- **해결**: dbt `group`으로 도메인을 나누고 실패한 도메인 Mart 테이블만 직전 게시 값으로 되돌린 뒤 게시
- **결과**: 구독 실패 시 보류 Mart 테이블 13개 → 4개, 부분 게시 다음 실행의 Mart 테이블 13개 해시가 한 번에 게시한 결과와 일치

<details>
<summary>상세 보기</summary>

**아키텍처**

![dbt group 도메인 분리 Publish Gate 흐름](images/portfolio/problem1-publish-gate-domain-split-flow.png)

**문제 정의**

- 구독 도메인만 실패한 실행에서 정상 주문 5행까지 미게시되어 주문 시각 600초 지연
- 실패가 고쳐질 때까지 매 실행 같은 차단이 반복돼 구독과 무관한 주문 지표도 함께 멈춤
- 일관성을 우선하기 위해 초기 Publish Gate는 dbt 테스트 하나만 실패해도 전체 게시를 막고 마지막 성공 Mart를 유지하도록 만든 것이 원인

**해결 과정**

- 지표 계층 `rpt_*`는 `severity: warn`으로 낮추고 Fact, Dimension은 `error` 유지
- dbt Manifest에서 `ref`와 `error` 테스트 공동 참조로 Mart를 이어 보고, 따로 보류해도 다른 테스트가 깨지지 않도록 두 묶음을 잇는 `dim_customer`, `dim_date`를 `shared`로 분리
- dbt `group`으로 모델을 `orders`, `subscriptions`, `shared` 도메인으로 나누고, 실패가 한 도메인에만 있으면 그 도메인 Mart 테이블만 직전 게시 값으로 되돌린 뒤 게시
- `shared` 실패, 두 도메인 동시 실패, 복원 뒤 공유 Dimension 경계 테스트 실패는 전체 차단 유지

**결과**

- 같은 기준 사본에서 분리 기능만 끄고 켠 비교에서 보류 Mart 테이블 13개 → 4개, 보류 주문 5행 → 0행
- 공유 Dimension 경계가 깨지는 조건을 주입하면 전체 차단으로 전환, 게시본 해시는 기준 사본과 동일
- 부분 게시 다음 실행에서 Mart 테이블 13개 해시가 한 번에 게시한 결과와 모두 일치
- Airflow `warehouse_pipeline_dag`에서도 구독만 보류되고 `fct_order` 99,849 → 99,869행 게시

</details>

---

### 2. 고객 SCD2 계정과 사람 Grain 분리: Contract 위반 122건 해소

- **문제**: 고객 SCD2에서 같은 사람, 같은 `updated_at`에 해시가 다른 행이 생겨 Contract 검사 122건 실패
- **해결**: 계정 단위 주소 `city`, `state`를 SCD2에서 분리하고, 사람 단위 속성만 PK `customer_unique_id` 테이블로 관리
- **결과**: 속성 변경 이력이 끊김 없이 이어지고 구간 겹침 0건

<details>
<summary>상세 보기</summary>

**아키텍처**

![고객 SCD2 계정과 사람 Grain 분리 구조](images/portfolio/problem2-scd2-grain-split-v2.png)

**문제 정의**

- 고객 SCD2 구축 중 `int_customer_history` Contract 검사에서 같은 사람, 같은 `updated_at`에 해시가 다른 행 122건 발생
- Olist는 주문마다 `customer_id` 계정을 새로 발급해, 재구매 고객 2,997명 중 122명이 계정마다 다른 주소를 동시에 사용하고 이 수가 실패 122건과 일치
- 사람 단위 `customer_unique_id`를 키로 잡으면서 계정마다 고정되고 사람 단위로는 여러 개인 주소 `city`, `state`를 추적 속성에 넣은 것을 원인으로 판단

**해결 과정**

- 주문 시각으로 `updated_at`을 만들면 검사는 통과하지만, 동시에 사용하는 주소가 이사한 것처럼 기록되기 때문에 기각
- `customer_id` 단위 속성인 `city`, `state`를 SCD2에서 분리해 `int_orders_enriched`에서 주문 시점 계정 값으로 사용
- SCD2에는 사람 단위 속성만 남기고, 이를 PK `customer_unique_id`인 사람 단위 테이블로 분리해 한 사람 한 값을 DB 제약으로 보장

**결과**

- 분리 후 사람 단위 속성 변경 1건을 증분 수집한 검증에서 `dbt build` 통과
- 속성이 바뀐 사람의 `dim_customer`에 변경 전후 이력 두 행이 끊김 없이 이어지고, 구간 겹침 0건

</details>

---

### 3. Bronze 같은 배치 재시도 미커밋 객체 정리 후 재업로드: 장애 주입 3종 모두 재시도 성공

- **문제**: 객체 일부가 올라간 뒤 업로드가 실패하면 같은 `batch_id` 재시도가 `FileExistsError`로 매번 실패
- **해결**: 메타데이터에 커밋 기록이 없는 배치는 Lease 재확인 후 자기 키 4개만 삭제하고 재업로드
- **결과**: `manifest.json` PUT 503, Bronze PUT 503, 커밋 `OperationalError` 주입 3종 모두 같은 `batch_id` 재시도 `SUCCESS`

<details>
<summary>상세 보기</summary>

**아키텍처**

![같은 배치 재시도 시 미커밋 객체 삭제 후 재업로드 흐름](images/portfolio/problem4-same-batch-retry-flow.png)

**문제 정의**

- 수집 중 객체 일부가 올라간 뒤 업로드가 실패하면, 같은 `batch_id` 재시도가 `FileExistsError`로 매번 실패
- 첫 실패는 재시도 가능으로 분류되어 Airflow가 재시도하지만 결과가 같아 해당 시간대 DagRun 실패
- 객체 키를 `batch_id`로 고정하고 업로드가 기존 키를 거부하는데, 메타데이터 커밋 전에 남은 미커밋 객체를 정리하는 경로가 없는 것을 원인으로 판단

**해결 과정**

- 남은 객체를 해시로 재사용하는 안은 시도마다 `_run_id`, `_ingested_at` 값이 바뀌어 해시가 일치할 수 없기 때문에 기각
- `COMMITTED` 행이 없는 객체는 dbt가 읽지 않으므로, 업로드 전 메타데이터에 해당 배치 기록이 없으면 미커밋 객체로 판단
- Table Lease 소유를 다시 확인한 뒤 자기 배치 키 4개만 삭제하고 재업로드
- 기존 키 거부와 `IfNoneMatch="*"` 조건부 PUT은 유지해 커밋된 객체 덮어쓰기 차단

**결과**

- Airflow 스케줄러의 진단 DAG에서 `manifest.json` PUT 503 주입 후 `try_number=2` 재시도 `SUCCESS`, 99,881행 수집, `COMMITTED` 1행
- Bronze PUT 503, 커밋 `OperationalError` 주입에서도 같은 `batch_id` 재시도 `SUCCESS`
- 검증 전후 기존 Bronze 메타데이터 585행, 객체 1,177개 변화 없음

</details>

## 실행 방법

저장소 루트에서 실행합니다. Python 3.12, uv 0.12.9 이상, Docker Compose가 필요합니다. Docker Desktop을 WSL에서 사용한다면 WSL 통합을 켭니다.

```bash
./scripts/init.sh
uv run python scripts/download_dataset.py
docker compose up -d --wait postgres seaweedfs
uv run python -m src.seed --seeded-at 2026-09-03T00:00:00Z
docker compose --profile airflow up -d
```

Airflow에서 두 DAG를 활성화한 뒤 `source_simulation_dag`를 실행합니다. 데이터 변경 생성이 끝나면 `warehouse_pipeline_dag`가 자동으로 실행됩니다.

[접속 설정](.env.example) | [Metabase 연결](metabase/README.md) | [단계별 CLI 명령](scripts/verify_clean_clone.sh)

## 검증

```bash
uv run ruff check .
uv run pytest
```

- 새로 복제한 저장소에서 원천 데이터 적재부터 게시와 통합 테스트까지 확인하려면 실행 중인 프로젝트를 `docker compose down`으로 종료한 뒤 `./scripts/verify_clean_clone.sh` 실행
- 업로드 실패, 늦게 들어온 주문과 결제, 재처리, dbt 실패 등 15개 시나리오를 격리 환경에서 검증. [장애 재현 및 복구 절차](docs/runbooks/README.md)
- 주문 100만 건 규모의 Parquet 조회 실험에서 읽은 행 600만 → 100만, 실행 시간 중앙값 22.2% 단축. 추출 실험은 주문 10만 건 규모에서 수행했고, 파일 형식, 스캔, 캐시 실험은 500만 건 규모까지 검증. [스캔 결과](docs/benchmarks/03-experiment-c-scan.md) | [실험 범위](docs/benchmarks/05-scale-limits.md)

## 폴더 구조

```text
.
├── airflow/dags/   # 배치 실행 순서와 스케줄
├── dbt/            # 변환 모델과 품질 검사
├── src/
│   ├── generator/  # 원천 데이터 변경 생성
│   ├── ingestion/  # 증분 수집과 Bronze 적재
│   ├── warehouse/  # dbt 실행과 게시
│   └── serving/    # 게시 결과 조회용 파일 생성
├── tests/          # 단위, 통합, 장애 주입 테스트
└── docs/           # 설계 결정, 운영 절차, 벤치마크
```

## 한계

**실행 환경, 규모**

- **단일 노드:** WSL2, Docker Compose 로컬 환경 기준. 클라우드 배포, 다중 노드, 노드 장애 미검증
- **Single-writer:** DuckDB 제약으로 `warehouse_pipeline_dag`는 `max_active_runs=1`, 실행 간 병렬 처리 없음
- **게시 비용:** 변경량이 아니라 Warehouse 전체 크기에 비례(파일 복사). 1GB 초과 시 Snapshot 기반 Table Format 전환 필요
- **Benchmark 범위:** L Scale(5M 주문) Extract 미실행. 원천 영구 누적으로 Scale 간 비교 무효, Setup 외삽 약 20시간 이상

**데이터 정합성**

- **SCD2 관측:** 원천이 현재 상태만 보관해 수집 사이의 중간 변경은 복원 불가
- **부분 게시 시점:** 보류 도메인은 직전 게시 시점, 나머지는 최신 시점으로 도메인 간 시점 불일치
- **지표 경고 게시:** `rpt_*` Test 경고 시 지표와 Fact가 어긋날 수 있고 Run report로만 드러남

**운영 범위**

- **알림:** Slack, 메일 등 외부 알림 채널 없음. 실패는 Airflow DagRun 상태와 운영 Dashboard로만 확인
- **Orphan 재조정:** 재시도가 소진된 미커밋 객체는 `python -m src.ingestion.bronze.orphan`으로 수동 재조정
- **데이터 범위:** Olist Seed와 합성 변경만 사용, 실제 서비스 데이터 미연동
