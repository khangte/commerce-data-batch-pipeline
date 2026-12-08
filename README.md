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

### 1. dbt group 기반 도메인별 Mart 부분 게시: 보류 테이블 13→4개

- **문제**: dbt 테스트 하나만 실패해도 WAP 게시 단계가 전체 게시를 막아, 구독 도메인 실패에 정상 주문까지 미게시
- **해결**: dbt `group`으로 도메인을 나누고 실패한 도메인 Mart 테이블만 직전 게시 값으로 되돌린 뒤 게시
- **결과**: 구독 실패 시 보류 Mart 테이블 13개 → 4개, 부분 게시 다음 실행의 Mart 테이블 13개 해시가 한 번에 게시한 결과와 일치

<details>
<summary>상세 보기</summary>

**아키텍처**

![dbt group 도메인 분리 WAP 흐름](images/portfolio/problem1-publish-gate-domain-split-flow.png)

**문제 정의**

- 구독 도메인만 실패한 실험에서 정상 주문 5행이 게시되지 않아, 게시본의 최신 주문 시각이 새 빌드보다 10분 뒤처짐
- 실패 원인을 수정할 때까지 실행마다 게시가 차단돼, 구독과 무관한 주문 지표도 갱신 중단
- 초기 WAP 게시 단계를 일관성 우선으로 설계해, dbt 테스트가 하나만 실패해도 전체 게시를 막은 것이 원인

**해결 과정**

- 지표 계층 `rpt_*`는 `severity: warn`으로 낮추고 Fact, Dimension은 `error` 유지
- dbt Manifest의 `ref`와 `error` 테스트 참조를 분석한 뒤, 주문과 구독이 공유하는 `dim_customer`, `dim_date`를 `shared` 도메인으로 분리해 한쪽만 보류해도 다른 쪽 테스트가 깨지지 않도록 구성
- dbt `group`으로 게시 범위를 나누고, `orders`나 `subscriptions` 중 하나만 실패하면 해당 도메인 Mart만 직전 게시 값으로 복원한 뒤 게시
- `shared` 도메인 실패, 두 도메인 동시 실패, 복원 뒤 `shared` 도메인과의 경계 테스트 실패는 전체 차단 유지

**결과**

- 구독 실패 시 구독 도메인만 보류해 Mart 보류 테이블 13→4개, 미게시 정상 주문 5→0행
- 복원 후 `shared` 경계 테스트가 실패하면 전체 게시를 차단해 기존 게시본 해시 유지
- 다음 실행에서 보류 도메인을 다시 계산한 뒤 Mart 13개 테이블의 해시가 일괄 게시 결과와 일치
- Airflow DAG에서도 구독만 보류하고 주문을 게시해, 게시본 `fct_order` 99,849→99,869행

</details>

---

### 2. 계정별 주소로 충돌한 고객 SCD2를 Grain 분리로 재설계: 동일 시점 이력 충돌 해소

- **문제**: 고객 SCD2에서 같은 고객, 같은 `updated_at`에 해시가 다른 행이 생겨 해시 충돌 테스트 122건 실패
- **해결**: 계정 단위 주소 `city`, `state`를 SCD2에서 분리하고, 고객 단위 등급만 PK `customer_unique_id` 테이블로 관리
- **결과**: 속성 변경 이력이 끊김 없이 이어지고 구간 겹침 0건

<details>
<summary>상세 보기</summary>

**아키텍처**

![고객 SCD2 계정과 고객 Grain 분리 구조](images/portfolio/problem2-scd2-grain-split-v2.png)

**문제 정의**

- 고객 SCD2 구축 중 해시 충돌 테스트에서 같은 고객, 같은 `updated_at`에 해시가 다른 행 122건 발생
- Olist는 주문마다 `customer_id`를 새로 발급
- 재구매 고객 2,997명 중 계정마다 다른 주소를 동시에 사용하는 고객이 122명으로, 실패 건수와 일치
- `customer_unique_id`를 고객 단위 키로 잡으면서, 한 고객이 계정마다 다른 `city`, `state`를 가질 수 있는 구조가 원인

**해결 과정**

- 주문 시각으로 `updated_at`을 만들면 검사는 통과하지만, 동시에 사용하는 주소가 이사한 것처럼 기록돼 채택하지 않음
- `customer_id` 단위 속성인 `city`, `state`를 SCD2에서 분리해 주문 모델에서 주문 시점 계정 값으로 사용
- SCD2는 고객 단위 속성인 멤버십 등급만 추적
- 등급을 `customer_unique_id`가 PK인 테이블로 분리해 고객당 하나만 존재하도록 DB 제약으로 보장

**결과**

- 계정별 주소인 `city`, `state`를 고객 이력에서 분리한 뒤 dbt 해시 충돌 테스트 통과
- 고객 속성 변경 1건을 증분 수집한 뒤 `dbt build` 통과, `dim_customer` 이력 두 행의 유효 기간에 공백과 겹침 없음

</details>

---

### 3. 객체 키 충돌로 막히던 Airflow 수집 재시도를 미커밋 객체 선별 삭제로 복구: 장애 3종 재시도 성공

- **문제**: 객체 일부만 업로드된 뒤 수집이 실패하면, 같은 배치의 재시도가 객체 키 충돌로 매번 실패
- **해결**: 메타데이터에 커밋 기록이 없는 객체만 삭제하고 다시 업로드하며, 커밋된 객체의 덮어쓰기는 계속 차단
- **결과**: Parquet 업로드, `manifest.json` 업로드, 메타데이터 커밋 장애 3종에서 모두 같은 배치로 재시도 성공

<details>
<summary>상세 보기</summary>

**아키텍처**

![같은 배치 재시도 시 미커밋 객체 삭제 후 재업로드 흐름](images/portfolio/problem4-same-batch-retry-flow.png)

**문제 정의**

- 객체 일부만 업로드된 뒤 수집이 실패하면, 같은 배치의 재시도가 `FileExistsError`로 매번 실패
- Airflow의 첫 재시도가 키 충돌로 바로 실패해, 남은 재시도 없이 해당 시간대 DagRun 실패
- 덮어쓰기를 막으려고 기존 객체 키를 거부하도록 설계했지만, 실패한 시도가 남긴 객체를 정리하지 않은 것이 원인

**해결 과정**

- 메타데이터에 커밋 기록이 없는 객체를 미커밋 객체로 판단하고, 재시도 시 해당 배치의 객체 키 4개만 삭제한 뒤 다시 업로드
- 삭제 직전에 테이블 수집 권한을 다시 확인해, 다른 실행이 처리 중인 객체를 지우지 않도록 구성
- 덮어쓰기를 허용하면 커밋된 객체까지 바뀔 수 있어, 기존 키를 거부하는 조건부 PUT 유지
- 남은 객체를 재사용하는 방식은 시도마다 `_run_id`, `_ingested_at`이 달라 해시로 동일 여부를 확인할 수 없어 채택하지 않음

**결과**

- Parquet 업로드, `manifest.json` 업로드, 메타데이터 커밋에 장애를 주입한 3종 테스트에서 모두 같은 배치로 재시도 성공
- 실제 Airflow에서도 `manifest.json` 업로드 실패 후 두 번째 시도에서 99,881행 수집 성공
- 검증 전후 기존 Bronze 객체 1,177개와 메타데이터 585행 유지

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
