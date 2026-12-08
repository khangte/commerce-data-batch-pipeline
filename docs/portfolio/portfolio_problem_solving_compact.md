# 포트폴리오 문제 해결 축약본

- 상태: 초안
- 적용 범위: 데이터 엔지니어 직무 지원용 포트폴리오, README 문제 해결 단락에 들어간 3개 항목
- 근거: [포트폴리오 문제 해결 후보](portfolio_problem_solving.md)의 1, 2, 3번과 README 문제 해결 경험 단락

## 프로젝트 이름

커머스 배치 ELT 파이프라인

## 프로젝트 내용 축소본(이력서 기재)

일정 : 2026.09 ~ 2026.11
기술 스택 : Python, Apache Airflow, PostgreSQL, SeaweedFS, DuckDB, dbt, Docker
참여 인원 : 1인 (데이터 엔지니어)
서비스 : Olist 커머스 데이터를 Data Lake로 증분 수집하고 Data Warehouse에서 분석용 Mart로 가공하는 배치 ELT 파이프라인

- dbt 테스트 실패 시 전체 Mart 게시 차단, dbt group 기반 도메인별 부분 게시로 보류 Mart 테이블 13→4개 축소
- 고객 SCD2 구축 시 계정별 주소가 이력에 섞여 dbt 해시 충돌 테스트 실패, 계정과 고객 Grain 분리로 해소
- Data Lake 적재 커밋 시 만료된 Lease 소유자의 커밋이 버전 검사 통과, PostgreSQL FOR UPDATE 기반 Lease Fencing으로 차단
- 워터마크 기반 PostgreSQL 증분 추출 및 SeaweedFS Data Lake Parquet 적재 구현
- DuckDB Data Warehouse 기반 dbt Star Schema Mart 구축 및 Grain별 선집계로 이중 집계 방지
- Airflow DAG 기반 테이블별 병렬 추출, dbt build, Mart 게시 배치 파이프라인 구축

### 1. dbt 테스트 실패 시 전체 Mart 게시 차단, dbt group 기반 도메인별 부분 게시로 보류 Mart 테이블 13→4개 축소

**아키텍처**

![dbt group 도메인 분리 WAP 흐름](../../images/portfolio/problem1-publish-gate-domain-split-flow.png)

**문제 정의**

- 구독 도메인만 실패한 실행에서 주문 시각 600초 구간의 정상 주문 5행까지 미게시
- 실패가 고쳐질 때까지 매 실행 같은 차단이 반복돼 구독과 무관한 주문 지표도 같이 멈춤
- 일관성을 우선하기 위해 초기 WAP 게시 단계는 dbt 테스트 하나만 실패해도 전체 게시를 막고 마지막 성공 Mart를 유지하도록 만든 것이 원인

**해결 과정**

- 지표 계층 `rpt_*`는 `severity: warn`으로 낮추고 Fact, Dimension은 `error` 유지
- dbt Manifest에서 `ref`와 `error` 테스트 공동 참조를 분석해, 한쪽만 보류해도 다른 테스트가 깨지지 않도록 주문과 구독 묶음을 함께 참조하는 `dim_customer`, `dim_date`를 `shared` 도메인으로 분리
- dbt `group`으로 모델을 `orders`, `subscriptions`, `shared` 도메인으로 나누고, 도메인 하나만 실패하면 그 도메인 Mart 테이블만 직전 게시 값으로 되돌린 뒤 게시
- `shared` 도메인 실패, 두 도메인 동시 실패, 복원 뒤 `shared` 도메인과의 경계 테스트 실패는 전체 차단 유지

**결과**

- 구독 테스트 실패 시 구독 도메인만 되돌려 보류 Mart 테이블 13개 → 4개, 보류 주문 5행 → 0행
- 복원 뒤 `shared` 도메인과의 경계 테스트 실패 시 전체 차단으로 전환해 기존 게시본 해시 변화 없음
- 부분 게시 다음 실행에서 보류 도메인을 다시 계산해 Mart 테이블 13개 해시가 한 번에 게시한 결과와 일치
- Airflow DAG 실행에서도 구독 도메인만 보류해 `fct_order` 99,849 → 99,869행 게시

### 2. 고객 SCD2 구축 시 계정별 주소가 이력에 섞여 dbt 해시 충돌 테스트 실패, 계정과 고객 Grain 분리로 해소

**아키텍처**

![고객 SCD2 계정과 고객 Grain 분리 구조](../../images/portfolio/problem2-scd2-grain-split-v2.png)

**문제 정의**

- 고객 SCD2 구축 중 해시 충돌 테스트에서 같은 고객, 같은 `updated_at`에 해시가 다른 행 122건 발생
- Olist는 주문마다 `customer_id` 계정을 새로 발급해, 재구매 고객 2,997명 중 122명이 계정마다 다른 주소를 동시에 사용하고 이 수가 실패 122건과 일치
- `customer_unique_id`를 고객 단위 키로 잡으면서, 한 고객이 계정마다 다른 `city`, `state`를 가질 수 있는 구조가 원인

**해결 과정**

- 주문 시각으로 `updated_at`을 만들면 검사는 통과하지만, 동시에 사용하는 주소가 이사한 것처럼 기록되기 때문에 기각
- `customer_id` 단위 속성인 `city`, `state`를 SCD2에서 분리해 주문 모델에서 주문 시점 계정 값으로 사용
- SCD2 추적 속성은 고객 단위 멤버십 등급만 남기고, PK `customer_unique_id`인 등급 테이블로 분리해 고객당 등급 하나를 DB 제약으로 보장

**결과**

- `city`, `state`를 고객 단위 이력에서 분리해 같은 해시 충돌 테스트 통과
- 고객 단위 속성 변경 1건을 증분 수집해 `dbt build` 통과
- 같은 검증에서 속성이 바뀐 고객의 `dim_customer` 이력 두 행이 끊김 없이 이어져 구간 겹침 0건

### 3. Data Lake 적재 커밋 시 만료된 Lease 소유자의 커밋이 버전 검사 통과, PostgreSQL FOR UPDATE 기반 Lease Fencing으로 차단

**아키텍처**

![커밋 시점 Lease Fencing 흐름](../../images/portfolio/problem3-lease-fencing.png)

**문제 정의**

- 사전 Lease 확인과 커밋 사이에 Lease가 만료되면 이전 소유자의 커밋이 성공으로 끝나 객체 등록
- 인수자의 커밋은 버전 충돌로 실패하고, 인수자가 올린 객체는 고아 객체로 남을 수 있음
- 커밋 함수가 버전 조건 갱신만 확인하고 Lease 소유자는 확인하지 않은 것을 원인으로 판단

**해결 과정**

- 커밋 트랜잭션 첫 쿼리에서 워터마크 행을 `SELECT ... FOR UPDATE`로 잠가 커밋 도중 다른 실행의 Lease 인수 차단
- 잠근 상태에서 Lease 소유자와 만료 시각을 확인한 뒤에만 버전 조건 갱신 진행
- Lease 조건을 버전 조건 갱신의 WHERE에 합치는 방식은 실패 원인이 구분되지 않아 기각
- 소유권 상실은 `TableLeaseOwnershipLostError`, 버전 충돌은 `WatermarkConflictError`로 분리

**결과**

- 직접 호출 재현에서 커밋 시점에 Lease 소유자를 확인해 이전 소유자 커밋을 `TableLeaseOwnershipLostError`로 거부
- 거부된 커밋은 객체를 등록하지 않고 워터마크 버전도 그대로 유지
- Lease 만료 시각도 함께 확인해 인수 없이 만료된 소유자의 커밋까지 같은 예외로 거부
