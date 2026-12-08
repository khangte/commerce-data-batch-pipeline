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
서비스 : 주문, 결제, 구독 데이터를 증분 수집해 분석용 Mart로 가공하는 배치 ELT 파이프라인

- dbt 테스트 실패 시, Publish Gate의 전체 게시 차단을 dbt group 기반 도메인별 게시로 개선해, 실패 도메인만 보류하고 정상 도메인은 게시
- 고객 SCD2 구축 시 계정별 주소가 사람 이력에 섞여 Contract 위반 122건, 계정과 사람 Grain 분리로 해소
- Bronze 커밋 시 만료된 Lease 소유자가 버전 검사를 통과하던 문제를 PostgreSQL FOR UPDATE 소유권 검사로 차단, 등록 객체 1건 → 0건
- PostgreSQL → Data Lake 워터마크 기반 증분 수집, dbt는 커밋 확정 배치만 읽어 미완료 파일 반영 차단
- Star Schema 기반 Data Mart 구축 및 Grain별 선집계로 이중 집계 방지

### 1. dbt 테스트 실패 시, Publish Gate의 전체 게시 차단을 dbt group 기반 도메인별 게시로 개선해, 실패 도메인만 보류하고 정상 도메인은 게시

**아키텍처**

![dbt group 도메인 분리 Publish Gate 흐름](../../images/portfolio/problem1-publish-gate-domain-split-flow.png)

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

### 2. 고객 SCD2 구축 시 계정별 주소가 사람 이력에 섞여 Contract 위반 122건, 계정과 사람 Grain 분리로 해소

**아키텍처**

![고객 SCD2 계정과 사람 Grain 분리 구조](../../images/portfolio/problem2-scd2-grain-split-v2.png)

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

### 3. Bronze 커밋 시 만료된 Lease 소유자가 버전 검사를 통과하던 문제를 PostgreSQL FOR UPDATE 소유권 검사로 차단, 등록 객체 1건 → 0건

**아키텍처**

![커밋 시점 Lease 소유권 검사 흐름](../../images/portfolio/problem3-lease-fencing.png)

**문제 정의**

- 사전 Lease 확인과 커밋 사이에 Lease가 만료되면 이전 소유자의 커밋이 `SUCCEEDED`로 끝나 객체 1건 등록
- 인수한 정당한 소유자의 커밋은 `WatermarkConflictError`로 실패하고, 인수자가 올린 객체가 고아로 남을 수 있는 소유권 보장 계약 위반
- `commit_table_run`이 버전 조건 갱신만 확인하고 Lease 소유자는 확인하지 않은 것을 원인으로 판단

**해결 과정**

- `commit_table_run` 트랜잭션 첫 문장에서 `watermarks` 행을 `SELECT ... FOR UPDATE`로 잠가 커밋 도중 다른 실행의 Lease 인수를 막음
- 잠근 상태에서 `lease_owner`와 `lease_expires_at`을 확인한 뒤에만 버전 조건 갱신 진행
- 소유권 상실은 `TableLeaseOwnershipLostError`, 버전 충돌은 `WatermarkConflictError`로 분리

**결과**

- 같은 재현 조건의 수정 전후 비교에서 이전 소유자 커밋이 `SUCCEEDED`에서 `TableLeaseOwnershipLostError`로 거부됨 (직접 호출 재현)
- 등록 객체 1건 → 0건, 메타데이터 불변
