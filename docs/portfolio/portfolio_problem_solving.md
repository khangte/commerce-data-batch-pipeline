# 포트폴리오 문제 해결 후보

- 상태: 후보 목록 (compact 선정 전)
- 적용 범위: 데이터 엔지니어 직무 지원용 포트폴리오, 축약본 작성 전 검토
- 근거: ADR, 벤치마크, 검토 문서, 커밋과 증적 파일 대조 결과
- 구성: 추천도 순서대로 8개. 검토 후 축약본에 넣을 항목을 고름
- 추천도 기준: 직무 관련성, 근거 강도, 결과 수치의 설득력, 면접 설명 깊이를 종합한 5점 만점 점수 (2026.12.01)
- 제외 후보: 8번. 개선 대상이 파이프라인이 아닌 Benchmark 측정 헬퍼이고 구간 측정이 문서 기록값이라 근거가 가장 약함 (2026.11.30)
- ~~아키텍처 그림: 검토 단계라 mermaid로 두고, 선정 항목은 `images/portfolio/`의 drawio 그림으로 교체~~ (2026.12.01)
- 아키텍처 그림: 1~4번은 `images/portfolio/`의 drawio 그림, 5~8번은 mermaid

## 프로젝트 이름

Commerce Data Batch Pipeline

## 1. dbt 테스트 실패 시, Publish Gate의 전체 게시 차단을 dbt group 기반 도메인별 게시로 개선해, 실패 도메인만 보류하고 정상 도메인은 게시

- 추천도: 4.7 / 5. dbt group, severity, 경계 테스트를 묶은 데이터 품질 설계. 장애 주입 전후 비교, Airflow 실행, 해시 일치까지 근거 확보. 5행 → 0행이 실험 조건 값이라 감점

### 아키텍처

![dbt group 도메인 분리 Publish Gate 흐름](../../images/portfolio/problem1-publish-gate-domain-split-flow.png)

### 문제 정의

- 구독 도메인만 실패한 실행에서 정상 주문 5행까지 미게시되어 주문 시각 600초 지연
- 실패가 고쳐질 때까지 매 실행 같은 차단이 반복돼 구독과 무관한 주문 지표도 함께 멈춤
- 일관성을 우선하기 위해 초기 Publish Gate는 dbt 테스트 하나만 실패해도 전체 게시를 막고 마지막 성공 Mart를 유지하도록 만든 것이 원인

### 해결 과정

- 지표 계층 `rpt_*`는 `severity: warn`으로 낮추고 Fact, Dimension은 `error` 유지
- dbt `group`으로 모델을 `orders`, `subscriptions`, `shared` 도메인으로 나누고, 실패가 한 도메인에만 있으면 그 도메인 Mart 테이블만 직전 게시 값으로 되돌린 뒤 게시
- `shared` 실패, 두 도메인 동시 실패, 복원 뒤 공유 Dimension 경계 테스트 실패는 전체 차단 유지

### 결과

- 같은 기준 사본에서 분리 기능만 끄고 켠 비교에서 보류 주문 5행 → 0행, 구독 도메인만 보류
- 공유 Dimension 경계가 깨지는 조건을 주입하면 전체 차단으로 전환, 게시본 해시는 기준 사본과 동일
- 부분 게시 다음 실행에서 Mart 테이블 13개 해시가 한 번에 게시한 결과와 모두 일치
- Airflow `warehouse_pipeline_dag`에서도 구독만 보류되고 `fct_order` 99,849 → 99,869행 게시

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| 부분 게시가 정상 게시처럼 지나갈 수 있음 | 답변. `held_domains`와 `PUBLISH_PARTIAL:<domain>`으로 기록하고 Airflow `domain_publish_alert`로 DagRun 실패 처리. 경고 게시는 `tests_warned`와 `DBT_TEST_WARN`으로 기록 | 답변 |
| 부분 게시 중에는 주문과 구독 도메인의 기준 시점이 다름 | 답변. 경계 테스트 재검증으로 공유 Dimension 참조를 확인하고 도메인별 지연을 `DATA_STALE:<domain>`으로 판정 | 답변 |
| 독립 보류 가능한 테스트가 error 테스트 134개 중 74개(55%) | 답변. `shared`와 staging, intermediate 실패는 귀속 도메인을 정할 수 없어 전체 차단 유지. 의존 없는 Canary 실패와 두 도메인 동시 실패도 `FAILED` 확인 | 답변 |
| 5행, 600초는 Bronze 배치 하나를 경계로 잡은 실험 조건의 값 | 답변. 다음 날 배치 하나 뒤 경계로 재실행했을 때는 20행이며 판정은 같음. `dim_subscription` 실패로 하위 28개 Node가 skip된 경우도 5행 → 0행 | 답변 |
| 부분 게시 추가 소요는 1회 측정이며 다른 실행 쌍에서 차이의 방향이 바뀜 | 측정 반복 필요. 현재는 성능 수치로 쓰지 않음 | 보완 필요 |

#### 원문

- [ADR 020, severity 분리](../adr/020-split-publish-gate-by-severity.md)
- [ADR 021, 도메인 분리](../adr/021-split-publish-gate-by-domain.md)
- [벤치마크 07, Gate 분리](../benchmarks/07-publish-gate-split.md)
- [벤치마크 08, 도메인 분리](../benchmarks/08-publish-gate-domain-split.md)

## 2. 고객 SCD2 구축 시 계정별 주소가 사람 이력에 섞여 Contract 위반 122건 발생, 계정과 사람 Grain 분리로 해소

- 추천도: 4.5 / 5. 원천 데이터 특성에서 계정과 사람 Grain 차이를 찾은 모델링 사례. 122건과 122명 일치. 분리 직후 원래 검사 재실행 기록이 없어 감점

### 아키텍처

![고객 SCD2 계정과 사람 Grain 분리 구조](../../images/portfolio/problem2-scd2-grain-split-v2.png)

### 문제 정의

- 고객 SCD2 구축 중 `int_customer_history` Contract 검사에서 같은 사람, 같은 `updated_at`에 해시가 다른 행 122건 발생
- Olist는 주문마다 `customer_id` 계정을 새로 발급해, 재구매 고객 2,997명 중 122명이 계정마다 다른 주소를 동시에 사용하고 이 수가 실패 122건과 일치
- 사람 단위 `customer_unique_id`를 키로 잡으면서 계정마다 고정되고 사람 단위로는 여러 개인 주소 `city`, `state`를 추적 속성에 넣은 것을 원인으로 판단

### 해결 과정

- 주문 시각으로 `updated_at`을 만들면 검사는 통과하지만, 동시에 사용자의 주소가 이사한 것처럼 기록되기 때문에 기각
- `customer_id` 단위 속성인 `city`, `state`를 SCD2에서 분리해 `int_orders_enriched`에서 주문 시점 계정 값으로 사용
- SCD2에는 사람 단위 속성만 남기고, 이를 PK `customer_unique_id`인 사람  단위로 분리해 한 사람이 한 값을 DB 제약으로 보장

### 결과

- 분리 후 사람 단위 속성 변경 1건을 증분 수집한 검증에서 `dbt build` 통과
- 속성이 바뀐 사람의 `dim_customer`에 변경 전후 이력 두 행이 끊김 없이 이어지고, 구간 겹침 0건

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| ~~분리 후 원래 Contract 검사의 0건 실행 기록 없음~~ | ~~재실행 후 결과 기록 필요. 현재 결과는 변경 고객 구간 검증 기준~~ | ~~보완 필요~~ (2026.11.30) |
| ~~Grain 분리 직후 원래 Contract 검사의 재실행 기록 없음~~ | ~~이후 구독, 등급 축별로 바뀐 같은 이름의 검사가 2026-11-13 pytest 통합 테스트의 `dbt build`에서 PASS 5회, FAIL 0회. 로그는 저장소 밖에 있음~~ | ~~보완 필요~~ (2026.12.08) |
| 재검사는 판정 기준이 같지만 대상 속성이 구독, 등급 축으로 바뀜 | 답변. seed 직후 원천에서 122명 재현, 같은 판정 기준의 `int_customer_history_no_conflicting_hash` 재실행 결과 failures 0. 원천의 122명은 그대로이고 0건은 city, state를 사람 단위 해시에서 분리한 결과. [재검사 기록](problem2_contract_recheck_result.md) | 답변 |
| 122명은 city, state 기준이며 우편번호 포함 시 252명 | 답변. SCD2에서 제외한 속성이 city, state라 같은 기준 사용 | 답변 |
| 주문 시점 배송지는 계정 불변값이라는 Olist 원천 특성에 의존 | 답변. 계정이 주문당 1개 발급되어 주문 시점 값이 곧 정확한 값 | 답변 |

#### 원문

- [아키텍처 01, Membership Grain 분리](../architecture/01-membership-grain-separation.md)
- [아키텍처 04, 멤버십 테이블 분리 비교](../architecture/04-membership-table-split-comparison.md)

## 3. Bronze Commit 시, 만료 Lease 소유자가 version CAS를 통과하던 문제를 PostgreSQL FOR UPDATE 소유권 검사로 차단, 등록 Object 1건 → 0건

- 추천도: 4.3 / 5. `FOR UPDATE` 소유권 검사로 동시성 제어 깊이를 보여 주고 수정 전후 재현 확보. 직접 호출 재현이고 인수자 실패는 분석 결과라 감점

### 아키텍처

![Commit 시점 Lease 소유권 검사 흐름](../../images/portfolio/problem3-lease-fencing.png)

### 문제 정의

- 사전 Lease 확인과 Commit 사이에 Lease가 만료되면, 이전 소유자의 Commit이 `SUCCEEDED`로 끝나 Object 1건 등록, version 1 증가
- 이때 Lease를 인수한 정당한 소유자의 Commit은 `WatermarkConflictError`로 실패하고, 인수자가 올린 Object는 고아로 남는 Fencing 계약 위반
- Commit 함수 `commit_table_run`이 version CAS만 확인하고 Lease 소유자는 확인하지 않아, 인수 직후 version이 같은 이전 소유자가 CAS를 통과한 것을 원인으로 판단

### 해결 과정

- `commit_table_run` 트랜잭션 첫 문장에서 `watermarks` 행을 `SELECT ... FOR UPDATE`로 잠가, Commit 도중 다른 실행이 Lease를 인수하지 못하게 함
- 잠근 상태에서 `lease_owner`가 자기이고 `lease_expires_at`이 지나지 않았는지 확인한 뒤에만 Quarantine 기록과 version CAS 진행
- Lease 조건을 CAS `WHERE`에 합치면 실패 원인이 구분되지 않아, 소유권 상실은 `TableLeaseOwnershipLostError`, version 충돌은 `WatermarkConflictError`로 분리

### 결과

- 같은 재현 조건을 수정 전후로 실행해 이전 소유자의 Commit이 `SUCCEEDED` → `TableLeaseOwnershipLostError`로 거부
- 등록 Object 1건 → 0건, version 1 → 0으로 Metadata 불변
- 인수 없이 Lease만 만료된 소유자도 `lease_expires_at` 검사에서 같은 오류로 Commit 거부

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| 정상 서비스 경로는 사전 확인에서 먼저 거부되어 시험은 직접 호출로 재현 | 답변. 사전 확인과 Commit 사이에 Lease가 만료되는 창을 막는 것이 목적. Commit 시점 검사가 마지막 방어선 | 답변 |
| 수정 전에도 version CAS 때문에 수집 데이터 유실, 이중 Commit은 없었음 | 답변. 문제는 정당한 인수자의 Commit 실패와 인수자 업로드 Object의 고아화 | 답변 |
| 인수자 실패와 고아 Object는 검토 분석 결과이며 시험에서 직접 관측한 것은 이전 소유자 Commit 성공 | 답변. 시험은 Fencing 위반의 출발점인 만료 소유자 Commit을 재현하고 수정 후 거부를 확인 | 답변 |
| 원천 Generator의 최종 Lease 확인과 원천 DB COMMIT 사이에도 같은 창 존재 | 완료. `fenced_source_commit`으로 COMMIT 동안 Lease 행을 `FOR SHARE`로 보유해 인수자의 `FOR UPDATE`를 대기시킴. 통합 Test에서 `FOR UPDATE NOWAIT`가 `LockNotAvailable`로 막힘 확인. `FOR KEY SHARE`는 일반 `UPDATE`를 막지 못해 제외 | 코드 완료 |
| Commit 전에 이미 올라간 Object는 잠금으로 막지 못함 | 답변. Commit 권한은 Metadata에 있어 미커밋 Object는 dbt가 읽지 않음 (4번 사례) | 답변 |

#### 원문

- [ADR 017, Commit Lease Fencing](../adr/017-commit-table-run-lease-fencing.md)
- [검토 016](../architect-review/016_commit-table-run-lease-fencing.md), [검토 017](../architect-review/017_task7a-lease-fencing-verification.md), [검토 055](../architect-review/055_generator-source-commit-lease-fence.md)

## 4. Bronze 수집 재시도 시 객체 키 충돌로 반복 실패 발생, 미커밋 객체 정리 후 재업로드로 장애 주입 3종 모두 재시도 성공

- 추천도: 4.1 / 5. 멱등성과 재시도 주제에 실제 Airflow 재시도 검증 보유. 실제 Airflow 검증은 실패 유형 1종이고 Lease Fencing과 주제가 가까워 감점

### 아키텍처

![같은 배치 재시도 시 미커밋 객체 삭제 후 재업로드 흐름](../../images/portfolio/problem4-same-batch-retry-flow.png)

### 문제 정의

- 수집 중 객체 일부가 올라간 뒤 업로드가 실패하면, 같은 `batch_id` 재시도가 `FileExistsError`로 매번 실패
- 첫 실패는 재시도 가능으로 분류되어 Airflow가 재시도하지만 결과가 같아 해당 시간대 DagRun 실패
- 객체 키를 `batch_id`로 고정하고 업로드가 기존 키를 거부하는데, 메타데이터 커밋 전에 남은 미커밋 객체를 정리하는 경로가 없는 것을 원인으로 판단

### 해결 과정

- 남은 객체를 해시로 재사용하는 안은 시도마다 `_run_id`, `_ingested_at` 값이 바뀌어 해시가 일치할 수 없기 때문에 기각
- `COMMITTED` 행이 없는 객체는 dbt가 읽지 않으므로, 업로드 전 메타데이터에 해당 배치 기록이 없으면 미커밋 객체로 판단
- Table Lease 소유를 다시 확인한 뒤 자기 배치 키 4개만 삭제하고 재업로드
- 기존 키 거부와 `IfNoneMatch="*"` 조건부 PUT은 유지해 커밋된 객체 덮어쓰기 차단

### 결과

- Airflow 스케줄러의 진단 DAG에서 `manifest.json` PUT 503 주입 후 `try_number=2` 재시도 `SUCCESS`, 99,881행 수집, `COMMITTED` 1행
- Bronze PUT 503, 커밋 `OperationalError` 주입에서도 같은 `batch_id` 재시도 `SUCCESS`
- 검증 전후 기존 Bronze 메타데이터 585행, 객체 1,177개 변화 없음

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| 정규 `warehouse_pipeline_dag` 전체와 후속 dbt 단계는 재실행하지 않음 | 답변. 진단 DAG가 같은 `ingest_table`을 호출해 재시도 경로를 검증. 전체 DAG 장애 주입은 추가 검증 대상 | 답변 (+검증) |
| 실제 Airflow 재시도 검증은 Manifest PUT 실패 1종 | 답변. 나머지 두 실패 지점은 격리 환경 통합 테스트의 같은 요청 재시도로 검증 | 답변 |
| 재시도가 모두 소진되면 미커밋 객체가 남음 | 답변. 다음 시간대 배치는 다른 키를 써서 영향 없고 남은 객체는 고아 후보로 조회 | 답변 |
| 코드에 객체 삭제 호출이 처음 생김 | 답변. 호출 지점 한 곳, 키 4개 제한, 메타데이터 확인과 Lease 재확인 뒤에만 실행. Prefix 삭제는 하지 않음 | 답변 |
| 삭제와 재업로드 도중 Lease가 만료되어 다른 실행이 인수하면 | 답변. 커밋 트랜잭션에서 `watermarks` 행을 `FOR UPDATE`로 잠그고 Lease 소유를 다시 검사해, 만료된 소유자의 커밋은 `TableLeaseOwnershipLostError`로 거부. 수정 전후 등록 객체 1건 → 0건 | 답변 |

#### 원문

- [ADR 014, 메타데이터 커밋 권한](../adr/014-use-metadata-as-bronze-commit-authority.md)
- [ADR 023, 같은 배치 재시도](../adr/023-same-batch-retry-clears-uncommitted-objects.md)

---

## 5. 원천 Generator 실행 시, 미래 logical_date로 인한 신규 주문 수집 누락을 첫 쓰기 전 Cursor 역행 검사로 차단하여 재구성 후 신규 주문 1건 수집 확인

- 추천도: 3.8 / 5. 오류 없는 증분 수집 누락을 다뤄 Watermark 이해도를 보여 줌. 원인이 수동 실행이고 복구가 데이터 재구성, 확인 1회라 감점

### 아키텍처

```mermaid
flowchart LR
  A["미래 logical_date 수동 실행"] --> B["원천 시각과 수집 진행 지점이 미래로 전진"]
  C["이후 정시 실행"] -->|변경 전| D["실제 시각 행이 진행 지점 아래에 쓰여 SUCCESS_NO_DATA"]
  C -->|변경 후| R["성공 실행 재사용, Commit 결과 복구 경로 먼저 처리"]
  R --> E{"7개 Table 수집 Cursor 최대값과 logical_date 비교"}
  E -->|역행| F["첫 쓰기 전 SOURCE_CONTRACT_ERROR"]
  E -->|정상| G["원천 쓰기"]
```

### 문제 정의

- 개발 환경에서 증적용으로 미래 `logical_date`를 넣어 Generator를 수동 실행하면서 수집 진행 지점이 2026-10-28까지 전진
- 이후 정시 실행이 쓴 행은 진행 지점 아래에 놓여 수집이 매번 `SUCCESS_NO_DATA`로 성공 처리
  - 원천 주문 99,514건 대비 Mart 99,511건으로 주문 3건과 연관 고객, 결제 행이 오류 없이 미수집

### 해결 과정

- 수집 측에서 진행 지점 아래 신규 행을 찾으려면 매 실행 전체 Table Scan이 필요해 쓰기 측 차단 선택
- 기존 성공 실행 재사용과 Commit 결과 복구 경로를 먼저 처리하고, 첫 원천 쓰기 전에 Cursor 역행 검사
  - 7개 Table의 수집 Cursor 컬럼 최대값 이하 `logical_date`면 재시도 불가 `SOURCE_CONTRACT_ERROR`
- 오염된 개발 데이터는 Seed 기준으로 재구성

### 결과

- 역행 `logical_date`는 원천 쓰기 전에 차단되는 것을 Test로 고정
- 재구성 후 실행에서 Generator `orders_inserted=1`, 수집 orders `rows_extracted=1`, 게시 `PUBLISHED`
  - `fct_order` 99,511 → 99,512행, dbt Test 141 통과

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| 방어가 Generator 쓰기 측에만 있음 | 답변. 수집 측 탐지는 매 실행 전체 Table Scan 비용 때문에 제외. 외부 원천이라면 주기적 대사 작업으로 보완 | 답변 |
| 유실 행 회수가 아니라 데이터 재구성 | 답변. 개발 환경이라 Seed 기준 재구성으로 복구 | 답변 |
| 재구성 후 확인은 1회이며 Warehouse 실행은 수동 Run ID | 답변. 이후 정시 스케줄 실행 관측을 추가로 남길 수 있음 | 답변 (+측정) |

#### 원문

- [검토 048, Generator logical_date 역행 유실](../architect-review/048_generator-logical-date-regression-silent-loss.md)

## 6. Serving 파일 교체 시, DuckDB JDBC 캐시로 인한 Metabase 이전 데이터 조회를 Export별 경로 재지정으로 해결하여 재시작 없이 99,544 → 99,545건 반영

- 추천도: 3.6 / 5. 원인 분석, 재현, 해결이 이어지고 운영 결과가 명확함. BI 도구 연동이라 직무 핵심에서 조금 벗어나고 JDBC 직접 재현이 없어 감점

### 아키텍처

```mermaid
flowchart LR
  A["export_serving_mart"] -->|변경 전| B["os.replace로 mart.duckdb 교체, Metabase는 이전 inode 조회"]
  A -->|변경 후| C["os.link로 Export별 경로 생성 후 os.replace"]
  C --> D["repoint_metabase_serving: database_file 경로 PUT"]
  D --> E{"Manifest export_id 일치"}
  E -->|성공| F["최근 3개 외 파일 정리"]
  E -->|실패| G["파일 보존, AirflowException으로 재시도"]
```

### 문제 정의

- `os.replace`로 Serving 파일 `mart.duckdb`를 교체한 뒤에도 Metabase Card가 1건 뒤처진 값 반환 (99,540 대 99,541), 재시작이나 연결 정보 변경 전까지 지속
- 원인 분석으로 판단한 경로는 DuckDB JDBC 프로세스 전역 Instance Cache의 첫 inode 유지와 Metabase C3P0 Pool의 Connection 유지
  - JDBC는 속성 설명과 Bytecode 근거, 동작은 같은 버전 Python `duckdb 1.5.5`로 inode 교체 후에도 99,540 반환 재현

### 해결 과정

- Export 시 `os.link`로 Export별 경로 Hardlink를 먼저 만든 뒤 `os.replace`
- Airflow `repoint_metabase_serving` Task가 Metabase API로 `details.database_file`을 새 경로로 PUT해 Pool 재생성
- Manifest `export_id`로 Metabase가 새 파일을 보는지 검증하고, 보존 정리는 재지정 성공 뒤로 이동
- 재지정 실패는 `AirflowException`으로 DAG 기본 `retries=2` 재시도

### 결과

- Metabase 재시작 없이 같은 Card가 이전 99,544건 → 새 Export 99,545건 반환
- 같은 Export로 연속 재지정 2회 모두 `SUCCESS`, 결과 동일, Metabase 재시작 뒤에도 새 경로와 99,545건 유지
- 재지정 `FAILED` 상태로 Export 4회 실행 시 파일 4개 보존, 삭제 0건

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| JDBC 원인은 원인 분석과 Python Client 재현 기준이며 JDBC 직접 재현은 없음 | 답변. 해결 검증은 실제 Metabase Card로 확인 | 답변 |
| Airflow가 Metabase API에 의존 | 답변. 설정 3개가 있을 때만 동작하는 선택 기능이고 실패는 재시도와 파일 보존으로 흡수 | 답변 |
| 재지정 실패가 이어지면 Export 파일 누적 | 답변. 조용한 파일 소실보다 보이는 누적을 선택. DagRun 실패로 드러남 | 답변 |

#### 원문

- [ADR 019, Metabase Serving 파일 반영](../adr/019-serving-file-visibility-for-metabase.md)
- [검토 049](../architect-review/049_metabase-serving-stale-connection.md), [검토 050](../architect-review/050_serving-export-retention-vs-repoint-failure.md), [검토 051](../architect-review/051_metabase-repoint-retry-semantics.md)

## 7. dbt 전체 게시 중, Benchmark Bronze 428건 혼입으로 인한 S3 시간 초과를 카탈로그 재기준화와 fail-closed 설정 검사로 해결하여 혼입 0건, 전체 게시 성공

- 추천도: 3.4 / 5. 장애 조사 후 fail-closed 검사로 막은 흐름. 원인이 운영 저장소에서 돌린 Benchmark이고 WSL 멈춤 원인은 추정, 일부 수치는 로그 원본이 없어 감점

### 아키텍처

```mermaid
flowchart LR
  A["Benchmark 실행"] -->|변경 전| B["운영 pipeline_metadata, commerce-lake에 COMMITTED 적재"]
  B --> C["bronze_source Macro가 카탈로그 전체 조회"]
  C --> D["view Staging이 Test마다 S3 Parquet 재조회, S3 시간 초과"]
  A -->|변경 후| E{"Benchmark 전용 DB, Bucket 설정"}
  E -->|없음 또는 운영 값과 같음| F["실행 거부"]
  G["원천과 bronze_objects 재기준화"] --> H["운영 Batch만 조회, 전체 게시"]
```

### 문제 정의

- dbt 전체 게시 중 Test 하나가 405초 뒤 S3 GET 시간 초과로 실패, 같은 Test가 전날에는 0.005초에 종료
- 사고 당시 운영 Bronze 카탈로그에 Benchmark `bench-*` 428건, 1억 3,795만 행이 `COMMITTED`로 등록
  - 운영 Batch 7건, 440만 행 대비 약 31.3배를 dbt가 함께 조회
- 직후 WSL 멈춤이 발생했고 운영 원천 DB도 Benchmark Generator 쓰기로 오염

### 해결 과정

- `bronze_source` Macro가 테이블과 Replay 경계로만 거르고 Staging이 view라 Test마다 S3 전체를 다시 읽는 경로 확인
- 원천 DB와 `bronze_objects`, `bronze/`를 Seed 기준으로 재기준화
- Benchmark 설정 함수가 전용 원천 DB, 메타데이터 DB, Bucket 환경 변수를 요구하고 없거나 운영 값과 같으면 실행 거부
- DuckDB `memory_limit 2GB`, `threads 2`, Metabase `-Xmx1g`, `mem_limit 1536m`으로 자원 상한 설정

### 결과

- 재기준화 후 운영 카탈로그 `bronze_objects` 7건, `bench-*` 0건, Bronze Object 870개 → 14개
- 새 카탈로그로 전체 게시 실행 결과 9개 Mart Build, 검증, 교체 후 `PUBLISHED`
- extract, file_format Benchmark는 전용 저장소 설정 전까지 실행 차단, 설정 누락과 운영 값 재사용 거부를 단위 Test로 고정

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| WSL 멈춤(8 Core, 5분 load average 약 39)은 혼입 조회, view 재조회, 자원 상한 부재가 겹친 것으로 추정하며 단일 원인 실험 없음 | 답변. 세 요인을 모두 제거. 요인별 기여도는 미분리 | 답변 |
| 405초, load average 39는 조사 문서 기록이며 로그 원본 미보존 | 답변. 조사 당시 기록 기준으로만 인용 | 답변 |
| 전용 DB와 Bucket은 아직 만들지 않아 두 Benchmark는 실행 불가 상태 | 전용 저장소 구성 후 재측정 필요 | 보완 필요 |

#### 원문

- [WSL 멈춤 조사](../troubleshooting/2026-09-23-wsl-freeze-investigation.md)
- [검토 044, Benchmark Bronze 격리](../architect-review/044_benchmark-bronze-isolation-ruling.md)

## 8. 파일 형식 Benchmark 읽기 시, 행 단위 Tuple 적재 비용을 DuckDB Arrow 배치 읽기로 줄여 Median 18.58 → 15.63초 단축

- 추천도: 2.8 / 5. 개선 대상이 Benchmark 측정 헬퍼이고 구간 측정은 문서 기록값. 형식별 Median 단축과 Hash 일치만 확실
- 상태: 제외 후보. 항목 수를 줄일 때 가장 먼저 제외 (2026.11.30)

### 아키텍처

```mermaid
flowchart LR
  A["DuckDB로 S3 CSV 또는 Parquet 읽기"] -->|변경 전| B["fetchmany 10,000행씩 Python Tuple 적재"]
  A -->|변경 후| C["to_arrow_reader 열 지향 배치 조회"]
  B --> D["행 정규화 JSON과 SHA-256 Hash"]
  C --> D
  D --> E["result_hash 비교"]
```

### 문제 정의

- CSV와 Parquet 비교 실험의 M Scale(주문 100만) 읽기 구간이 두 형식 모두 약 19초
- 형식 차이보다 두 형식이 공유하는 읽기 비용이 커 비교 결과의 해석이 흐려짐

### 해결 과정

- 문서에 기록된 Parquet 단일 Fixture 구간 측정에서 DuckDB S3 조회(Scan, `ORDER BY` 포함)와 `fetchmany` Tuple 적재 합산 10.251초, 행 JSON 변환과 Hash 10.253초
- 두 형식이 공유하는 읽기 헬퍼만 `to_arrow_reader`로 교체해 비교 변수는 파일 형식 하나로 유지
  - Hash 알고리즘과 행 순서는 그대로 유지

### 결과

- 형식별 5회 Median CSV 18.58 → 15.63초(-15.9%), Parquet 18.90 → 15.57초(-17.6%)
  - 약 3초 단축은 Benchmark 읽기 구간 전체의 Median 변화 기준
- 20회 실행 모두 `VALID`, 개선 전후 `result_hash` 동일

### 참고 사항

#### 약점과 보완

| 약점 | 보완 방법 | 구분 |
| --- | --- | --- |
| 구간 측정은 문서 기록값이며 진단 스크립트는 삭제됨 | 답변. 개선 효과는 형식별 5회 Median과 Hash 일치로만 판단 | 답변 |
| `httpfs` 설정은 측정 구간 밖이고, S3 조회는 구간 안에 있으나 접속 비용은 따로 분리하지 않음 | 접속 비용을 분리한 재측정 필요 | 보완 필요 |
| Benchmark 측정 헬퍼 개선이며 파이프라인 수집 경로 `hash_cursor_rows`는 그대로 | 답변. 같은 방식의 수집 경로 적용은 백로그 후보로 분리 | 답변 (+코드) |
| 전후 실행이 같은 `git_commit`으로 기록되어 실행 순서로 구분 | 답변. 실행 디렉터리 시각으로 전후를 구분해 재계산 | 답변 |

#### 원문

- [벤치마크 06, 개선](../benchmarks/06-improvement.md)
- [검토 038, 병목 선정](../architect-review/038_phase9-task16-bottleneck-selection.md), [검토 039, 개선 검토](../architect-review/039_phase9-task16-improvement-review.md)

