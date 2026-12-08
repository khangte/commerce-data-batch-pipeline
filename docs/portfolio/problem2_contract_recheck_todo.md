# 2번 고객 SCD2 Contract 재검사 할 일

- 작성일: 2026.12.08
- 목적: 포트폴리오 2번 제목과 축소본의 "122→0건"을 결과 섹션에서 뒷받침할 실행 기록 확보
- 현재 상태: Grain 분리 직후 원래 Contract 검사를 다시 돌린 기록 없음. 2026-11-13 pytest 통합 테스트의 `dbt build`에서 PASS 5회, FAIL 0회 기록은 있으나 로그가 저장소 밖에 있음

## 확인할 것

1. 수정 전 기준 122건 재현 (원천 데이터 기준)
2. 수정 후 같은 의미의 검사 0건 확인 (현재 dbt 테스트 기준)

## 1. 수정 전 기준 122건 재현

원천 PostgreSQL `customers` 테이블에서 한 사람이 계정마다 다른 `city`, `state`를 가진 수를 셈. 문제 정의의 "재구매 고객 2,997명 중 122명"과 같은 기준.

```sql
-- 계정이 2개 이상인 사람 수 (2,997 예상)
SELECT count(*) FROM (
    SELECT customer_unique_id
    FROM customers
    GROUP BY customer_unique_id
    HAVING count(*) > 1
) t;

-- 그중 계정마다 city, state가 다른 사람 수 (122 예상)
SELECT count(*) FROM (
    SELECT customer_unique_id
    FROM customers
    GROUP BY customer_unique_id
    HAVING count(DISTINCT (customer_city, customer_state)) > 1
) t;
```

- seed 직후 실행해야 Olist 원본 기준 값이 나옴. 원천 시뮬레이션으로 계정이 늘어난 뒤에는 값이 달라질 수 있음
- 우편번호까지 포함하면 252명이므로 `city`, `state`만 사용

## 2. 수정 후 0건 확인

검사 SQL: `dbt/tests/int_customer_history_no_conflicting_hash.sql`

- 같은 `customer_id`(사람 단위 `customer_unique_id`), 같은 `updated_at`에 `attribute_hash`가 2개 이상인 행을 찾음
- Grain 분리 이후 구독 축과 등급 축으로 나뉘어 있음. 수정 전 검사는 `city`, `state`가 들어간 단일 해시였음
- 즉 검사 이름과 판정 기준은 같고, 대상 속성이 바뀐 상태

실행 순서 (`scripts/verify_clean_clone.sh` 기준)

```bash
docker compose up -d --wait postgres seaweedfs
```

```bash
uv run python -m src.seed --seeded-at 2026-09-03T00:00:00Z
```

```bash
uv run python -m src.generator --seed 7 --logical-date 2026-09-04T00:00:00Z --orders 20 --initialize-metadata
```

```bash
uv run python -m src.ingestion --dag-id contract_recheck --logical-date 2026-09-04T00:00:00Z --tables <verify_clean_clone.sh의 tables 목록>
```

```bash
uv run python -m src.warehouse.publish --pipeline-name contract_recheck
```

- `publish`가 내부에서 `dbt build`를 실행하므로 이 테스트도 함께 돎
- 확인 위치: publish 출력 또는 dbt target 경로의 `run_results.json`에서 `int_customer_history_no_conflicting_hash` 상태가 `pass`, failures 0
- 1번 SQL은 seed 직후, generator 실행 전에 돌릴 것

## 기록할 것

- 실행 일시, 커밋 해시
- 1번 두 쿼리 결과 값
- 2번 테스트 status, failures 값, 로그 일부 (저장소 안 `docs/portfolio/` 아래에 저장)

## 결과가 나오면 반영할 곳

- `docs/portfolio/portfolio_problem_solving_compact.md` 2번 결과에 한 줄 추가. 예) "같은 사람, 같은 `updated_at` 해시 충돌 검사 재실행에서 122건 → 0건"
- `docs/portfolio/portfolio_problem_solving.md` 2번 약점표의 "재실행 기록 없음" 행 갱신
- 0건이 아니거나 비교 기준이 맞지 않으면 제목과 축소본의 "122→0건" 표현 재검토
