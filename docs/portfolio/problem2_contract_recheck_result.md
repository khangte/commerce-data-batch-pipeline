# 2번 고객 SCD2 Contract 재검사 결과

- 실행 일시: 2026-12-08 10:23~10:27 UTC
- 커밋: `257309f908fa81b3aae3143adff71ae5e6fdceba` (`docs/write-portfolio`)
- 실행 환경: 저장소를 임시 경로에 clone, 별도 compose project `cdp-contract-recheck`로 PostgreSQL, SeaweedFS 새 볼륨 생성 (`scripts/verify_clean_clone.sh` 순서와 같음)
- 할 일 문서: `docs/portfolio/problem2_contract_recheck_todo.md`

## 1. 수정 전 기준 122건 재현

`uv run python -m src.seed --seeded-at 2026-09-03T00:00:00Z` 직후, generator 실행 전 원천 `commerce_source.customers`에서 실행.

- seed 결과: `customers` 99,441행, `seed_run_id` `a1dacfb7-2104-443e-a474-2465ce909017`

```text
 multi_account_people
----------------------
                 2997

 conflicting_city_state
------------------------
                    122
```

- 계정이 2개 이상인 사람 2,997명 중 계정마다 `city`, `state`가 다른 사람 122명으로 문제 정의 값과 일치
- 원천 `customers`에는 우편번호 컬럼이 없어 우편번호 포함 252명 기준은 이번에 재현하지 않음

## 2. 수정 후 같은 판정 기준 0건 확인

generator, ingestion, publish 순서로 실행.

```bash
uv run python -m src.generator --seed 7 --logical-date 2026-09-04T00:00:00Z --orders 20 --initialize-metadata
uv run python -m src.ingestion --dag-id contract_recheck --logical-date 2026-09-04T00:00:00Z --tables customers customer_subscriptions customer_membership_tiers subscription_payments products sellers orders order_items order_payments
uv run python -m src.warehouse.publish --pipeline-name contract_recheck
```

publish 결과 일부:

```json
{"publish_run_id": "cfe3d5cb-9dae-4354-b3c9-e914587750b7", "status": "PUBLISHED", "previous_publish_run_id": null, "mart_row_counts": {"dimensions.dim_customer": 96116, "...": "..."}, "held_domains": []}
```

- publish 내부 `dbt build`가 이 테스트를 포함해 통과, 보류 도메인 없음
- publish는 성공 후 run 전용 target 경로를 지우므로 `run_results.json`이 남지 않음
- 그래서 게시된 `warehouse.duckdb` 복사본에 같은 테스트만 다시 실행해 결과 파일 확보

```bash
WAREHOUSE_PATH=<복사본>/cfe3d5cb-9dae-4354-b3c9-e914587750b7.duckdb \
  uv run dbt test --project-dir dbt --profiles-dir dbt \
  --target-path <임시 target> --select int_customer_history_no_conflicting_hash
```

```text
10:27:30  1 of 1 PASS int_customer_history_no_conflicting_hash ........................... [PASS in 0.12s]
10:27:31  Done. PASS=6 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=6
```

`run_results.json` (dbt 1.12.3, invocation `d4702177-8e0d-4631-aae0-a11b3cad8c8e`):

```text
test.commerce_data_platform.int_customer_history_no_conflicting_hash pass 0
```

- status `pass`, failures 0

## 비교 기준 주의

- 판정 기준은 같음: 같은 사람(`customer_unique_id`), 같은 `updated_at`에 `attribute_hash`가 2개 이상이면 위반
- 대상 속성은 다름: 수정 전 해시는 `city`, `state` 포함 단일 해시, 수정 후는 구독 축과 등급 축 해시로 `city`, `state`가 빠짐
- 원천에서 계정마다 `city`, `state`가 다른 122명은 그대로 존재함. 0건은 이 값을 사람 단위 이력 해시에서 분리했기 때문이고, 원천 충돌이 사라진 것은 아님
- 따라서 "122→0건"은 "같은 검사 기준의 위반 건수"로만 서술해야 함
