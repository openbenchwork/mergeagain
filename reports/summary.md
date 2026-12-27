# MergeAgain corpus report

Generated deterministically by `mergeagain corpus` (no timestamps or wall-clock fields).

Pinned engine: `dbt_core=1.12.8`, `dbt_duckdb=1.12.0`, `duckdb=2.0.1`, `engine_schema=1`, `mergeagain=0.1.0`.

## Totals

| Metric | Value |
|---|---|
| Fixtures | 40 |
| Expectation met | 40 / 40 |
| Defective detected | 20 / 20 |
| Equivalent controls clean | 20 / 20 |
| Histories executed | 100 |
| Failing fixtures minimized | 20 |
| Minimal reduction (batches) | 79 -> 40 |
| Minimal reduction (ops) | 112 -> 41 |
| Unique minimized-history evaluations | 82 |

## Defective fixtures

| Fixture | Failure pattern | Strategy | Generator | Diverges at batch | Kind | Batches B->M | Ops B->M | Oracle calls (unique) |
|---|---|---|---|---|---|---|---|---|
| `d01_strict_watermark_delete_insert` | late_arrival_missed | delete+insert | late_arrival | 4 | row_mismatch | 4->2 | 5->2 | 13 (4) |
| `d02_strict_watermark_merge` | late_arrival_missed | merge | late_arrival | 4 | row_mismatch | 4->2 | 5->2 | 13 (4) |
| `d03_strict_watermark_append` | late_arrival_missed | append | late_arrival | 4 | missing_rows | 4->2 | 5->2 | 13 (4) |
| `d04_inclusive_watermark_append` | boundary_duplication | append | equal_timestamps | 2 | extra_rows | 4->2 | 5->2 | 12 (3) |
| `d05_running_sum_append_boundary` | boundary_duplication | append | equal_timestamps | 2 | extra_rows | 4->2 | 5->2 | 12 (3) |
| `d06_replay_append_no_dedupe` | duplicate_replay_not_idempotent | append | duplicate_batch | 4 | extra_rows | 4->2 | 7->2 | 23 (8) |
| `d07_anti_join_correction_merge` | correction_ignored | merge | correction | 4 | row_mismatch | 4->2 | 6->2 | 13 (4) |
| `d08_anti_join_correction_append` | correction_ignored | append | correction | 4 | row_mismatch | 4->2 | 6->2 | 13 (4) |
| `d09_batch_aggregate_delete_insert` | batch_scoped_aggregate_overwrite | delete+insert | chronological | 2 | row_mismatch | 4->2 | 5->2 | 13 (4) |
| `d10_batch_aggregate_merge` | batch_scoped_aggregate_overwrite | merge | chronological | 2 | row_mismatch | 4->2 | 5->2 | 13 (4) |
| `d11_hard_delete_ignored_merge` | hard_delete_ignored | merge | hard_delete | 4 | extra_rows | 4->2 | 6->2 | 13 (4) |
| `d12_hard_delete_ignored_delete_insert` | hard_delete_ignored | delete+insert | hard_delete | 4 | extra_rows | 4->2 | 6->2 | 13 (4) |
| `d13_soft_delete_stale_row_append` | soft_delete_stale_row | append | soft_delete | 4 | extra_rows | 4->2 | 6->2 | 13 (4) |
| `d14_soft_delete_stale_group_delete_insert` | soft_delete_stale_group | delete+insert | soft_delete | 4 | extra_rows | 4->2 | 6->2 | 13 (4) |
| `d15_key_change_stale_delete_insert` | grouping_key_stale_group | delete+insert | key_change | 4 | row_mismatch | 4->2 | 6->2 | 13 (4) |
| `d16_key_change_stale_merge` | grouping_key_stale_group | merge | key_change | 4 | row_mismatch | 4->2 | 6->2 | 13 (4) |
| `d17_merge_duplicate_source_keys` | merge_duplicate_key_source | merge | chronological | 2 | duplicate_keys | 3->2 | 6->3 | 15 (6) |
| `d18_wrong_unique_key_grain` | wrong_unique_key_grain | delete+insert | chronological | 2 | missing_rows | 4->2 | 5->2 | 13 (4) |
| `d19_missing_unique_key_delete_insert` | missing_unique_key_appends | delete+insert | chronological | 2 | extra_rows | 4->2 | 5->2 | 12 (3) |
| `d20_late_correction_strict_watermark` | late_correction_missed | merge | correction | 4 | row_mismatch | 4->2 | 6->2 | 12 (3) |

## Control fixtures

| Fixture | Strategy | Unique key | Contract | Histories run | Status |
|---|---|---|---|---|---|
| `ctrl_affected_delete_insert` | delete+insert | customer_id | exact | 4 | equivalent on all histories |
| `ctrl_affected_merge` | merge | customer_id | exact | 4 | equivalent on all histories |
| `ctrl_affected_merge_multi_measure` | merge | customer_id | exact | 4 | equivalent on all histories |
| `ctrl_append_anti_join` | append | - | exact | 4 | equivalent on all histories |
| `ctrl_append_latest_batch_immutable` | append | - | exact | 3 | equivalent on all histories |
| `ctrl_append_latest_batch_immutable_six` | append | - | exact | 3 | equivalent on all histories |
| `ctrl_daily_grain_composite_key_delete_insert` | delete+insert | customer_id, event_day | exact | 4 | equivalent on all histories |
| `ctrl_event_level_delete_insert` | delete+insert | id | exact | 5 | equivalent on all histories |
| `ctrl_full_recompute_delete_insert_cleanup` | delete+insert | customer_id | exact | 3 | equivalent on all histories |
| `ctrl_full_recompute_merge_cleanup` | merge | customer_id | exact | 3 | equivalent on all histories |
| `ctrl_history_retaining_first_seen` | merge | customer_id | keyed (ignores first_seen_seq); declared history | 3 | equivalent on all histories |
| `ctrl_key_change_recompute_merge` | merge | customer_id | exact | 3 | equivalent on all histories |
| `ctrl_latest_per_key_delete_insert` | delete+insert | customer_id | keyed | 5 | equivalent on all histories |
| `ctrl_latest_per_key_merge` | merge | customer_id | keyed | 5 | equivalent on all histories |
| `ctrl_row_delete_insert_latest` | delete+insert | customer_id | exact | 6 | equivalent on all histories |
| `ctrl_row_merge_ingest_watermark` | merge | id | exact | 6 | equivalent on all histories |
| `ctrl_row_merge_latest` | merge | customer_id | exact | 5 | equivalent on all histories |
| `ctrl_soft_delete_affected_delete_insert` | delete+insert | customer_id | exact | 4 | equivalent on all histories |
| `ctrl_soft_delete_cleanup_delete_insert` | delete+insert | customer_id | exact | 3 | equivalent on all histories |
| `ctrl_soft_delete_cleanup_merge` | merge | customer_id | exact | 3 | equivalent on all histories |

## Failure patterns (defective fixtures)

| Pattern | Detected | Total |
|---|---|---|
| batch_scoped_aggregate_overwrite | 2 | 2 |
| boundary_duplication | 2 | 2 |
| correction_ignored | 2 | 2 |
| duplicate_replay_not_idempotent | 1 | 1 |
| grouping_key_stale_group | 2 | 2 |
| hard_delete_ignored | 2 | 2 |
| late_arrival_missed | 3 | 3 |
| late_correction_missed | 1 | 1 |
| merge_duplicate_key_source | 1 | 1 |
| missing_unique_key_appends | 1 | 1 |
| soft_delete_stale_group | 1 | 1 |
| soft_delete_stale_row | 1 | 1 |
| wrong_unique_key_grain | 1 | 1 |

## Strategies

| Strategy | Fixtures | Defective detected | Controls clean |
|---|---|---|---|
| append | 9 | 6 / 6 | 3 / 3 |
| delete+insert | 15 | 7 / 7 | 8 / 8 |
| merge | 16 | 7 / 7 | 9 / 9 |

## Minimal divergence signatures

| Signature | Minimized fixtures |
|---|---|
| duplicate_keys | 1 |
| extra_rows | 10 |
| missing_rows | 5 |
| row_mismatch | 4 |
