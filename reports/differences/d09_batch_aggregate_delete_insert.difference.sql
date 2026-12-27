-- MergeAgain SQL difference for fixture d09_batch_aggregate_delete_insert
-- Batch-scoped aggregate overwrites prior totals (delete+insert)
-- Contract: mode=exact key=['customer_id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=row_mismatch
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,17,"2024-01-04 10:00:00"]]
-- observed extra: [[1,7,"2024-01-04 10:00:00"]]
-- Incremental relation: main."d09_batch_aggregate_delete_insert"
-- Full-rebuild twin:    main."d09_batch_aggregate_delete_insert__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d09_batch_aggregate_delete_insert__full" EXCEPT ALL SELECT * FROM main."d09_batch_aggregate_delete_insert")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d09_batch_aggregate_delete_insert" EXCEPT ALL SELECT * FROM main."d09_batch_aggregate_delete_insert__full");
