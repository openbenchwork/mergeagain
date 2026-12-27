-- MergeAgain SQL difference for fixture d10_batch_aggregate_merge
-- Batch-scoped aggregate overwrites prior totals (merge)
-- Contract: mode=exact key=['customer_id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=row_mismatch
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,17,"2024-01-04 10:00:00"]]
-- observed extra: [[1,7,"2024-01-04 10:00:00"]]
-- Incremental relation: main."d10_batch_aggregate_merge"
-- Full-rebuild twin:    main."d10_batch_aggregate_merge__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d10_batch_aggregate_merge__full" EXCEPT ALL SELECT * FROM main."d10_batch_aggregate_merge")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d10_batch_aggregate_merge" EXCEPT ALL SELECT * FROM main."d10_batch_aggregate_merge__full");
