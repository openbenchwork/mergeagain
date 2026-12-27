-- MergeAgain SQL difference for fixture d13_soft_delete_stale_row_append
-- Soft-deleted row remains active when deletes are only filtered on insert (append)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[1,1,10,"2024-01-01 10:00:00"]]
-- Incremental relation: main."d13_soft_delete_stale_row_append"
-- Full-rebuild twin:    main."d13_soft_delete_stale_row_append__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d13_soft_delete_stale_row_append__full" EXCEPT ALL SELECT * FROM main."d13_soft_delete_stale_row_append")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d13_soft_delete_stale_row_append" EXCEPT ALL SELECT * FROM main."d13_soft_delete_stale_row_append__full");
