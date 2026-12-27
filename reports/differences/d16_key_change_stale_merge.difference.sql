-- MergeAgain SQL difference for fixture d16_key_change_stale_merge
-- Grouping-key change leaves the old group's aggregate behind (merge)
-- Contract: mode=exact key=['customer_id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[1,10,1,"2024-01-01 10:00:00"]]
-- Incremental relation: main."d16_key_change_stale_merge"
-- Full-rebuild twin:    main."d16_key_change_stale_merge__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d16_key_change_stale_merge__full" EXCEPT ALL SELECT * FROM main."d16_key_change_stale_merge")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d16_key_change_stale_merge" EXCEPT ALL SELECT * FROM main."d16_key_change_stale_merge__full");
