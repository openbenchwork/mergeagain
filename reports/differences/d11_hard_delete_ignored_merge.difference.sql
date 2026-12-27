-- MergeAgain SQL difference for fixture d11_hard_delete_ignored_merge
-- Physical source delete is never propagated (merge)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[1,1,10,"2024-01-01 10:00:00",1]]
-- Incremental relation: main."d11_hard_delete_ignored_merge"
-- Full-rebuild twin:    main."d11_hard_delete_ignored_merge__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d11_hard_delete_ignored_merge__full" EXCEPT ALL SELECT * FROM main."d11_hard_delete_ignored_merge")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d11_hard_delete_ignored_merge" EXCEPT ALL SELECT * FROM main."d11_hard_delete_ignored_merge__full");
