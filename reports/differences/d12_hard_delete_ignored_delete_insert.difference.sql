-- MergeAgain SQL difference for fixture d12_hard_delete_ignored_delete_insert
-- Physical source delete is never propagated (delete+insert)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[1,1,10,"2024-01-01 10:00:00",1]]
-- Incremental relation: main."d12_hard_delete_ignored_delete_insert"
-- Full-rebuild twin:    main."d12_hard_delete_ignored_delete_insert__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d12_hard_delete_ignored_delete_insert__full" EXCEPT ALL SELECT * FROM main."d12_hard_delete_ignored_delete_insert")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d12_hard_delete_ignored_delete_insert" EXCEPT ALL SELECT * FROM main."d12_hard_delete_ignored_delete_insert__full");
