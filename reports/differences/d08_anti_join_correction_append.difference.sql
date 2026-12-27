-- MergeAgain SQL difference for fixture d08_anti_join_correction_append
-- Anti-join on primary key ignores corrected records (append)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=row_mismatch
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,1,15,"2024-01-02 10:00:00"]]
-- observed extra: [[1,1,10,"2024-01-01 10:00:00"]]
-- Incremental relation: main."d08_anti_join_correction_append"
-- Full-rebuild twin:    main."d08_anti_join_correction_append__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d08_anti_join_correction_append__full" EXCEPT ALL SELECT * FROM main."d08_anti_join_correction_append")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d08_anti_join_correction_append" EXCEPT ALL SELECT * FROM main."d08_anti_join_correction_append__full");
