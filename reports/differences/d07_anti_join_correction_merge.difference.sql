-- MergeAgain SQL difference for fixture d07_anti_join_correction_merge
-- Anti-join on primary key ignores corrected records (merge)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=row_mismatch
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,1,15,"2024-01-02 10:00:00"]]
-- observed extra: [[1,1,10,"2024-01-01 10:00:00"]]
-- Incremental relation: main."d07_anti_join_correction_merge"
-- Full-rebuild twin:    main."d07_anti_join_correction_merge__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d07_anti_join_correction_merge__full" EXCEPT ALL SELECT * FROM main."d07_anti_join_correction_merge")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d07_anti_join_correction_merge" EXCEPT ALL SELECT * FROM main."d07_anti_join_correction_merge__full");
