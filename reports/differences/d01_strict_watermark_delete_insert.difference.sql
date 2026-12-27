-- MergeAgain SQL difference for fixture d01_strict_watermark_delete_insert
-- Strict event-time watermark drops a late event (delete+insert)
-- Contract: mode=exact key=['customer_id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=missing_rows
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 0 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,10,"2024-01-01 10:00:00"]]
-- Incremental relation: main."d01_strict_watermark_delete_insert"
-- Full-rebuild twin:    main."d01_strict_watermark_delete_insert__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d01_strict_watermark_delete_insert__full" EXCEPT ALL SELECT * FROM main."d01_strict_watermark_delete_insert")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d01_strict_watermark_delete_insert" EXCEPT ALL SELECT * FROM main."d01_strict_watermark_delete_insert__full");
