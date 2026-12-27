-- MergeAgain SQL difference for fixture d03_strict_watermark_append
-- Strict event-time watermark drops a late event (append)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=missing_rows
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 0 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,1,10,"2024-01-01 10:00:00"]]
-- Incremental relation: main."d03_strict_watermark_append"
-- Full-rebuild twin:    main."d03_strict_watermark_append__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d03_strict_watermark_append__full" EXCEPT ALL SELECT * FROM main."d03_strict_watermark_append")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d03_strict_watermark_append" EXCEPT ALL SELECT * FROM main."d03_strict_watermark_append__full");
