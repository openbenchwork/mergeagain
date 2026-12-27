-- MergeAgain SQL difference for fixture d04_inclusive_watermark_append
-- Inclusive event-time watermark re-appends boundary rows (append)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[2,2,20,"2024-01-02 10:00:00"]]
-- Incremental relation: main."d04_inclusive_watermark_append"
-- Full-rebuild twin:    main."d04_inclusive_watermark_append__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d04_inclusive_watermark_append__full" EXCEPT ALL SELECT * FROM main."d04_inclusive_watermark_append")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d04_inclusive_watermark_append" EXCEPT ALL SELECT * FROM main."d04_inclusive_watermark_append__full");
