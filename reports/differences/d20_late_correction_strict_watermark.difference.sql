-- MergeAgain SQL difference for fixture d20_late_correction_strict_watermark
-- Late correction with an earlier event_time is dropped by a strict watermark (merge)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=missing_rows
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 0 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,1,15,"2023-12-31 10:00:00"]]
-- Incremental relation: main."d20_late_correction_strict_watermark"
-- Full-rebuild twin:    main."d20_late_correction_strict_watermark__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d20_late_correction_strict_watermark__full" EXCEPT ALL SELECT * FROM main."d20_late_correction_strict_watermark")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d20_late_correction_strict_watermark" EXCEPT ALL SELECT * FROM main."d20_late_correction_strict_watermark__full");
