-- MergeAgain SQL difference for fixture d05_running_sum_append_boundary
-- Inclusive watermark doubles the timestamp boundary on a running aggregate (append)
-- Contract: mode=exact key=['customer_id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[2,40,"2024-01-02 10:00:00"]]
-- Incremental relation: main."d05_running_sum_append_boundary"
-- Full-rebuild twin:    main."d05_running_sum_append_boundary__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d05_running_sum_append_boundary__full" EXCEPT ALL SELECT * FROM main."d05_running_sum_append_boundary")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d05_running_sum_append_boundary" EXCEPT ALL SELECT * FROM main."d05_running_sum_append_boundary__full");
