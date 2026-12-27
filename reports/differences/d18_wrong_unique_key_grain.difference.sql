-- MergeAgain SQL difference for fixture d18_wrong_unique_key_grain
-- Unique key coarser than the output grain deletes unrelated partitions
-- Contract: mode=exact key=['customer_id', 'event_day'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=missing_rows
-- Summary: row multisets differ: 1 missing row(s) from incremental result, 0 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed missing: [[1,"2024-01-01",10]]
-- Incremental relation: main."d18_wrong_unique_key_grain"
-- Full-rebuild twin:    main."d18_wrong_unique_key_grain__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d18_wrong_unique_key_grain__full" EXCEPT ALL SELECT * FROM main."d18_wrong_unique_key_grain")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d18_wrong_unique_key_grain" EXCEPT ALL SELECT * FROM main."d18_wrong_unique_key_grain__full");
