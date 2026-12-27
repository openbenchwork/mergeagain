-- MergeAgain SQL difference for fixture d19_missing_unique_key_delete_insert
-- delete+insert without unique_key silently degrades to append in dbt-duckdb
-- Contract: mode=exact key=['customer_id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[2,20,"2024-01-02 10:00:00"]]
-- Incremental relation: main."d19_missing_unique_key_delete_insert"
-- Full-rebuild twin:    main."d19_missing_unique_key_delete_insert__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d19_missing_unique_key_delete_insert__full" EXCEPT ALL SELECT * FROM main."d19_missing_unique_key_delete_insert")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d19_missing_unique_key_delete_insert" EXCEPT ALL SELECT * FROM main."d19_missing_unique_key_delete_insert__full");
