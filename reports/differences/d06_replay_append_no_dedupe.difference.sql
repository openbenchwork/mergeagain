-- MergeAgain SQL difference for fixture d06_replay_append_no_dedupe
-- Replayed batch is appended again without idempotency (append)
-- Contract: mode=exact key=['id'] ignore_columns=[] retention=none
-- First divergence: batch 2 kind=extra_rows
-- Summary: row multisets differ: 0 missing row(s) from incremental result, 1 extra row(s) in incremental result
-- Minimal history: 2 batch(es), 2 operation(s)
-- observed extra: [[4,2,5,"2024-01-03 10:00:00"]]
-- Incremental relation: main."d06_replay_append_no_dedupe"
-- Full-rebuild twin:    main."d06_replay_append_no_dedupe__full"

SELECT 'missing_from_incremental' AS difference, *
FROM (SELECT * FROM main."d06_replay_append_no_dedupe__full" EXCEPT ALL SELECT * FROM main."d06_replay_append_no_dedupe")
UNION ALL
SELECT 'extra_in_incremental' AS difference, *
FROM (SELECT * FROM main."d06_replay_append_no_dedupe" EXCEPT ALL SELECT * FROM main."d06_replay_append_no_dedupe__full");
