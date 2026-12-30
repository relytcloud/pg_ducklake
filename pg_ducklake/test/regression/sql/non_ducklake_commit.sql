-- Regression: COMMIT in a backend that never touched DuckLake must not crash.
CREATE TABLE nl_commit_heap (id int);
BEGIN;
INSERT INTO nl_commit_heap VALUES (1);
COMMIT;
SELECT count(*) FROM nl_commit_heap;
DROP TABLE nl_commit_heap;
