-- ducklake.recycle_ddb() is refused inside a transaction block.
BEGIN;
CALL ducklake.recycle_ddb();
ROLLBACK;

-- The refusal is an ordinary error: the session goes on.
CALL ducklake.recycle_ddb();
SELECT 1 AS session_alive;
