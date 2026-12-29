-- Upstream: test/sql/transaction/failed_commit_releases_transaction.test
-- A failed commit releases its DuckLake transaction; later commits still work.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_failed_commit_rel (k integer, v integer) USING ducklake;
INSERT INTO upstream_failed_commit_rel VALUES (1, 1);
SELECT r['count']::bigint AS connections FROM ducklake.query($$ SELECT count FROM duckdb_connection_count() $$) AS r \gset

CALL ducklake.set_option('require_commit_message', true);
INSERT INTO upstream_failed_commit_rel VALUES (2, 2);
INSERT INTO upstream_failed_commit_rel VALUES (2, 2);
INSERT INTO upstream_failed_commit_rel VALUES (2, 2);
SELECT ducklake.raw_query($$ SET immediate_transaction_mode = true $$);
INSERT INTO upstream_failed_commit_rel VALUES (2, 2);
SELECT ducklake.raw_query($$ RESET immediate_transaction_mode $$);
SELECT r['count']::bigint <= :connections AS connections_released
FROM ducklake.query($$ SELECT count FROM duckdb_connection_count() $$) AS r;

CALL ducklake.set_option('require_commit_message', false);
INSERT INTO upstream_failed_commit_rel VALUES (3, 3);
SELECT * FROM upstream_failed_commit_rel ORDER BY k;

DROP TABLE upstream_failed_commit_rel;
