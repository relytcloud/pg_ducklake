-- Upstream: test/sql/alter/not_null_noop.test
-- SET NOT NULL on a NOT NULL column and DROP NOT NULL on a nullable column change nothing.
CREATE TABLE upstream_nnn_t (i integer, j integer NOT NULL) USING ducklake;
SELECT count(*) AS snapshots FROM ducklake.ducklake_snapshot \gset
ALTER TABLE upstream_nnn_t ALTER COLUMN j SET NOT NULL;
ALTER TABLE upstream_nnn_t ALTER COLUMN i DROP NOT NULL;
BEGIN;
ALTER TABLE upstream_nnn_t ALTER COLUMN j SET NOT NULL;
ALTER TABLE upstream_nnn_t ALTER COLUMN i DROP NOT NULL;
COMMIT;
SELECT count(*) = :snapshots AS no_new_snapshot FROM ducklake.ducklake_snapshot;
SELECT column_name, is_nullable FROM information_schema.columns
WHERE table_name = 'upstream_nnn_t' ORDER BY ordinal_position;
SELECT c.column_name, c.nulls_allowed
FROM ducklake.ducklake_column c JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_nnn_t' AND c.end_snapshot IS NULL ORDER BY c.column_order;
INSERT INTO upstream_nnn_t VALUES (1, NULL);
INSERT INTO upstream_nnn_t VALUES (NULL, 1);
DROP TABLE upstream_nnn_t;
