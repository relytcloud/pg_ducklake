-- Upstream: test/sql/alter/set_not_null_missing_stats.test
-- SET NOT NULL on columns that have no column stats: nested columns and columns of empty tables.
-- Skip: STRUCT and MAP column types have no PostgreSQL spelling; arrays cover the nested case.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_snnms_with_null (l integer[]) USING ducklake;
INSERT INTO upstream_snnms_with_null VALUES (ARRAY[1]), (NULL);
ALTER TABLE upstream_snnms_with_null ALTER l SET NOT NULL;
INSERT INTO upstream_snnms_with_null VALUES (NULL);
SELECT count(*) FROM upstream_snnms_with_null WHERE l IS NULL;
CREATE TABLE upstream_snnms_nested (l integer[], m text[]) USING ducklake;
INSERT INTO upstream_snnms_nested VALUES (ARRAY[1], ARRAY['a']);
ALTER TABLE upstream_snnms_nested ALTER l SET NOT NULL;
ALTER TABLE upstream_snnms_nested ALTER m SET NOT NULL;
INSERT INTO upstream_snnms_nested VALUES (NULL, ARRAY['b']);
CREATE TABLE upstream_snnms_empty (i integer) USING ducklake;
ALTER TABLE upstream_snnms_empty ALTER i SET NOT NULL;
BEGIN;
CREATE TABLE upstream_snnms_local_empty (i integer) USING ducklake;
ALTER TABLE upstream_snnms_local_empty ALTER i SET NOT NULL;
COMMIT;
INSERT INTO upstream_snnms_empty VALUES (NULL);
INSERT INTO upstream_snnms_local_empty VALUES (NULL);
DROP TABLE upstream_snnms_with_null, upstream_snnms_nested, upstream_snnms_empty, upstream_snnms_local_empty;
