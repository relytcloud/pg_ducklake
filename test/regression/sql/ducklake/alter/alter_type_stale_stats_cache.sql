-- Upstream: test/sql/alter/alter_type_stale_stats_cache.test
-- Cached table stats must not keep the pre-ALTER column type.
CREATE TABLE upstream_atssc_t (c integer) USING ducklake;
INSERT INTO upstream_atssc_t SELECT i FROM generate_series(0, 99) AS g(i);
-- warm the stats cache before the retype
SELECT count(*) FROM upstream_atssc_t WHERE c >= 10;
ALTER TABLE upstream_atssc_t ALTER COLUMN c TYPE bigint;
SELECT count(*) FROM upstream_atssc_t WHERE c >= 10;
SELECT * FROM ducklake.query($$ SELECT stats(c) FROM pgducklake.public.upstream_atssc_t LIMIT 1 $$);
CREATE TABLE upstream_atssc_t2 (c integer) USING ducklake;
INSERT INTO upstream_atssc_t2 SELECT i FROM generate_series(0, 99) AS g(i);
SELECT count(*) FROM upstream_atssc_t2 WHERE c >= 10;
BEGIN;
ALTER TABLE upstream_atssc_t2 ALTER COLUMN c TYPE bigint;
SELECT count(*) FROM upstream_atssc_t2 WHERE c >= 10;
COMMIT;
SELECT count(*) FROM upstream_atssc_t2 WHERE c >= 10;
SELECT * FROM ducklake.query($$ SELECT stats(c) FROM pgducklake.public.upstream_atssc_t2 LIMIT 1 $$);
CREATE TABLE upstream_atssc_t3 (c numeric(9,2)) USING ducklake;
INSERT INTO upstream_atssc_t3 SELECT i FROM generate_series(0, 99) AS g(i);
SELECT count(*) FROM upstream_atssc_t3 WHERE c >= 10;
ALTER TABLE upstream_atssc_t3 ALTER COLUMN c TYPE numeric(18,2);
SELECT count(*) FROM upstream_atssc_t3 WHERE c >= 10;
-- rollback keeps the cached stats valid
CREATE TABLE upstream_atssc_t4 (c integer) USING ducklake;
INSERT INTO upstream_atssc_t4 SELECT i FROM generate_series(0, 99) AS g(i);
SELECT count(*) FROM upstream_atssc_t4 WHERE c >= 10;
BEGIN;
ALTER TABLE upstream_atssc_t4 ALTER COLUMN c TYPE bigint;
SELECT count(*) FROM upstream_atssc_t4 WHERE c >= 10;
ROLLBACK;
SELECT count(*) FROM upstream_atssc_t4 WHERE c >= 10;
SELECT * FROM ducklake.query($$ SELECT stats(c) FROM pgducklake.public.upstream_atssc_t4 LIMIT 1 $$);
DROP TABLE upstream_atssc_t, upstream_atssc_t2, upstream_atssc_t3, upstream_atssc_t4;
