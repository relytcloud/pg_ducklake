-- Upstream: test/sql/time_travel/time_travel_cte_replaced_table.test
-- A copied time travel scan reads the table that existed at its snapshot.
-- CREATE OR REPLACE TABLE is spelled as DROP plus CREATE in one transaction.

CREATE TABLE upstream_tt_cte USING ducklake AS SELECT g AS id FROM generate_series(0, 99) AS g;
SELECT max(r['snapshot_id']::bigint) AS v1 FROM ducklake.snapshots() AS r \gset
SELECT r['snapshot_time']::timestamptz::text AS ts1 FROM ducklake.snapshots() AS r
WHERE r['snapshot_id']::bigint = :v1 \gset
INSERT INTO upstream_tt_cte SELECT g FROM generate_series(100, 149) AS g;
BEGIN;
CREATE TABLE upstream_tt_cte_new USING ducklake AS SELECT * FROM upstream_tt_cte;
DROP TABLE upstream_tt_cte;
ALTER TABLE upstream_tt_cte_new RENAME TO upstream_tt_cte;
COMMIT;

WITH p AS NOT MATERIALIZED (
    SELECT r['id']::integer AS id FROM ducklake.time_travel('public', 'upstream_tt_cte', :v1) AS r)
SELECT count(*) FROM p a JOIN p b USING (id);
WITH p AS NOT MATERIALIZED (
    SELECT r['id']::integer AS id FROM ducklake.time_travel('public', 'upstream_tt_cte', :'ts1'::timestamptz) AS r)
SELECT count(*) FROM p a JOIN p b USING (id);
WITH p AS NOT MATERIALIZED (SELECT * FROM upstream_tt_cte)
SELECT count(*) FROM p a JOIN p b USING (id);

CREATE TABLE upstream_tt_cte_u USING ducklake AS SELECT g AS id FROM generate_series(0, 9) AS g;
SELECT max(r['snapshot_id']::bigint) AS v2 FROM ducklake.snapshots() AS r \gset
DROP TABLE upstream_tt_cte_u;
WITH p AS NOT MATERIALIZED (
    SELECT r['id']::integer AS id FROM ducklake.time_travel('public', 'upstream_tt_cte_u', :v2) AS r)
SELECT count(*) FROM p a JOIN p b USING (id);

BEGIN;
ALTER TABLE upstream_tt_cte ADD COLUMN v integer;
INSERT INTO upstream_tt_cte VALUES (1000, 7);
WITH p AS NOT MATERIALIZED (SELECT * FROM upstream_tt_cte)
SELECT count(*), sum(a.v) FROM p a JOIN p b USING (id);
ROLLBACK;

DROP TABLE upstream_tt_cte;
