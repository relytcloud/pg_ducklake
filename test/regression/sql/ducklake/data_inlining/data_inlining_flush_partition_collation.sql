-- Upstream: test/sql/data_inlining/data_inlining_flush_partition_collation.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
SELECT ducklake.raw_query($$ SET default_collation = 'nocase' $$);
CREATE TABLE upstream_flush_pcoll (id integer, v text) USING ducklake;
CALL ducklake.set_partition('upstream_flush_pcoll'::regclass, 'v');
INSERT INTO upstream_flush_pcoll VALUES (1, 'A'), (2, 'a');
DELETE FROM upstream_flush_pcoll WHERE id = 2;
SELECT r['rows_flushed']::bigint AS rows_flushed FROM ducklake.flush_inlined_data('upstream_flush_pcoll'::regclass) AS r;
SELECT id FROM upstream_flush_pcoll ORDER BY id;
SELECT ducklake.raw_query($$ RESET default_collation $$);
SELECT id FROM upstream_flush_pcoll ORDER BY id;
DROP TABLE upstream_flush_pcoll;
CALL ducklake.set_option('data_inlining_row_limit', 0);
