-- The settings and functions of the removed native writer are still accepted and do nothing.
SELECT name, setting, unit, context, vartype, min_val, max_val, short_desc
FROM pg_settings
WHERE name = 'ducklake.enable_direct_insert' OR name LIKE 'ducklake.native\_writer\_%'
ORDER BY name;

SET ducklake.enable_direct_insert = off;
SET ducklake.native_writer_reservation_queue = off;
SET ducklake.native_writer_reservation_queue_wait_ms = 25;
SET ducklake.native_writer_max_retry_count = 20;
SET ducklake.native_writer_retry_wait_ms = 5;
SET ducklake.native_writer_retry_backoff = 2;
SELECT name, setting FROM pg_settings
WHERE name = 'ducklake.enable_direct_insert' OR name LIKE 'ducklake.native\_writer\_%'
ORDER BY name;

CREATE TABLE deprecated_nw (id int, v text) USING ducklake;
SELECT * FROM ducklake.ensure_inlined_data_table('deprecated_nw'::regclass);
SELECT * FROM ducklake.ensure_inlined_data_table('public', 'deprecated_nw');
CALL ducklake.set_option('data_inlining_row_limit', 100);
INSERT INTO deprecated_nw VALUES (1, 'values');
PREPARE deprecated_nw_unnest (int[], text[]) AS
INSERT INTO deprecated_nw SELECT unnest($1), unnest($2);
EXECUTE deprecated_nw_unnest(ARRAY[2], ARRAY['unnest']);
DEALLOCATE deprecated_nw_unnest;
SELECT * FROM deprecated_nw ORDER BY id;
DROP TABLE deprecated_nw;
CALL ducklake.set_option('data_inlining_row_limit', 0);

SELECT * FROM ducklake.direct_insert_stats();
SELECT * FROM ducklake.native_writer_stats();
SELECT ducklake.reset_direct_insert_stats();
SELECT ducklake.reset_native_writer_stats();

RESET ducklake.enable_direct_insert;
RESET ducklake.native_writer_reservation_queue;
RESET ducklake.native_writer_reservation_queue_wait_ms;
RESET ducklake.native_writer_max_retry_count;
RESET ducklake.native_writer_retry_wait_ms;
RESET ducklake.native_writer_retry_backoff;
