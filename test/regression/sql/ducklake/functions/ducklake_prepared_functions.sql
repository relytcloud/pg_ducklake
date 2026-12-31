-- Upstream: test/sql/functions/ducklake_prepared_functions.test
-- Prepared DuckLake table functions are rebound on every execution.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_prepared_fn (i integer) USING ducklake;
INSERT INTO upstream_prepared_fn VALUES (1);

PREPARE upstream_p_snapshots AS SELECT count(*) AS snapshots FROM ducklake.snapshots();
PREPARE upstream_p_current AS SELECT r['id']::bigint AS current_id FROM ducklake.current_snapshot() r;
PREPARE upstream_p_last AS SELECT r['id']::bigint AS last_id FROM ducklake.last_committed_snapshot() r;
PREPARE upstream_p_table_info AS
SELECT r['file_count']::bigint AS file_count FROM ducklake.table_info() r
WHERE r['table_name']::text = 'upstream_prepared_fn';
PREPARE upstream_p_list_files AS SELECT count(*) AS files FROM ducklake.list_files('upstream_prepared_fn'::regclass);
PREPARE upstream_p_expire AS
SELECT count(*) AS expirable
FROM ducklake.query($$SELECT * FROM ducklake_expire_snapshots('pgducklake', older_than => '2099-01-01'::TIMESTAMPTZ, dry_run => true)$$);
PREPARE upstream_p_cleanup AS
SELECT count(*) AS old_files
FROM ducklake.query($$SELECT * FROM ducklake_cleanup_old_files('pgducklake', cleanup_all => true, dry_run => true)$$) r
WHERE r['path']::text LIKE '%/upstream_prepared_fn/%';

EXECUTE upstream_p_snapshots \gset before_
EXECUTE upstream_p_current \gset before_
EXECUTE upstream_p_last \gset before_
EXECUTE upstream_p_expire \gset before_
EXECUTE upstream_p_table_info;
EXECUTE upstream_p_list_files;
EXECUTE upstream_p_cleanup;

INSERT INTO upstream_prepared_fn VALUES (2);

EXECUTE upstream_p_snapshots \gset after_
EXECUTE upstream_p_current \gset after_
EXECUTE upstream_p_last \gset after_
EXECUTE upstream_p_expire \gset after_
SELECT :after_snapshots - :before_snapshots AS new_snapshots,
       :after_current_id - :before_current_id AS current_advanced,
       :after_last_id - :before_last_id AS last_advanced,
       :after_expirable - :before_expirable AS new_expirable;
EXECUTE upstream_p_table_info;
EXECUTE upstream_p_list_files;

SELECT count(*) AS merged FROM ducklake.merge_adjacent_files('upstream_prepared_fn'::regclass);
EXECUTE upstream_p_list_files;
EXECUTE upstream_p_cleanup;

-- an orphaned file stops being one once a table owns it
SELECT value || 'upstream_prepared_fn_orphan.parquet' AS orphan
FROM ducklake.options() WHERE option_name = 'data_path' \gset
SELECT format('COPY (SELECT 42 AS i) TO %L', :'orphan') AS copy_query,
       format('SELECT * FROM ducklake_delete_orphaned_files(''pgducklake'', cleanup_all => true, dry_run => true) WHERE path = %L',
              :'orphan') AS orphan_query,
       format('SELECT * FROM ducklake_add_data_files(''pgducklake'', ''upstream_prepared_fn'', %L, schema => ''public'')',
              :'orphan') AS add_query \gset
SELECT ducklake.raw_query(:'copy_query');
PREPARE upstream_p_orphans AS SELECT count(*) AS orphans FROM ducklake.query(:'orphan_query');
EXECUTE upstream_p_orphans;

-- set_option and add_data_files bind the table that has the name at execution
CREATE TABLE upstream_prepared_fn_s (i integer) USING ducklake;
PREPARE upstream_p_set_option AS
SELECT count(*) AS set_calls
FROM ducklake.query($$SELECT * FROM ducklake_set_option('pgducklake', 'parquet_compression', 'zstd', schema => 'public', table_name => 'upstream_prepared_fn_s')$$);
PREPARE upstream_p_add_files AS SELECT count(*) AS added FROM ducklake.query(:'add_query');
DROP TABLE upstream_prepared_fn_s;
CREATE TABLE upstream_prepared_fn_s (i integer) USING ducklake;
EXECUTE upstream_p_set_option;
SELECT scope_entry FROM ducklake.options() WHERE option_name = 'parquet_compression' AND scope = 'TABLE';
EXECUTE upstream_p_add_files;
EXECUTE upstream_p_orphans;
SELECT i FROM upstream_prepared_fn ORDER BY i;

DEALLOCATE ALL;
DELETE FROM ducklake.ducklake_metadata m USING ducklake.ducklake_table t
WHERE m.scope = 'table' AND m.scope_id = t.table_id AND t.table_name = 'upstream_prepared_fn_s';
DROP TABLE upstream_prepared_fn_s;
DROP TABLE upstream_prepared_fn;
