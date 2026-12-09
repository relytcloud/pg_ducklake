-- Upstream: test/sql/types/blob_binary_as_string.test
-- BLOB columns read and compact unchanged with binary_as_string set.
-- Skip: STRUCT columns have no PostgreSQL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_bbas_t (id integer, b bytea, l bytea[]) USING ducklake;
-- an escape sequence written as bytes, plain text, and bytes that are not valid UTF-8
INSERT INTO upstream_bbas_t VALUES (1, '\x5c783431'::bytea, ARRAY['\x5c783431'::bytea]);
INSERT INTO upstream_bbas_t VALUES (2, '\x616263'::bytea, ARRAY['\x616263'::bytea]);
INSERT INTO upstream_bbas_t VALUES (3, '\xfffe'::bytea, ARRAY['\xfffe'::bytea]);
SELECT max(snapshot_id) AS last_snapshot FROM ducklake.ducklake_snapshot \gset
SELECT ducklake.raw_query('SET binary_as_string = true');
SELECT id, b, l, octet_length(b) FROM upstream_bbas_t ORDER BY id;
SELECT * FROM ducklake.query($$ SELECT DISTINCT typeof(b) AS b_type, typeof(l) AS l_type FROM pgducklake.public.upstream_bbas_t $$);
SELECT r['change_type'] AS change_type, r['id'] AS id, r['b'] AS b
FROM ducklake.table_changes('upstream_bbas_t'::regclass, :last_snapshot::bigint - 2, :last_snapshot::bigint) AS r ORDER BY 2;
-- compaction writes what it reads
SELECT * FROM ducklake.merge_adjacent_files('upstream_bbas_t'::regclass);
DELETE FROM upstream_bbas_t WHERE id = 2;
SELECT * FROM ducklake.query($$
    SELECT files_processed, files_created
    FROM ducklake_rewrite_data_files('pgducklake', 'upstream_bbas_t', schema => 'public', delete_threshold => 0.0)
$$);
SELECT ducklake.raw_query('CHECKPOINT pgducklake');
SELECT ducklake.raw_query('SET binary_as_string = false');
SELECT count(*) FROM ducklake.list_files('upstream_bbas_t'::regclass);
SELECT id, b, l, octet_length(b) FROM upstream_bbas_t ORDER BY id;
SELECT ducklake.raw_query('RESET binary_as_string');
DROP TABLE upstream_bbas_t;
