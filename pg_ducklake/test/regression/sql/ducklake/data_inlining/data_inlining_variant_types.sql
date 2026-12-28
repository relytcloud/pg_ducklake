-- Upstream: test/sql/data_inlining/data_inlining_variant_types.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_variant_types (id integer, v ducklake.variant, b bytea, s text) USING ducklake;
SELECT ducklake.raw_query($$
  INSERT INTO pgducklake.public.upstream_variant_types VALUES
    (1, 127::TINYINT, '\x00\xff', 'a' || chr(0) || 'b'),
    (2, -32767::SMALLINT, NULL, NULL),
    (3, 1.5::FLOAT, '', ''),
    (4, 'it''s ' || chr(0) || 'duck', NULL, NULL),
    (5, '\x00\x01\xff'::BLOB, NULL, NULL),
    (6, NULL, NULL, NULL)
$$);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_variant_types'::regclass);
SELECT * FROM ducklake.query($$
  SELECT id, replace(v::VARCHAR, chr(0), '<NUL>') AS v, variant_typeof(v) AS variant_type, hex(b) AS b, hex(s) AS s
  FROM pgducklake.public.upstream_variant_types ORDER BY id
$$);
UPDATE upstream_variant_types SET v = 'updated' WHERE id = 1;
SELECT max(snapshot_id) AS vup FROM ducklake.ducklake_snapshot \gset
SELECT format($$
  SELECT change_type, id, v::VARCHAR AS v, variant_typeof(v) AS variant_type
  FROM ducklake_table_changes('pgducklake', 'public', 'upstream_variant_types', %s, %s) ORDER BY ALL
$$, :vup, :vup) AS changes_query \gset
SELECT * FROM ducklake.query(:'changes_query');
SELECT * FROM ducklake.query($$
  SELECT id, replace(v::VARCHAR, chr(0), '<NUL>') AS v, variant_typeof(v) AS variant_type, hex(b) AS b, hex(s) AS s
  FROM pgducklake.public.upstream_variant_types ORDER BY id
$$);
SELECT * FROM ducklake.flush_inlined_data('upstream_variant_types'::regclass);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_variant_types'::regclass);
SELECT * FROM ducklake.query($$
  SELECT id, replace(v::VARCHAR, chr(0), '<NUL>') AS v, variant_typeof(v) AS variant_type, hex(b) AS b, hex(s) AS s
  FROM pgducklake.public.upstream_variant_types ORDER BY id
$$);
DROP TABLE upstream_variant_types;
CALL ducklake.set_option('data_inlining_row_limit', 0);
