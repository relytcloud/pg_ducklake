-- Upstream: test/sql/data_inlining/data_inlining_json_bytea.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_inline_json_bytea (id integer, j json, s text, b bytea) USING ducklake;
INSERT INTO upstream_inline_json_bytea VALUES
  (1, '{"k": "back\\slash \u00e9"}', 'it''s "quoted" {braces}', 'it''s'::bytea),
  (2, '{"a": 1}', 'plain', 'plain'::bytea),
  (3, NULL, NULL, NULL);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_inline_json_bytea'::regclass);
SELECT id, j, s, b FROM upstream_inline_json_bytea ORDER BY id;
DROP TABLE upstream_inline_json_bytea;
CALL ducklake.set_option('data_inlining_row_limit', 0);
