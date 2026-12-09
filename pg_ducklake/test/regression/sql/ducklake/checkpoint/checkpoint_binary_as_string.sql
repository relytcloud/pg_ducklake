-- Upstream: test/sql/checkpoint/checkpoint_binary_as_string.test
-- CHECKPOINT reads BLOB columns as BLOB when binary_as_string is set.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_checkpoint_binary (b bytea) USING ducklake;
INSERT INTO upstream_checkpoint_binary VALUES ('\x5c783431'::bytea);
INSERT INTO upstream_checkpoint_binary VALUES ('\xfffe'::bytea);
SELECT ducklake.raw_query($$ SET binary_as_string = true $$);
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
SELECT * FROM ducklake.query($$ SELECT current_setting('binary_as_string') AS binary_as_string $$);
SELECT ducklake.raw_query($$ RESET SESSION binary_as_string $$);
SELECT * FROM ducklake.query($$ SELECT current_setting('binary_as_string') AS binary_as_string $$);
SELECT count(*) FROM ducklake.list_files('upstream_checkpoint_binary'::regclass);
SELECT b, octet_length(b) FROM upstream_checkpoint_binary ORDER BY b;
INSERT INTO upstream_checkpoint_binary VALUES ('\x5c783432'::bytea);
SELECT ducklake.raw_query($$ SET GLOBAL binary_as_string = true $$);
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
SELECT * FROM ducklake.query($$ SELECT current_setting('binary_as_string') AS binary_as_string $$);
SELECT ducklake.raw_query($$ SET GLOBAL binary_as_string = false $$);
SELECT count(*) FROM ducklake.list_files('upstream_checkpoint_binary'::regclass);
SELECT b, octet_length(b) FROM upstream_checkpoint_binary ORDER BY b;
DROP TABLE upstream_checkpoint_binary;
