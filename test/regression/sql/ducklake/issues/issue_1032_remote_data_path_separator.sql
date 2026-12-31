-- Upstream: test/sql/issues/issue_1032_remote_data_path_separator.test
-- A remote data path keeps its '/' separators when the catalog is attached before its file system is loaded.
SELECT value AS saved_data_path FROM ducklake.ducklake_metadata WHERE key = 'data_path' AND scope IS NULL \gset
UPDATE ducklake.ducklake_metadata SET value = 'gs://my-bucket/my-data/' WHERE key = 'data_path' AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT * FROM ducklake.query($$ SELECT data_path FROM ducklake_settings('pgducklake') $$);
SELECT value FROM ducklake.options() WHERE option_name = 'data_path';
UPDATE ducklake.ducklake_metadata SET value = :'saved_data_path' WHERE key = 'data_path' AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT value = :'saved_data_path' AS restored FROM ducklake.options() WHERE option_name = 'data_path';
