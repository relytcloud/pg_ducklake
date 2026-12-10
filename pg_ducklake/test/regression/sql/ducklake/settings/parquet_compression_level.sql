-- Upstream: test/sql/settings/parquet_compression_level.test
-- set_option refuses compression levels that the Parquet writer refuses, and inserts with other codecs work.
-- Skip: CREATE TABLE ... WITH (parquet_compression_level) has no PostgreSQL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_pcl_t (i integer) USING ducklake;
CREATE TABLE upstream_pcl_g (i integer) USING ducklake;
-- the level is only used with zstd, so the default codec ignores it
CALL ducklake.set_option('parquet_compression_level', 3);
INSERT INTO upstream_pcl_t VALUES (1);
SELECT 'SELECT DISTINCT compression FROM parquet_metadata([' || string_agg('''' || r['data_file']::text || '''', ', ') || ']) ORDER BY ALL' AS q
FROM ducklake.list_files('upstream_pcl_t'::regclass) AS r \gset
SELECT * FROM ducklake.query(:'q');
CALL ducklake.set_option('parquet_compression', 'zstd');
CALL ducklake.set_option('parquet_compression_level', 23);
CALL ducklake.set_option('parquet_compression_level', -131073);
CALL ducklake.set_option('parquet_compression_level', -5);
INSERT INTO upstream_pcl_t VALUES (2);
SELECT 'SELECT DISTINCT compression FROM parquet_metadata([' || string_agg('''' || r['data_file']::text || '''', ', ') || ']) ORDER BY ALL' AS q
FROM ducklake.list_files('upstream_pcl_t'::regclass) AS r \gset
SELECT * FROM ducklake.query(:'q');
SELECT option_name, value FROM ducklake.options() WHERE option_name = 'parquet_compression_level';
-- a table that overrides the codec keeps working with the global level
CALL ducklake.set_option('parquet_compression', 'gzip', 'upstream_pcl_g'::regclass);
INSERT INTO upstream_pcl_g VALUES (3);
SELECT 'SELECT DISTINCT compression FROM parquet_metadata([' || string_agg('''' || r['data_file']::text || '''', ', ') || ']) ORDER BY ALL' AS q
FROM ducklake.list_files('upstream_pcl_g'::regclass) AS r \gset
SELECT * FROM ducklake.query(:'q');
SELECT sum(i) FROM (SELECT i FROM upstream_pcl_t UNION ALL SELECT i FROM upstream_pcl_g) AS u;
DROP TABLE upstream_pcl_t, upstream_pcl_g;
DELETE FROM ducklake.ducklake_metadata WHERE key IN ('parquet_compression', 'parquet_compression_level') AND scope IS NULL;
SELECT count(*) FROM ducklake.options() WHERE option_name IN ('parquet_compression', 'parquet_compression_level') AND scope = 'GLOBAL';
