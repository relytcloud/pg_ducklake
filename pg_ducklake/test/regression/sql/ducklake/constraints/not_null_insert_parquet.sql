-- Upstream: test/sql/constraints/not_null_insert_parquet.test
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_nn_parquet (i integer NOT NULL, j integer) USING ducklake;
INSERT INTO upstream_nn_parquet VALUES (1, 2), (NULL, 3);
INSERT INTO upstream_nn_parquet VALUES (1, NULL);
SELECT i, j FROM upstream_nn_parquet ORDER BY i;
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_nn_parquet'::regclass);
DROP TABLE upstream_nn_parquet;
