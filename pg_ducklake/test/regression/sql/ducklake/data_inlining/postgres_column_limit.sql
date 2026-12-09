-- Upstream: test/sql/data_inlining/postgres_column_limit.test
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE PROCEDURE upstream_col_limit_create(tbl text, ncols integer) LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE format('CREATE TABLE %I (%s) USING ducklake', tbl,
    (SELECT string_agg(format('c%s integer', i), ', ' ORDER BY i) FROM generate_series(0, ncols - 1) AS g(i)));
END $$;

-- 1597 columns and the three inlining columns fill the 1600 columns postgres allows
CALL upstream_col_limit_create('upstream_col_limit_fits', 1597);
INSERT INTO upstream_col_limit_fits (c0) VALUES (1);
SELECT (SELECT count(*) FROM upstream_col_limit_fits) AS row_count,
       (SELECT count(*) FROM ducklake.list_files('upstream_col_limit_fits'::regclass)) AS data_files;

-- one more column does not fit, so the rows go to a data file
CALL upstream_col_limit_create('upstream_col_limit_too_wide', 1598);
INSERT INTO upstream_col_limit_too_wide (c0) VALUES (1);
SELECT (SELECT count(*) FROM upstream_col_limit_too_wide) AS row_count,
       (SELECT count(*) FROM ducklake.list_files('upstream_col_limit_too_wide'::regclass)) AS data_files;

-- a column added past the limit keeps the rows inlined before
ALTER TABLE upstream_col_limit_fits ADD COLUMN extra integer;
INSERT INTO upstream_col_limit_fits (extra) SELECT 2;
SELECT count(*), sum(c0), sum(extra),
       (SELECT count(*) FROM ducklake.list_files('upstream_col_limit_fits'::regclass)) AS data_files
FROM upstream_col_limit_fits;
SELECT count(*) AS flushed_tables FROM ducklake.flush_inlined_data('upstream_col_limit_fits'::regclass);
SELECT count(*), sum(c0), sum(extra),
       (SELECT count(*) FROM ducklake.list_files('upstream_col_limit_fits'::regclass)) AS data_files
FROM upstream_col_limit_fits;

-- rows inlined in this transaction cannot follow the table past the limit
CALL upstream_col_limit_create('upstream_col_limit_local', 1597);
BEGIN;
INSERT INTO upstream_col_limit_local (c0) VALUES (1);
ALTER TABLE upstream_col_limit_local ADD COLUMN extra integer;
ROLLBACK;
SELECT count(*) AS row_count FROM upstream_col_limit_local;
SELECT count(*) AS column_count FROM pg_attribute
WHERE attrelid = 'upstream_col_limit_local'::regclass AND attnum > 0 AND NOT attisdropped;

DROP TABLE upstream_col_limit_fits, upstream_col_limit_too_wide, upstream_col_limit_local;
DROP PROCEDURE upstream_col_limit_create(text, integer);
CALL ducklake.set_option('data_inlining_row_limit', 0);
