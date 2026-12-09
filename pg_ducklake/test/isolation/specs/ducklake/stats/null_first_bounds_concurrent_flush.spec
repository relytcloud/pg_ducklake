# Upstream: test/sql/stats/null_first_bounds_concurrent_flush.test
# A flush does not set table bounds from its files when rows were inlined after its snapshot.
setup {
  DROP TABLE IF EXISTS upstream_iso_nfb_t, upstream_iso_nfb_d, upstream_iso_nfb_g, upstream_iso_nfb_h;
  CREATE TABLE upstream_iso_nfb_t (c real) USING ducklake;
  CREATE TABLE upstream_iso_nfb_d (i integer) USING ducklake;
  CREATE TABLE upstream_iso_nfb_g (a real DEFAULT 0.2) USING ducklake;
  CREATE TABLE upstream_iso_nfb_h (i integer) USING ducklake;
}
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_nfb_t'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_nfb_d'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_nfb_g'::regclass); }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_nfb_h'::regclass); }
setup { INSERT INTO upstream_iso_nfb_t VALUES (NULL); }
setup { INSERT INTO upstream_iso_nfb_t VALUES (0.2); }
# The inlined rows hold a value while the bounds are unknown.
setup {
  UPDATE ducklake.ducklake_table_column_stats SET min_value = NULL, max_value = NULL
  WHERE table_id = (SELECT table_id FROM ducklake.ducklake_table
                    WHERE table_name = 'upstream_iso_nfb_t' AND end_snapshot IS NULL);
}
# Flushed rows without statistics of the column hold its default.
setup { INSERT INTO upstream_iso_nfb_d VALUES (1); }
setup { ALTER TABLE upstream_iso_nfb_d ADD COLUMN a integer DEFAULT 100; }
setup { CALL ducklake.set_option('skip_stats_columns', 'a', 'upstream_iso_nfb_d'::regclass); }
setup { INSERT INTO upstream_iso_nfb_d VALUES (2, 5); }
setup { CALL ducklake.set_option('skip_stats_columns', NULL, 'upstream_iso_nfb_d'::regclass); }
# Flushed rows written before a column was widened hold values of the older type.
setup { INSERT INTO upstream_iso_nfb_g VALUES (100.2); }
setup { ALTER TABLE upstream_iso_nfb_g ALTER a TYPE double precision; }
setup { INSERT INTO upstream_iso_nfb_h VALUES (1); }
setup { ALTER TABLE upstream_iso_nfb_h ADD COLUMN a real DEFAULT 100.2; }
setup { ALTER TABLE upstream_iso_nfb_h ALTER a TYPE double precision; }
setup { INSERT INTO upstream_iso_nfb_h VALUES (2, 5); }

session flusher
step f_begin { BEGIN; }
step f_flush_t { SELECT * FROM ducklake.flush_inlined_data('upstream_iso_nfb_t'::regclass); }
step f_flush_rest {
  SELECT count(*) AS flushed_tables FROM (
    SELECT * FROM ducklake.flush_inlined_data('upstream_iso_nfb_d'::regclass)
    UNION ALL SELECT * FROM ducklake.flush_inlined_data('upstream_iso_nfb_g'::regclass)
    UNION ALL SELECT * FROM ducklake.flush_inlined_data('upstream_iso_nfb_h'::regclass)) f;
}
step f_commit { COMMIT; }

session writer
step w_insert_t { INSERT INTO upstream_iso_nfb_t VALUES (100); }
step w_insert_d { INSERT INTO upstream_iso_nfb_d VALUES (3, NULL); }
step w_insert_g { INSERT INTO upstream_iso_nfb_g VALUES (NULL); }
step w_insert_h { INSERT INTO upstream_iso_nfb_h VALUES (3, NULL); }
step w_check_t {
  SELECT s.min_value IS NULL OR s.max_value::float8 >= 100 AS bounds_cover_100,
         (SELECT count(*) FROM upstream_iso_nfb_t WHERE c > 10) AS above_10,
         (SELECT count(*) FROM upstream_iso_nfb_t) AS total
    FROM ducklake.ducklake_table_column_stats s
    JOIN ducklake.ducklake_table t USING (table_id)
   WHERE t.table_name = 'upstream_iso_nfb_t' AND t.end_snapshot IS NULL;
}
step w_check_d { SELECT i, a FROM upstream_iso_nfb_d ORDER BY i; }
step w_check_counts {
  SELECT (SELECT count(*) FROM upstream_iso_nfb_d WHERE a > 10) AS d_above_10,
         (SELECT count(*) FROM upstream_iso_nfb_h WHERE a > 10) AS h_above_10;
}
step w_check_bounds {
  SELECT t.table_name,
         s.min_value IS NULL
           OR (s.min_value::float8 <= 100.19999694824219 AND s.max_value::float8 >= 100.19999694824219)
           AS bounds_cover_default
    FROM ducklake.ducklake_table_column_stats s
    JOIN ducklake.ducklake_table t USING (table_id)
    JOIN ducklake.ducklake_column c USING (table_id, column_id)
   WHERE t.table_name IN ('upstream_iso_nfb_g', 'upstream_iso_nfb_h') AND t.end_snapshot IS NULL
     AND c.column_name = 'a' AND c.end_snapshot IS NULL
   ORDER BY t.table_name;
}

teardown {
  DROP TABLE IF EXISTS upstream_iso_nfb_t, upstream_iso_nfb_d, upstream_iso_nfb_g, upstream_iso_nfb_h;
}

permutation f_begin f_flush_t w_insert_t f_commit w_check_t
permutation f_begin f_flush_rest w_insert_d w_insert_g w_insert_h f_commit w_check_d w_check_counts w_check_bounds
