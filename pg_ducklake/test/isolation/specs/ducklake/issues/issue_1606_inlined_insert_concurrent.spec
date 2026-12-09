# Upstream: test/sql/issues/issue_1606_inlined_insert_concurrent.test
# Two transactions insert into the same table; the second one finds the inlined table of the first.
setup { CREATE TABLE upstream_iso_1606_k (a integer) USING ducklake; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 0, 'upstream_iso_1606_k'::regclass); }
setup { ALTER TABLE upstream_iso_1606_k ADD COLUMN b integer; }
setup { CALL ducklake.set_option('data_inlining_row_limit', 10, 'upstream_iso_1606_k'::regclass); }

session s1
step s1_begin  { BEGIN; }
step s1_insert { INSERT INTO upstream_iso_1606_k VALUES (1, 2); }
step s1_commit { COMMIT; }

session s2
step s2_begin  { BEGIN; }
step s2_insert { INSERT INTO upstream_iso_1606_k VALUES (3, 4); }
step s2_commit { COMMIT; }

session checker
step check_rows { SELECT a, b FROM upstream_iso_1606_k ORDER BY a; }

teardown { DROP TABLE IF EXISTS upstream_iso_1606_k; }

permutation s1_begin s1_insert s2_begin s2_insert s1_commit s2_commit check_rows
