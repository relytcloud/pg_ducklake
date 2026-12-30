-- Upstream: test/sql/delete/delete_correlated_virtual_columns.test
-- Virtual columns referenced from a correlated subquery must not reach column statistics.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_delete_virtual_stats (a integer, b text) USING ducklake;
INSERT INTO upstream_delete_virtual_stats VALUES (1, 'x'), (2, 'y'), (3, 'z');
\set QUIET off
DELETE FROM upstream_delete_virtual_stats t WHERE EXISTS (
    SELECT 1 FROM (
        SELECT ducklake.rowid() AS r, ducklake.filename() AS f, ducklake.file_row_number() AS n
        FROM upstream_delete_virtual_stats WHERE a > 1
    ) u
    WHERE ducklake.rowid() = u.r AND ducklake.filename() = u.f AND ducklake.file_row_number() = u.n);
SELECT a, b FROM upstream_delete_virtual_stats ORDER BY a;
INSERT INTO upstream_delete_virtual_stats VALUES (4, 'w');
UPDATE upstream_delete_virtual_stats t SET b = 'u' WHERE EXISTS (
    SELECT 1 FROM (
        SELECT ducklake.rowid() AS r, ducklake.filename() AS f
        FROM upstream_delete_virtual_stats WHERE a > 3
    ) u
    WHERE ducklake.rowid() = u.r AND ducklake.filename() = u.f);
SELECT a, b FROM upstream_delete_virtual_stats ORDER BY a;
\set QUIET on
DROP TABLE upstream_delete_virtual_stats;
