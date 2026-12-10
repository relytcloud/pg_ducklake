-- Upstream: test/sql/stats/or_filter_volatile_branch.test
-- A disjunction with a volatile, argument-less function branch returns the right rows.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_or_volatile (i integer) USING ducklake;
INSERT INTO upstream_or_volatile VALUES (1);
INSERT INTO upstream_or_volatile VALUES (2);
INSERT INTO upstream_or_volatile VALUES (3);
SELECT i FROM upstream_or_volatile WHERE random() < 2 OR i = 2 ORDER BY i;
SELECT i FROM upstream_or_volatile WHERE random() < 0 OR i = 2 ORDER BY i;
DROP TABLE upstream_or_volatile;
