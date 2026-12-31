-- Upstream: test/sql/issues/issue_1604_float_constant_pruning.test
-- File pruning compares a FLOAT constant as FLOAT, like the bounds of the file.
CALL ducklake.set_option('data_inlining_row_limit', 0);
CREATE TABLE upstream_issue_1604 (c real) USING ducklake;
-- One value per file, so every value is the min and max of its file.
INSERT INTO upstream_issue_1604 VALUES (1);
INSERT INTO upstream_issue_1604 VALUES (1e20);
INSERT INTO upstream_issue_1604 VALUES (1e-7);
INSERT INTO upstream_issue_1604 VALUES (3.4028235e38);
INSERT INTO upstream_issue_1604 VALUES (0.1);
INSERT INTO upstream_issue_1604 VALUES (3.3);
SELECT count(*) AS data_files FROM ducklake.list_files('upstream_issue_1604'::regclass);
SELECT count(*) FROM upstream_issue_1604 WHERE c = 1e20::real;
SELECT count(*) FROM upstream_issue_1604 WHERE c = 1e-7::real;
SELECT count(*) FROM upstream_issue_1604 WHERE c <= 1e-7::real;
SELECT count(*) FROM upstream_issue_1604 WHERE c = CAST('3.4028235e38' AS real);
SELECT count(*) FROM upstream_issue_1604 WHERE c >= CAST('3.4028235e38' AS real);
SELECT count(*) FROM upstream_issue_1604 WHERE c IN (1e20::real, 5::real);
SELECT count(*) FROM upstream_issue_1604 WHERE c = 0.1::real;
SELECT count(*) FROM upstream_issue_1604 WHERE c = 3.3::real;
SELECT count(*) FROM upstream_issue_1604 WHERE c <= 0.1::real;
SELECT count(*) FROM upstream_issue_1604 WHERE c >= 3.3::real;
DROP TABLE upstream_issue_1604;
