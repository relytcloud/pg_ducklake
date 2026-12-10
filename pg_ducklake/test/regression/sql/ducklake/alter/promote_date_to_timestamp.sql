-- Upstream: test/sql/alter/promote_date_to_timestamp.test
-- A DATE past the end of the TIMESTAMP range stays readable.
-- Upstream skips the promotion itself (mode skip, FIXME); only the active part is ported.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_pdtt_far (d date) USING ducklake;
INSERT INTO upstream_pdtt_far VALUES (DATE '2000-01-01'), (DATE '5000000-01-01');
SELECT d FROM upstream_pdtt_far ORDER BY d;
DROP TABLE upstream_pdtt_far;
CALL ducklake.set_option('data_inlining_row_limit', 0);
