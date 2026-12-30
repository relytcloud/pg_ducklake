-- Upstream: test/sql/default/variant_and_expression_defaults.test
CREATE TABLE upstream_variant_expr_default (i integer, v ducklake.variant DEFAULT '42'::ducklake.variant,
    c integer DEFAULT (CASE WHEN random() < 2 THEN 7 END), s text DEFAULT current_schema) USING ducklake;
INSERT INTO upstream_variant_expr_default (i) VALUES (1);
CALL ducklake.recycle_ddb();
INSERT INTO upstream_variant_expr_default (i) VALUES (2);
SELECT i, v, c FROM upstream_variant_expr_default ORDER BY i;
SELECT count(DISTINCT s) AS distinct_schema_defaults, count(s) AS non_null FROM upstream_variant_expr_default;
DROP TABLE upstream_variant_expr_default;
