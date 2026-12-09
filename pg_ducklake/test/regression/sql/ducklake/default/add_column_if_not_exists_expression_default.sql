-- Upstream: test/sql/default/add_column_if_not_exists_expression_default.test
CREATE TABLE upstream_addcol_ine (i integer) USING ducklake;
INSERT INTO upstream_addcol_ine VALUES (1);
ALTER TABLE upstream_addcol_ine ADD COLUMN IF NOT EXISTS j integer DEFAULT random();
-- the column exists, so its default is not looked at
ALTER TABLE upstream_addcol_ine ADD COLUMN IF NOT EXISTS i integer DEFAULT random();
ALTER TABLE upstream_addcol_ine ADD COLUMN IF NOT EXISTS j integer DEFAULT 42;
SELECT i, j FROM upstream_addcol_ine;
DROP TABLE upstream_addcol_ine;
