-- Upstream: test/sql/general/explain_dml_operators.test
-- EXPLAIN names the DuckLake operators of INSERT, UPDATE and DELETE.
-- EXPLAIN CREATE TABLE AS is planned by PostgreSQL and STRUCT NOT NULL columns have no PostgreSQL spelling.
CALL ducklake.set_option('data_inlining_row_limit', 10);
CREATE TABLE upstream_explain_dml (i integer, s integer NOT NULL) USING ducklake;

CREATE FUNCTION upstream_explain_dml_matches(query text, pattern text) RETURNS boolean
LANGUAGE plpgsql AS $fn$
DECLARE
  line text;
  plan text := '';
BEGIN
  FOR line IN EXECUTE 'EXPLAIN ' || query LOOP
    plan := plan || ' ' || line;
  END LOOP;
  RETURN plan ~* pattern;
END
$fn$;

SELECT upstream_explain_dml_matches(
  'INSERT INTO upstream_explain_dml VALUES (1, 1)',
  'ducklake.insert.*table name: upstream_explain_dml.*ducklake.inline.data') AS insert_plan;
INSERT INTO upstream_explain_dml VALUES (1, 1);
SELECT upstream_explain_dml_matches(
  'UPDATE upstream_explain_dml SET i = 2',
  'ducklake.update.*table name: upstream_explain_dml') AS update_plan;
SELECT upstream_explain_dml_matches(
  'DELETE FROM upstream_explain_dml WHERE i = 1',
  'ducklake.delete.*table name: upstream_explain_dml') AS delete_plan;

-- EXPLAIN does not run the statements
SELECT * FROM upstream_explain_dml;

DROP FUNCTION upstream_explain_dml_matches(text, text);
DROP TABLE upstream_explain_dml;
CALL ducklake.set_option('data_inlining_row_limit', 0);
