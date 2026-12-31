# What a backend cached about DuckLake tables and the extension's catalog objects is forgotten when
# another backend changes them.
setup { CALL ducklake.set_option('data_inlining_row_limit', 100); }
setup { CREATE TABLE ci_variant (v ducklake.variant) USING ducklake; }
setup { INSERT INTO ci_variant VALUES ('["before"]'); }
setup { CREATE TABLE ci_shape (a int, b text) USING ducklake; }
setup { INSERT INTO ci_shape VALUES (1, 'before'); }
setup { CREATE TABLE ci_inlined (id int, val text) USING ducklake; }
setup { SELECT count(*) FROM ducklake.ensure_inlined_data_table('ci_inlined'::regclass); }
setup { CREATE SERVER ci_server FOREIGN DATA WRAPPER ducklake_fdw OPTIONS (dbname 'isolation_regression', metadata_schema 'ducklake'); }
setup { CREATE FOREIGN TABLE ci_foreign () SERVER ci_server OPTIONS (table_name 'ci_shape'); }

teardown
{
	DROP FOREIGN TABLE ci_foreign;
	DROP SERVER ci_server;
	DROP TABLE IF EXISTS ci_variant, ci_shape, ci_inlined;
}

session s1
step s1_variant { SELECT v ->> 0 AS v0 FROM ci_variant; }
step s1_shape { SELECT * FROM ci_shape; }
step s1_foreign { SELECT count(*) FROM ci_foreign; }
step s1_plan_insert { EXPLAIN (COSTS OFF) INSERT INTO ci_inlined VALUES (1, 'one'); }
step s1_insert { INSERT INTO ci_inlined VALUES (2, 'two', 3); }
step s1_inlined { SELECT * FROM ci_inlined; }

session s2
setup { SET client_min_messages = warning; }
step s2_alter { ALTER TABLE ci_inlined ADD COLUMN extra int; }
step s2_ensure { SELECT count(*) FROM ducklake.ensure_inlined_data_table('ci_inlined'::regclass); }
step s2_drop { DROP EXTENSION pg_ducklake CASCADE; }
step s2_create { CREATE EXTENSION pg_ducklake; }
step s2_option { CALL ducklake.set_option('data_inlining_row_limit', 100); }
step s2_variant { CREATE TABLE ci_variant (v ducklake.variant) USING ducklake; }
step s2_variant_row { INSERT INTO ci_variant VALUES ('["after"]'); }
step s2_shape { CREATE TABLE ci_shape (a text, b int) USING ducklake; }
step s2_shape_row { INSERT INTO ci_shape VALUES ('after', 2); }
step s2_inlined { CREATE TABLE ci_inlined (id int, val text) USING ducklake; }
step s2_server { CREATE SERVER ci_server FOREIGN DATA WRAPPER ducklake_fdw OPTIONS (dbname 'isolation_regression', metadata_schema 'ducklake'); }
step s2_foreign { CREATE FOREIGN TABLE ci_foreign () SERVER ci_server OPTIONS (table_name 'ci_shape'); }

# The inlined data table that s1 planned an INSERT for is replaced by s2's ALTER TABLE.
permutation s1_plan_insert s2_alter s2_ensure s1_insert s1_inlined
# s2 drops the extension and creates it again: function and foreign data wrapper OIDs change, and the new
# DuckLake catalog reaches the snapshot that s1 has seen with tables of another shape.
permutation s1_variant s1_shape s1_foreign s2_drop s2_create s2_option s2_variant s2_variant_row s2_shape s2_shape_row s2_inlined s2_ensure s2_server s2_foreign s1_variant s1_shape s1_foreign
