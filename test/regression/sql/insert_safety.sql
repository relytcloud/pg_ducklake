-- INSERT into a DuckLake table must not bypass PostgreSQL semantics DuckDB
-- does not implement: triggers, rules, RLS and permissions.

CALL ducklake.set_option('data_inlining_row_limit', 100);

CREATE TABLE nps_plain (id int, v text DEFAULT 'default') USING ducklake;
INSERT INTO nps_plain (id) VALUES (1);
SELECT * FROM nps_plain;

-- A plan cached in autocommit is reusable in an explicit transaction.
PREPARE nps_cached AS INSERT INTO nps_plain VALUES (2, 'cached');
EXECUTE nps_cached;
BEGIN;
EXECUTE nps_cached;
COMMIT;
SELECT count(*) AS cached_rows FROM nps_plain WHERE id = 2;
DEALLOCATE nps_cached;

-- NOT NULL is enforced.
CREATE TABLE nps_constrained (id int NOT NULL) USING ducklake;
INSERT INTO nps_constrained VALUES (1);
INSERT INTO nps_constrained VALUES (NULL);
SELECT * FROM nps_constrained;

-- A volatile default is accepted.
CREATE TABLE nps_volatile_default (id int DEFAULT ((random() * 1000)::int)) USING ducklake;
INSERT INTO nps_volatile_default DEFAULT VALUES;

-- Conflict clauses and UNNEST target lists with a constant.
INSERT INTO nps_plain VALUES (2, 'conflict') ON CONFLICT DO NOTHING;
PREPARE nps_partial (int[]) AS
  INSERT INTO nps_plain (id, v) SELECT UNNEST($1), 'constant'::text;
EXECUTE nps_partial(ARRAY[2, 3]);
DEALLOCATE nps_partial;

-- PostgreSQL-only triggers, rules and RLS cannot be preserved by DuckDB, so
-- INSERTs fail closed instead of silently bypassing them.
CREATE FUNCTION nps_trigger_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.v := 'triggered';
  RETURN NEW;
END
$$;
CREATE TRIGGER nps_trigger BEFORE INSERT ON nps_plain
FOR EACH ROW EXECUTE FUNCTION nps_trigger_fn();
INSERT INTO nps_plain VALUES (4, 'original');
DROP TRIGGER nps_trigger ON nps_plain;
DROP FUNCTION nps_trigger_fn();

CREATE TABLE nps_rule_log (id int);
CREATE RULE nps_rule AS ON INSERT TO nps_plain
DO ALSO INSERT INTO nps_rule_log VALUES (NEW.id);
BEGIN;
INSERT INTO nps_plain VALUES (5, 'rule');
ROLLBACK;
DROP RULE nps_rule ON nps_plain;
DROP TABLE nps_rule_log;

-- ALTER TABLE's DuckLake path currently rejects RLS DDL, so construct the
-- catalog state directly to cover existing/upgraded relations.
UPDATE pg_class SET relrowsecurity = true WHERE oid = 'nps_plain'::regclass;
INSERT INTO nps_plain VALUES (6, 'rls');
UPDATE pg_class SET relrowsecurity = false WHERE oid = 'nps_plain'::regclass;

-- Permissions are checked at planning and again when a cached plan is
-- executed under another role.
CREATE ROLE nps_no_insert;
GRANT USAGE ON SCHEMA public TO nps_no_insert;
GRANT SELECT ON nps_plain TO nps_no_insert;
PREPARE nps_acl_cached AS INSERT INTO nps_plain VALUES (7, 'cached denied');
EXECUTE nps_acl_cached;
SET ROLE nps_no_insert;
EXECUTE nps_acl_cached;
RESET ROLE;
DEALLOCATE nps_acl_cached;

SET ROLE nps_no_insert;
INSERT INTO nps_plain VALUES (8, 'fallback denied');
BEGIN;
INSERT INTO nps_plain VALUES (9, 'transaction denied');
ROLLBACK;
RESET ROLE;

-- Source SELECT permissions are enforced recursively for nested subqueries,
-- CTEs, explicit transactions, and cached plans.
CREATE TABLE nps_source (id int, v text);
INSERT INTO nps_source VALUES (10, 'visible'), (11, 'secret');
GRANT INSERT ON nps_plain TO nps_no_insert;
SET ROLE nps_no_insert;
INSERT INTO nps_plain
SELECT * FROM (SELECT * FROM (SELECT id, v FROM nps_source) nested_1) nested_2;
RESET ROLE;
SET ROLE nps_no_insert;
WITH source_cte AS (SELECT id, v FROM nps_source)
INSERT INTO nps_plain SELECT * FROM source_cte;
RESET ROLE;
SET ROLE nps_no_insert;
BEGIN;
INSERT INTO nps_plain
SELECT (SELECT id FROM nps_source LIMIT 1), 'explicit source';
ROLLBACK;
RESET ROLE;

SET plan_cache_mode = force_generic_plan;
PREPARE nps_source_cached AS
INSERT INTO nps_plain SELECT id, v FROM nps_source;
EXECUTE nps_source_cached;
SET ROLE nps_no_insert;
EXECUTE nps_source_cached;
RESET ROLE;
DEALLOCATE nps_source_cached;
RESET plan_cache_mode;

-- DuckDB cannot preserve source RLS quals. Reject instead of exposing rows a
-- PostgreSQL scan would hide, including through CTEs and a plan cached before
-- RLS was enabled.
PREPARE nps_rls_cached AS
INSERT INTO nps_plain
SELECT * FROM (SELECT * FROM (SELECT id, v FROM nps_source) nested_1) nested_2;
EXECUTE nps_rls_cached;
GRANT SELECT ON nps_source TO nps_no_insert;
ALTER TABLE nps_source ENABLE ROW LEVEL SECURITY;
CREATE POLICY nps_source_policy ON nps_source USING (id = 10);
SET ROLE nps_no_insert;
SELECT * FROM nps_source ORDER BY id;
WITH source_cte AS (SELECT * FROM nps_source)
INSERT INTO nps_plain SELECT * FROM source_cte;
RESET ROLE;
SET ROLE nps_no_insert;
EXECUTE nps_rls_cached;
RESET ROLE;
DEALLOCATE nps_rls_cached;

REVOKE ALL ON nps_source FROM nps_no_insert;
REVOKE ALL ON nps_plain FROM nps_no_insert;
REVOKE ALL ON SCHEMA public FROM nps_no_insert;
DROP POLICY nps_source_policy ON nps_source;
DROP TABLE nps_source;
DROP ROLE nps_no_insert;

DROP TABLE nps_volatile_default;
DROP TABLE nps_constrained;
DROP TABLE nps_plain;
CALL ducklake.set_option('data_inlining_row_limit', 0);
