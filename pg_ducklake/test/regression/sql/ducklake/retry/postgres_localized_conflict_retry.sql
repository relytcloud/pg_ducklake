-- Upstream: test/sql/retry/postgres_localized_conflict_retry.test
CREATE TABLE upstream_localized_retry (i integer) USING ducklake;
-- the next snapshot insert fails once with a non-English duplicate key message, whose detail has a quote and a colon
CREATE SEQUENCE upstream_localized_retry_attempts;
CREATE FUNCTION upstream_localized_retry_fail() RETURNS trigger AS $$
BEGIN
  IF nextval('public.upstream_localized_retry_attempts') = 1 THEN
    RAISE unique_violation USING MESSAGE =
      'podwojna wartosc klucza narusza ograniczenie unikalnosci "ducklake_snapshot_pkey"',
      DETAIL = 'Klucz "snapshot_id": zajety';
  END IF;
  RETURN NEW;
END $$ LANGUAGE plpgsql;
CREATE TRIGGER upstream_localized_retry_fail BEFORE INSERT ON ducklake.ducklake_snapshot
FOR EACH ROW EXECUTE FUNCTION upstream_localized_retry_fail();
INSERT INTO upstream_localized_retry SELECT 1;
SELECT * FROM upstream_localized_retry;
SELECT last_value FROM upstream_localized_retry_attempts;

-- an error that names no DuckLake primary key is still not retried
CREATE OR REPLACE FUNCTION upstream_localized_retry_fail() RETURNS trigger AS $$
BEGIN
  PERFORM nextval('public.upstream_localized_retry_attempts');
  RAISE unique_violation USING MESSAGE =
    'podwojna wartosc klucza narusza ograniczenie unikalnosci "inny_klucz"';
END $$ LANGUAGE plpgsql;
INSERT INTO upstream_localized_retry SELECT 2;
-- nor when the failed query mentions one
BEGIN;
CALL ducklake.set_commit_message('author', 'ducklake_snapshot_pkey');
INSERT INTO upstream_localized_retry SELECT 2;
COMMIT;
\c -
-- one attempt for each of these inserts after two for the first one
SELECT last_value FROM upstream_localized_retry_attempts;
DROP TRIGGER upstream_localized_retry_fail ON ducklake.ducklake_snapshot;
INSERT INTO upstream_localized_retry SELECT 3;
SELECT * FROM upstream_localized_retry ORDER BY i;
DROP TABLE upstream_localized_retry;
DROP FUNCTION upstream_localized_retry_fail();
DROP SEQUENCE upstream_localized_retry_attempts;
