-- DuckLake tables are recognized after the extension is dropped and created again in one session.
CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE re_before (a int) USING ducklake;
SELECT count(*) FROM ducklake.ensure_inlined_data_table('re_before'::regclass);
COPY re_before FROM STDIN;
1
\.
INSERT INTO re_before VALUES (2);
CALL ducklake.set_partition('re_before'::regclass, 'a');
SELECT count(*) FROM re_before;

SET client_min_messages = warning;
DROP EXTENSION pg_ducklake CASCADE;
RESET client_min_messages;
CREATE EXTENSION pg_ducklake;

CALL ducklake.set_option('data_inlining_row_limit', 100);
CREATE TABLE re_after (a int) USING ducklake;
SELECT count(*) FROM ducklake.ensure_inlined_data_table('re_after'::regclass);
COPY re_after FROM STDIN;
1
\.
INSERT INTO re_after VALUES (2);
CALL ducklake.set_partition('re_after'::regclass, 'a');
SELECT count(*) FROM re_after;

-- INSERT privileges are still checked.
CREATE ROLE re_reader;
GRANT SELECT ON re_after TO re_reader;
SET ROLE re_reader;
INSERT INTO re_after VALUES (3);
RESET ROLE;
SELECT count(*) FROM re_after;

DROP TABLE re_after;
DROP ROLE re_reader;
