-- Upstream: test/sql/checkpoint/checkpoint_errors_as_json.test
-- A failed CHECKPOINT reports the error of its step as text, also under a global errors_as_json.
CALL ducklake.set_option('expire_older_than', '1 day');
-- An age before the year 1 makes the expiration step of the CHECKPOINT fail.
UPDATE ducklake.ducklake_metadata SET value = '3000 years' WHERE key = 'expire_older_than' AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT ducklake.raw_query($$ SET GLOBAL errors_as_json = true $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' LIKE '%"exception_message":"Failed to perform CHECKPOINT; in DuckLake:  The expire_older_than option ''3000 years'' reaches back before the year 1"%' AS json_error;
SELECT ducklake.raw_query($$ SET errors_as_json = false $$);
\set VERBOSITY sqlstate
SELECT ducklake.raw_query($$ CHECKPOINT pgducklake $$);
\set VERBOSITY default
SELECT :'LAST_ERROR_MESSAGE' ~ 'Invalid Input Error: Failed to perform CHECKPOINT; in DuckLake:  The expire_older_than option ''3000 years'' reaches back before the year 1[^{]*$' AS text_error;
SELECT ducklake.raw_query($$ SET GLOBAL errors_as_json = false $$);
DELETE FROM ducklake.ducklake_metadata WHERE key = 'expire_older_than' AND scope IS NULL;
CALL ducklake.recycle_ddb();
SELECT count(*) FROM ducklake.options() WHERE option_name = 'expire_older_than';
