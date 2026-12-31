-- The "ducklake" prefix is reserved with MarkGUCPrefixReserved(), so settings
-- with that prefix that pg_ducklake does not define are rejected. That function
-- was added in PG15, on PG14 such settings are still accepted as placeholders,
-- so this whole test only applies to newer versions.
SELECT current_setting('server_version_num')::int < 150000 AS pg14 \gset
\if :pg14
\q
\endif
SET ducklake.totally_bogus_setting = 'oops';
SELECT set_config('ducklake.totally_bogus_setting', 'oops', false);
ALTER DATABASE regression SET ducklake.totally_bogus_setting = 'oops';
ALTER ROLE CURRENT_USER SET ducklake.totally_bogus_setting = 'oops';
SHOW ducklake.totally_bogus_setting;

-- A misspelled name of an existing setting is rejected too
SET ducklake.enable_direct_insrt = on;

-- Existing settings still work
SET ducklake.enable_direct_insert = off;
SHOW ducklake.enable_direct_insert;
RESET ducklake.enable_direct_insert;
SHOW ducklake.enable_direct_insert;

-- Other prefixes are not affected
SET ducklake_other.setting = 'ok';
SHOW ducklake_other.setting;
