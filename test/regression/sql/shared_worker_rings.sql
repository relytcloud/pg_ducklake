-- The rings of a dispatch carry control frames only and hold 16kB each; a
-- larger frame is streamed through its ring, in either direction.
CREATE TABLE swr_lake (id int, v text) USING ducklake;
INSERT INTO swr_lake VALUES (1, 'one'), (2, 'two'), (3, 'three');
CREATE TABLE swr_heap (id int, t text);
INSERT INTO swr_heap SELECT g, 'row ' || g FROM generate_series(1, 1000) g;

-- A query text of several megabytes, a parameter of that size, and a scan
-- whose SQL the worker sends back with that literal in its filter.
DO $$
DECLARE
    big text := repeat('0123456789abcdef', 200000);
    n bigint;
BEGIN
    EXECUTE format('SELECT count(*) FROM swr_lake WHERE v <> %L', big) INTO n;
    RAISE NOTICE 'literal in the query: % rows', n;
    EXECUTE 'SELECT count(*) FROM swr_lake WHERE v <> $1' INTO n USING big;
    RAISE NOTICE 'parameter: % rows', n;
    EXECUTE 'SELECT length(v || $1) FROM swr_lake WHERE id = 1' INTO n USING big;
    RAISE NOTICE 'parameter in the result: % bytes', n;
    EXECUTE format('SELECT count(*) FROM swr_heap h, swr_lake l WHERE l.id = 1 AND h.t <> %L', big) INTO n;
    RAISE NOTICE 'literal in the scan the backend runs: % rows', n;
END $$;

-- A commit whose metadata SQL carries megabytes of inlined rows.
SET ducklake.enable_direct_insert = off;
INSERT INTO swr_lake VALUES (4, repeat('four', 500000)), (5, repeat('five', 300000));
RESET ducklake.enable_direct_insert;
SELECT id, length(v), md5(v) FROM swr_lake WHERE id > 3 ORDER BY id;
SELECT md5(repeat('four', 500000)) AS four, md5(repeat('five', 300000)) AS five;

-- A table whose column list is larger than a ring: the backend's description
-- of it, the scan's columns and the result's schema.
DO $$
DECLARE
    r record;
    rows bigint := 0;
    columns bigint;
    total bigint;
BEGIN
    EXECUTE 'CREATE TABLE swr_wide (' ||
            (SELECT string_agg(format('%I int', rpad('column_' || g || '_', 60, 'x')), ', ') FROM generate_series(1, 1200) g)
            || ')';
    EXECUTE 'INSERT INTO swr_wide SELECT ' || (SELECT string_agg('g + ' || c, ', ') FROM generate_series(1, 1200) c) ||
            ' FROM generate_series(1, 50) g';
    FOR r IN SELECT w.* FROM swr_wide w, swr_lake l WHERE l.id = 1 LOOP
        rows := rows + 1;
        SELECT count(*), sum(value::int) INTO columns, total FROM jsonb_each_text(to_jsonb(r));
    END LOOP;
    RAISE NOTICE 'wide rows %, columns %, sum of the last row %', rows, columns, total;
END $$;

-- An error message larger than a ring, from the backend's scan to the worker and back.
CREATE FUNCTION swr_fail(int) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN
    IF $1 = 500 THEN
        RAISE EXCEPTION 'unreadable: %', repeat('e', 200000);
    END IF;
    RETURN true;
END $$;
CREATE TABLE swr_guarded (id int);
INSERT INTO swr_guarded SELECT generate_series(1, 1000);
ALTER TABLE swr_guarded ENABLE ROW LEVEL SECURITY;
CREATE POLICY swr_policy ON swr_guarded USING (swr_fail(id));
CREATE USER swr_user IN ROLE ducklake_reader;
GRANT ALL ON ALL TABLES IN SCHEMA ducklake TO swr_user;
GRANT ALL ON ALL SEQUENCES IN SCHEMA ducklake TO swr_user;
GRANT SELECT ON swr_lake, swr_guarded TO swr_user;
SET ROLE swr_user;
DO $$
DECLARE
    n bigint;
BEGIN
    SELECT count(*) INTO n FROM swr_guarded g, swr_lake l WHERE l.id = 1;
    RAISE NOTICE 'no error: % rows', n;
EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE 'error of 200000 bytes or more: %, with its cause: %', length(SQLERRM) >= 200000,
        SQLERRM LIKE '%unreadable: eeee%';
END $$;
SELECT count(*) FROM swr_lake;
RESET ROLE;

-- The worker serves nothing and every page is free again.
DO $$
BEGIN
    FOR i IN 1..1000 LOOP
        IF (SELECT active_sessions = 0 AND free_arena_pages = arena_pages FROM ducklake.worker_stats()) THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.01);
    END LOOP;
    RAISE EXCEPTION 'the shared worker still holds sessions or pages';
END $$;

DROP TABLE swr_guarded, swr_wide, swr_heap, swr_lake;
DROP FUNCTION swr_fail(int);
DROP OWNED BY swr_user;
DROP USER swr_user;
