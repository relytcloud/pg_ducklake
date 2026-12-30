-- COPY <DuckLake table> TO copies the rows of the table, like COPY (SELECT ...) TO

CREATE TABLE ct_src (id int, "Name" text, amount numeric(10,2)) USING ducklake;
INSERT INTO ct_src VALUES (1, 'a', 1.50), (2, NULL, 2.50);

COPY ct_src TO STDOUT;
COPY ct_src ("Name", id) TO STDOUT (FORMAT csv, HEADER);
COPY public.ct_src (amount) TO STDOUT;
COPY ct_src (nosuch) TO STDOUT;

-- From a cached plan, twice: the statement is not changed in place.
CREATE FUNCTION ct_copy() RETURNS void LANGUAGE plpgsql AS $$ BEGIN COPY ct_src (id) TO PROGRAM 'cat > /dev/null'; END $$;
SELECT ct_copy();
SELECT ct_copy();

-- Privileges are those of a SELECT.
CREATE ROLE ct_reader;
SET ROLE ct_reader;
COPY ct_src TO STDOUT;
SELECT * FROM ct_src;
RESET ROLE;
GRANT ducklake_reader TO ct_reader;
SET ROLE ct_reader;
COPY ct_src TO STDOUT;
SELECT * FROM ct_src;
RESET ROLE;

DROP FUNCTION ct_copy();
DROP TABLE ct_src;
DROP ROLE ct_reader;
