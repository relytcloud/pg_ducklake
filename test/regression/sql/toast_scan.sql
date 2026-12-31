-- Heap rows read for the worker are detoasted: external, compressed and short-header values

CREATE TABLE toast_dl (id int) USING ducklake;
INSERT INTO toast_dl VALUES (1), (2), (3);

SET default_toast_compression = pglz;
CREATE TABLE toast_heap (id int, t text, b bytea, n numeric(38,2), a int[], j jsonb, c char(3000));
ALTER TABLE toast_heap ALTER COLUMN b SET STORAGE EXTERNAL;
-- 1: stored externally, t compressed as well; 2: compressed inline; 3: short headers
INSERT INTO toast_heap
SELECT 1, repeat('pg_ducklake ', 50000), decode(repeat('ab', 5000), 'hex'), 1.25, array_agg(hashint4(i)),
       jsonb_agg(md5(i::text)), 'x'
FROM generate_series(1, 3000) i;
INSERT INTO toast_heap VALUES (2, repeat('y', 3000), decode(repeat('cd', 1500), 'hex'), repeat('7', 30)::numeric,
                               array_fill(7, ARRAY[1500]), jsonb_build_array(repeat('z', 3000)), repeat('w', 3000));
INSERT INTO toast_heap VALUES (3, 'short', '\x01', 1.5, ARRAY[1, NULL, 3], '{"k": 1}', 'pad');

SELECT id, pg_column_compression(t) AS t_compression, pg_column_size(t) > 2000 AS t_external,
       pg_column_compression(a) AS a_compression, pg_column_size(a) > 2000 AS a_external
FROM toast_heap ORDER BY id;

SELECT h.id, length(h.t), md5(h.t), octet_length(h.b), md5(h.b), h.n, array_length(h.a, 1), h.a[2],
       length(h.j::text), length(h.c)
FROM toast_heap h JOIN toast_dl d ON h.id = d.id ORDER BY h.id;
SELECT id, length(t), md5(t), octet_length(b), md5(b), n, array_length(a, 1), a[2], length(j::text), length(c)
FROM toast_heap ORDER BY id;

DROP TABLE toast_heap, toast_dl;
