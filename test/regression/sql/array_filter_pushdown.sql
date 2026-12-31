-- Filters with an array constant on a PostgreSQL table are evaluated by
-- DuckDB; the other filters are still pushed down to the PostgreSQL scan.
CREATE TABLE array_filter(id INT, a INT[], t TEXT[]);
INSERT INTO array_filter VALUES
    (1, '{1,2}', '{a,"b''c"}'),
    (2, '{3}', '{}'),
    (3, '{1,NULL}', '{x}'),
    (4, NULL, NULL);
CREATE TABLE array_filter_dl(id INT) USING ducklake;
INSERT INTO array_filter_dl VALUES (1), (2), (3), (4);

SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.a = ARRAY[1,2] AND f.id < 10;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.a <> ARRAY[1,2] ORDER BY id;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.a > ARRAY[1,2] ORDER BY id;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.a IS DISTINCT FROM ARRAY[1,2] ORDER BY id;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.a IN (ARRAY[1,2], ARRAY[3]) ORDER BY id;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.a = ARRAY[1,2] OR f.a = ARRAY[3] ORDER BY id;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE NOT (f.a = ARRAY[1,2]) ORDER BY id;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.a BETWEEN ARRAY[1,2] AND ARRAY[3,4] ORDER BY id;
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.t = ARRAY['a', 'b''c'];
SELECT f.id FROM array_filter f JOIN array_filter_dl d USING (id) WHERE f.t = ARRAY[]::text[];
SELECT l.id, r.id FROM array_filter l JOIN array_filter r ON l.a = r.a JOIN array_filter_dl d ON d.id = l.id
WHERE r.id < 3 ORDER BY 1;

DROP TABLE array_filter, array_filter_dl;
