-- Array parameters in queries that run in DuckDB.

CREATE TABLE ap_t (id bigint, v text) USING ducklake;
INSERT INTO ap_t SELECT g, 'v' || g FROM generate_series(1, 10) g;

PREPARE ap_ids (bigint[]) AS SELECT id FROM ap_t WHERE id = ANY($1) ORDER BY id;
EXECUTE ap_ids(ARRAY[2, 3]);
EXECUTE ap_ids('{4,NULL,5}');
EXECUTE ap_ids('{}');
EXECUTE ap_ids(NULL);
-- Generic plan
SET plan_cache_mode = force_generic_plan;
EXECUTE ap_ids(ARRAY[6]);
EXECUTE ap_ids(ARRAY[7, 8]);
RESET plan_cache_mode;

PREPARE ap_texts (text[]) AS SELECT id FROM ap_t WHERE v = ANY($1) ORDER BY id;
EXECUTE ap_texts(ARRAY['v1', 'v10', 'none']);

PREPARE ap_delete (bigint[]) AS DELETE FROM ap_t WHERE id = ANY($1);
EXECUTE ap_delete(ARRAY[1, 2, 3]);
SELECT count(*) FROM ap_t;

-- A parameter with no context to infer its type from
PREPARE ap_bare (text) AS SELECT $1 AS label, count(*) FROM ap_t;
EXECUTE ap_bare('rows');

EXECUTE ap_ids('{{1,2},{3,4}}');

DROP TABLE ap_t;
