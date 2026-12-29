-- DuckDB combines the join filters of all uses of a CTE with OR before they
-- reach the scan of the PostgreSQL table.
CREATE TABLE scan_filter_cte AS
SELECT g AS id, NULLIF(g % 9, 0) AS k, 'v' || g % 9 AS s FROM generate_series(1, 20000) g;
ANALYZE scan_filter_cte;
CREATE TABLE scan_filter_cte_dl (one int) USING ducklake;
INSERT INTO scan_filter_cte_dl VALUES (1);

WITH c AS (SELECT id, k FROM scan_filter_cte)
SELECT COUNT(*) FROM c a JOIN c b USING (id), scan_filter_cte_dl WHERE a.k IN (1, 6, 8) AND b.k IN (1, 8);
WITH c AS (SELECT id, s FROM scan_filter_cte)
SELECT COUNT(*) FROM c a JOIN c b USING (id), scan_filter_cte_dl
WHERE a.s IN ('v1', 'v6', 'v8') AND b.s IN ('v1', 'v8');
WITH c AS (SELECT id, k FROM scan_filter_cte)
SELECT COUNT(*) FROM c a JOIN c b USING (id) JOIN c d USING (id), scan_filter_cte_dl
WHERE a.k IN (1, 6, 8) AND b.k IN (1, 8) AND d.k IN (1, 3, 8);
-- Together with a filter that PostgreSQL has to apply
WITH c AS (SELECT id, k FROM scan_filter_cte WHERE k > 1)
SELECT COUNT(*) FROM c a JOIN c b USING (id), scan_filter_cte_dl WHERE a.k IN (1, 6, 8) AND b.k IN (1, 8);
-- The uses keep different rows, so the scan has to return the rows of both
WITH c AS (SELECT id, k FROM scan_filter_cte)
SELECT a.k, b.k, COUNT(*) FROM c a JOIN c b ON a.id = b.id + 1, scan_filter_cte_dl
WHERE a.k IN (2, 5, 7) AND b.k IN (1, 4, 8)
GROUP BY a.k, b.k ORDER BY a.k, b.k;
-- For consecutive keys DuckDB only makes a filter that cannot be written as SQL. Then the scan has to return the rows
-- of that use too, and not only the ones that match the filter of the other use.
CREATE TABLE scan_filter_keys AS SELECT g AS k FROM generate_series(2, 4) g;
ANALYZE scan_filter_keys;
WITH c AS (SELECT id, k FROM scan_filter_cte)
SELECT a.k, b.k, COUNT(*) FROM c a JOIN c b ON a.id = b.id + 1, scan_filter_cte_dl
WHERE a.k IN (SELECT k FROM scan_filter_keys) AND b.k IN (1, 8)
GROUP BY a.k, b.k ORDER BY a.k, b.k;

DROP TABLE scan_filter_keys, scan_filter_cte, scan_filter_cte_dl;
