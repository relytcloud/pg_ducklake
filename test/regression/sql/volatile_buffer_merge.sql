-- MERGE into a table with a volatile buffer (PG 15+)

SELECT current_setting('server_version_num')::int >= 150000 AS has_merge \gset
\if :has_merge

\set QUIET off

CREATE TABLE vm (id int, val varchar(10), n numeric(10,2) NOT NULL DEFAULT 7) USING ducklake
WITH (ducklake.volatile_buffer = true);
CREATE TABLE vm_src (id int, val text) USING ducklake;
INSERT INTO vm_src VALUES (1, 's1'), (2, 's2'), (5, 's5'), (50, 's50'), (51, 's51');
INSERT INTO vm SELECT g, 'v' || g, g FROM generate_series(1, 3) g;
CALL ducklake.flush_volatile_buffer('vm');
INSERT INTO vm SELECT g, 'v' || g, g FROM generate_series(4, 6) g;

-- Every kind of action, on rows in data files (1, 2) and in the buffer (5)
MERGE INTO vm USING vm_src s ON vm.id = s.id
WHEN MATCHED AND s.id = 1 THEN DELETE
WHEN MATCHED AND s.id = 2 THEN DO NOTHING
WHEN MATCHED THEN UPDATE SET val = 'm' || s.val, n = vm.n + 100
WHEN NOT MATCHED AND s.id = 51 THEN DO NOTHING
WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val);
SELECT * FROM vm ORDER BY id;

-- Insert only, then delete only
MERGE INTO vm USING vm_src s ON vm.id = s.id
WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.val, 0);
MERGE INTO vm USING vm_src s ON vm.id = s.id
WHEN MATCHED THEN DELETE;
SELECT * FROM vm ORDER BY id;

-- Source subquery with a join, and a parameter
PREPARE vm_merge(int) AS
MERGE INTO vm t USING (SELECT a.id, b.val FROM vm_src a JOIN vm_src b USING (id) WHERE a.id <= $1) s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET val = s.val
WHEN NOT MATCHED THEN INSERT (id, val, n) VALUES (s.id, s.val, $1);
EXECUTE vm_merge(2);
SELECT * FROM vm ORDER BY id;

-- Errors
MERGE INTO vm USING (VALUES (3), (3)) s(id) ON vm.id = s.id
WHEN MATCHED THEN UPDATE SET val = 'twice';
MERGE INTO vm USING vm_src s ON vm.id = s.id
WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, 'longer than ten');

CALL ducklake.flush_volatile_buffer('vm');
SELECT * FROM vm ORDER BY id;

DROP TABLE vm;
DROP TABLE vm_src;

\endif
