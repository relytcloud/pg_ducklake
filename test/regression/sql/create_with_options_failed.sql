-- A CREATE TABLE that fails must not leave its ducklake.table_path to later statements.
CREATE TABLE cwof_ref (id int PRIMARY KEY);
CREATE TABLE cwof_t1 (a int REFERENCES cwof_ref (id)) USING ducklake
  WITH (ducklake.table_path = '/tmp/cwof_t1/');

CREATE TABLE cwof_t2 (a int) USING ducklake;
SELECT path, path_is_relative FROM ducklake.ducklake_table
WHERE table_name = 'cwof_t2' AND end_snapshot IS NULL;

DROP TABLE cwof_t2, cwof_ref;
