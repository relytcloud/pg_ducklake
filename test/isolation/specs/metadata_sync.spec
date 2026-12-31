# DDL committed by DuckDB clients that attach the catalog directly is mirrored into the PostgreSQL
# catalog when the client commits. The clients are simulated by writing their commits into the
# metadata tables, snapshot row first; ms_commit claims the snapshot `ahead` of the latest one.
setup { CREATE TABLE ms_base (x int) USING ducklake; }
setup
{
	CREATE FUNCTION ms_commit(ahead int, new_table text) RETURNS void LANGUAGE plpgsql AS $$
	DECLARE
		snap bigint;
		tid bigint;
	BEGIN
		INSERT INTO ducklake.ducklake_snapshot
		SELECT snapshot_id + ahead, now(), schema_version, next_catalog_id + 2 * ahead, next_file_id
		FROM ducklake.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1
		RETURNING snapshot_id, next_catalog_id - 2 INTO snap, tid;
		IF new_table IS NULL THEN
			UPDATE ducklake.ducklake_table SET end_snapshot = snap
			WHERE table_name LIKE 'ms\_ext\_%' AND end_snapshot IS NULL;
			RETURN;
		END IF;
		INSERT INTO ducklake.ducklake_table
		SELECT tid, gen_random_uuid(), snap, NULL, schema_id, new_table, NULL, true
		FROM ducklake.ducklake_schema WHERE schema_name = 'public' AND end_snapshot IS NULL;
		INSERT INTO ducklake.ducklake_column
			(column_id, begin_snapshot, end_snapshot, table_id, column_order, column_name, column_type,
			 initial_default, default_value, nulls_allowed, parent_column)
		VALUES (tid + 1, snap, NULL, tid, 0, 'x', 'int32', NULL, NULL, true, NULL);
	END
	$$;
}

teardown
{
	SELECT ms_commit(1, NULL);
	DROP FUNCTION ms_commit(int, text);
	DROP TABLE ms_base;
}

session s1
step s1_begin { BEGIN; }
step s1_a { SELECT ms_commit(1, 'ms_ext_a'); }
step s1_commit { COMMIT; }
step s1_rollback { ROLLBACK; }
step s1_mirrored { SELECT relname FROM pg_class WHERE relname LIKE 'ms\_ext\_%' ORDER BY 1; }

session s2
step s2_begin { BEGIN; }
step s2_same_snapshot { SELECT ms_commit(1, 'ms_ext_b'); }
step s2_next_snapshot { SELECT ms_commit(2, 'ms_ext_c'); }
step s2_commit { COMMIT; }
step s2_rollback { ROLLBACK; }

# Two clients claim the same snapshot: the one that loses mirrors nothing.
permutation s1_begin s1_a s2_begin s2_same_snapshot s1_mirrored s1_commit s2_rollback s1_mirrored
permutation s1_begin s1_a s2_begin s2_same_snapshot s1_rollback s2_commit s1_mirrored
# Two clients commit different snapshots at the same time.
permutation s1_begin s1_a s2_begin s2_next_snapshot s2_commit s1_mirrored s1_commit s1_mirrored
