# Backends whose statements hold arena pages of the shared worker at the same
# time: results they have not read, and pages their scans of a PostgreSQL
# table are read through.
setup { CREATE TABLE swp_lake (id int) USING ducklake; }
setup { INSERT INTO swp_lake VALUES (1); }
setup
{
	CREATE TABLE swp_heap (id int, t text);
	INSERT INTO swp_heap SELECT g, repeat('x', 100) FROM generate_series(1, 50000) g;
	CREATE FUNCTION swp_pages_free() RETURNS bool LANGUAGE plpgsql AS $$
	BEGIN
		FOR i IN 1..1000 LOOP
			IF (SELECT active_sessions = 0 AND free_arena_pages = arena_pages FROM ducklake.worker_stats()) THEN
				RETURN true;
			END IF;
			PERFORM pg_sleep(0.01);
		END LOOP;
		RETURN false;
	END $$;
}

teardown
{
	DROP TABLE swp_lake, swp_heap;
	DROP FUNCTION swp_pages_free();
}

session s1
step s1_begin { BEGIN; }
step s1_declare { DECLARE c CURSOR FOR SELECT h.id, length(h.t) FROM swp_heap h, swp_lake l WHERE l.id = 1; }
step s1_fetch { FETCH 2 FROM c; }
step s1_commit { COMMIT; }

session s2
step s2_begin { BEGIN; }
step s2_declare { DECLARE d CURSOR FOR SELECT h.id, length(h.t) FROM swp_heap h, swp_lake l WHERE l.id = 1; }
step s2_fetch { FETCH 2 FROM d; }
step s2_rollback { ROLLBACK; }

session s3
step s3_scan { SELECT count(*), sum(h.id), sum(length(h.t)) FROM swp_heap h, swp_lake l WHERE l.id = 1; }
step s3_in_use { SELECT free_arena_pages < arena_pages AS pages_in_use FROM ducklake.worker_stats(); }
step s3_free { SELECT swp_pages_free(); }
step s3_kill { SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name LIKE '%/s1'; }

# Two backends sit on unread results; a third one's scan and result still run to the end.
permutation s1_begin s1_declare s1_fetch s2_begin s2_declare s2_fetch s3_in_use s3_scan s1_fetch s2_fetch s3_scan s1_commit s2_rollback s3_free
# A backend terminated while it holds pages gives them back.
permutation s2_begin s2_declare s2_fetch s1_begin s1_declare s1_fetch s3_kill s2_rollback s3_free s3_scan
