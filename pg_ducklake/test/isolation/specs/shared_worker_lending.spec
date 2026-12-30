# Requests that lend several arena pages, in a small arena: 12 pages of 64kB
# for 4 sessions, so 8 overflow pages, 2 of them for the scans of a session.
setup { ALTER SYSTEM SET ducklake.worker_page_size = '64kB'; }
setup { ALTER SYSTEM SET ducklake.worker_arena_pages = 12; }
setup { ALTER SYSTEM SET ducklake.max_worker_sessions = 4; }
setup { SELECT pg_reload_conf(); }
setup { CREATE TABLE swl_lake (id int, t text) USING ducklake; }
setup { INSERT INTO swl_lake SELECT g, repeat('y', 100) FROM generate_series(1, 30000) g; }
setup
{
	CREATE TABLE swl_heap (id int, t text);
	INSERT INTO swl_heap SELECT g, repeat('x', 100) FROM generate_series(1, 50000) g;
	CREATE FUNCTION swl_pages_free() RETURNS bool LANGUAGE plpgsql AS $$
	BEGIN
		FOR i IN 1..1000 LOOP
			IF (SELECT active_sessions = 0 AND free_arena_pages = arena_pages FROM ducklake.worker_stats()) THEN
				RETURN true;
			END IF;
			PERFORM pg_sleep(0.01);
		END LOOP;
		RETURN false;
	END $$;
	CREATE PROCEDURE swl_restart_worker(pages int) LANGUAGE plpgsql AS $$
	BEGIN
		FOR i IN 1..100 LOOP
			PERFORM pg_terminate_backend(worker_pid) FROM ducklake.worker_stats();
			WHILE EXISTS (SELECT 1 FROM ducklake.worker_stats() WHERE worker_pid IS NOT NULL) LOOP
				PERFORM pg_sleep(0.01);
			END LOOP;
			PERFORM count(*) FROM swl_lake WHERE id = 1;
			IF (SELECT arena_pages FROM ducklake.worker_stats()) = pages THEN
				RETURN;
			END IF;
			PERFORM pg_sleep(0.1);
		END LOOP;
		RAISE EXCEPTION 'the shared worker did not start with % arena pages', pages;
	END $$;
	CALL swl_restart_worker(12);
}

# Runs after the teardown of each session, which resets one setting.
teardown
{
	SELECT pg_reload_conf();
	CALL swl_restart_worker(64);
	DROP TABLE swl_lake, swl_heap;
	DROP FUNCTION swl_pages_free();
	DROP PROCEDURE swl_restart_worker(int);
}

session s1
step s1_begin { BEGIN; }
step s1_declare { DECLARE c CURSOR FOR SELECT id, length(t) FROM swl_lake ORDER BY id; }
step s1_fetch { FETCH 2 FROM c; }
step s1_rest { MOVE ALL FROM c; }
step s1_commit { COMMIT; }
teardown { ALTER SYSTEM RESET ducklake.worker_page_size; }

session s2
step s2_begin { BEGIN; }
step s2_declare { DECLARE d CURSOR FOR SELECT h.id, length(h.t) FROM swl_heap h, swl_lake l WHERE l.id = 1; }
step s2_fetch { FETCH 2 FROM d; }
step s2_sort { SELECT h.id, length(h.t) FROM swl_heap h, swl_lake l WHERE l.id = 1 ORDER BY h.t DESC, h.id DESC LIMIT 2; }
step s2_commit { COMMIT; }
teardown { ALTER SYSTEM RESET ducklake.worker_arena_pages; }

session s3
step s3_sort { SELECT h.id, length(h.t) FROM swl_heap h, swl_lake l WHERE l.id = 1 ORDER BY h.t, h.id DESC LIMIT 2; }
step s3_join { SELECT count(*), sum(a.id) FROM swl_heap a JOIN swl_heap b ON a.id = b.id + 1, swl_lake l WHERE l.id = 1; }
step s3_in_use { SELECT free_arena_pages < arena_pages AS pages_in_use FROM ducklake.worker_stats(); }
step s3_free { SELECT swl_pages_free(); }
teardown { ALTER SYSTEM RESET ducklake.max_worker_sessions; }

# A sort and a hash join build over scans of many pages while another backend's result stays open.
permutation s1_begin s1_declare s1_fetch s3_in_use s3_sort s3_join s1_rest s1_commit s3_free
# The same while a result and a scan that has read ahead both stay open.
permutation s1_begin s1_declare s1_fetch s2_begin s2_declare s2_fetch s3_sort s3_join s2_sort s1_fetch s2_fetch s3_join s2_commit s1_commit s3_free
