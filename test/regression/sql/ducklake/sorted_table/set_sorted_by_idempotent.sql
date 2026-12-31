-- Upstream: test/sql/sorted_table/set_sorted_by_idempotent.test
CREATE TABLE upstream_sort_idem (a integer, b text) USING ducklake;
SELECT max(snapshot_id) AS base FROM ducklake.ducklake_snapshot \gset
-- new snapshots, sort_info rows and sort_expression rows, which together show whether a call wrote anything
CREATE FUNCTION upstream_sort_idem_metadata(base bigint)
RETURNS TABLE (new_snapshots bigint, infos bigint, exprs bigint) LANGUAGE sql AS $$
  SELECT (SELECT max(snapshot_id) FROM ducklake.ducklake_snapshot) - base,
         (SELECT count(*) FROM ducklake.ducklake_sort_info si JOIN ducklake.ducklake_table t USING (table_id)
          WHERE t.table_name LIKE 'upstream_sort_idem%'),
         (SELECT count(*) FROM ducklake.ducklake_sort_expression se JOIN ducklake.ducklake_table t USING (table_id)
          WHERE t.table_name LIKE 'upstream_sort_idem%')
$$;
SELECT * FROM upstream_sort_idem_metadata(:base);
CALL ducklake.set_sort('upstream_sort_idem'::regclass, 'a ASC', 'b DESC');
SELECT * FROM upstream_sort_idem_metadata(:base);
-- Same sort order again: nothing written, no new snapshot
CALL ducklake.set_sort('upstream_sort_idem'::regclass, 'a ASC', 'b DESC');
CALL ducklake.set_sort('upstream_sort_idem'::regclass, 'a ASC', 'b DESC');
SELECT * FROM upstream_sort_idem_metadata(:base);
-- Spelling out the null order that ASC/DESC already imply is still the same sort
CALL ducklake.set_sort('upstream_sort_idem'::regclass, 'a ASC NULLS LAST', 'b DESC NULLS LAST');
SELECT * FROM upstream_sort_idem_metadata(:base);
-- A different null order is a different sort
CALL ducklake.set_sort('upstream_sort_idem'::regclass, 'a ASC NULLS FIRST', 'b DESC');
SELECT * FROM upstream_sort_idem_metadata(:base);
-- So is the same set of keys in a different order
CALL ducklake.set_sort('upstream_sort_idem'::regclass, 'b DESC', 'a ASC');
SELECT * FROM upstream_sort_idem_metadata(:base);
CALL ducklake.reset_sort('upstream_sort_idem'::regclass);
SELECT * FROM upstream_sort_idem_metadata(:base);
-- Clearing a sort order that is already clear writes nothing
CALL ducklake.reset_sort('upstream_sort_idem'::regclass);
SELECT * FROM upstream_sort_idem_metadata(:base);
-- The surviving sort order is the last one that was actually set, then cleared
SELECT count(*) FROM ducklake.ducklake_sort_info si JOIN ducklake.ducklake_table t USING (table_id)
WHERE t.table_name = 'upstream_sort_idem' AND si.end_snapshot IS NULL;
SELECT * FROM ducklake.get_sort('upstream_sort_idem'::regclass);
-- A sort declared at creation is the same sort as an identical set_sort
CREATE TABLE upstream_sort_idem_created (a integer) USING ducklake;
CALL ducklake.set_sort('upstream_sort_idem_created'::regclass, 'a');
SELECT max(snapshot_id) AS base2 FROM ducklake.ducklake_snapshot \gset
CALL ducklake.set_sort('upstream_sort_idem_created'::regclass, 'a ASC NULLS LAST');
SELECT * FROM upstream_sort_idem_metadata(:base2);
DROP TABLE upstream_sort_idem, upstream_sort_idem_created;
DROP FUNCTION upstream_sort_idem_metadata(bigint);
