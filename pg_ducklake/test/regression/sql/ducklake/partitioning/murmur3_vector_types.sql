-- Upstream: test/sql/partitioning/murmur3_vector_types.test
SELECT * FROM ducklake.query($$
  SELECT count(*) AS mismatches FROM test_vector_types(NULL::INT[]) t(v)
  WHERE murmur3_32(v) IS DISTINCT FROM murmur3_32(v::VARCHAR) $$);
