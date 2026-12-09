-- Upstream: test/sql/partitioning/murmur3_small_numeric_types.test
-- the Iceberg spec hashes every integer type like a long: hash(1) = 1392991556
SELECT ducklake.murmur3_32(1::smallint), ducklake.murmur3_32(1::integer), ducklake.murmur3_32(1::bigint);
-- floats are hashed as the double they widen to: hash(1.0) = -142385009, and negative zero hashes as zero
SELECT ducklake.murmur3_32(1.0::real), ducklake.murmur3_32(1.0::double precision),
       ducklake.murmur3_32('-0'::real), ducklake.murmur3_32(0.0::double precision);
SELECT ducklake.murmur3_32(NULL::smallint), ducklake.murmur3_32(NULL::real);
-- TINYINT has no PostgreSQL type, so it is hashed in DuckDB directly
SELECT * FROM ducklake.query($$ SELECT murmur3_32(1::TINYINT) AS tiny, murmur3_32(1::SMALLINT) AS small, murmur3_32(NULL::TINYINT) AS tiny_null $$);
