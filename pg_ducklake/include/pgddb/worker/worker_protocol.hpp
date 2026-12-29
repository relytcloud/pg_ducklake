#pragma once
// Wire format between a dispatching backend and the duckdb worker: every shm_mq
// message is one frame, a FrameTag byte followed by a payload written with
// DuckDB's BinarySerializer, so values, types and chunks reuse DuckDB's codecs.

#include "duckdb.hpp"

#include <string>
#include <utility>
#include <vector>

#include "pgddb/utility/cpp_only_file.hpp" // Must be last include.

namespace pgddb {

enum class FrameTag : uint8_t {
	// backend -> worker
	QUERY = 1,      // the query to run or describe: sql, parameters, session settings
	RPC_REPLY = 2,  // reply to an RPC frame; payload is extension-defined
	CHUNK_FREE = 3, // the backend is done with an arena page
	// worker -> backend
	SCHEMA = 10,      // result columns, sent once before any chunk
	CHUNK = 11,       // one serialized result DataChunk (nested types, oversized rows)
	DONE = 12,        // the result is complete
	QUERY_ERROR = 13, // the query failed: exception type + message
	RPC = 14,         // the worker needs the backend; payload is extension-defined
	CHUNK_REF = 15,   // one result chunk, laid out by reference in an arena page
};

struct QueryFrame {
	std::string sql;
	// PG $n parameters, named "n", already converted to DuckDB values.
	std::vector<std::pair<std::string, duckdb::Value>> params;
	// DuckDB settings applied to the session connection as SET name = value.
	std::vector<std::pair<std::string, duckdb::Value>> settings;
	// Prepare only: the worker replies SCHEMA then DONE without running the query.
	bool describe_only = false;
	// Extension-defined: names the state the worker keeps for the dispatching backend.
	std::string backend_tag;
	// Pass the result's text through DuckdbWorker::RewriteText (EXPLAIN output).
	bool rewrite_output = false;
	// Run on the DuckDB transaction the worker keeps open for the backend's
	// transaction; `begins_transaction` opens it. A COMMIT sent this way ends
	// it, and the worker rolls it back once the backend's transaction is gone.
	bool in_transaction = false;
	bool begins_transaction = false;
	// The text was written by a user: every statement goes through DuckdbWorker::VetStatement.
	bool user_sql = false;
	// The worker keeps one connection per backend, with its session-local
	// settings, variables and temporary objects; a new epoch asks for a fresh one.
	uint32_t connection_epoch = 0;
	// Extension-defined: what the dispatching role may do in the worker.
	uint32_t privileges = 0;
	// Filled in by Dispatch: identify the backend's transaction.
	int64_t backend_start = 0;
	uint32_t local_transaction_id = 0;
};

// What preparing a query reports. DuckDB reports no reliable result types
// until it can infer the type of every parameter.
struct ResultSchema {
	duckdb::vector<duckdb::LogicalType> types;
	duckdb::vector<std::string> names;
	bool bound_all_parameters = true;
};

// Encoders return the complete frame (tag + payload).
std::string EncodeQueryFrame(const QueryFrame &frame);
std::string EncodeRpcReplyFrame(const std::string &payload);
std::string EncodeSchemaFrame(const ResultSchema &schema);
std::string EncodeChunkFrame(duckdb::DataChunk &chunk);
std::string EncodeDoneFrame();
std::string EncodeErrorFrame(const duckdb::ErrorData &error);
// `error` with its raw message replaced.
duckdb::ErrorData ErrorWithMessage(const duckdb::ErrorData &error, const std::string &message);
std::string EncodeRpcFrame(const std::string &payload);

// Decoders take a complete frame; the tag must match the decoder.
FrameTag DecodeFrameTag(const char *data, size_t len);
QueryFrame DecodeQueryFrame(const char *data, size_t len);
std::string DecodePayloadFrame(const char *data, size_t len); // RPC and RPC_REPLY
ResultSchema DecodeSchemaFrame(const char *data, size_t len);
duckdb::unique_ptr<duckdb::DataChunk> DecodeChunkFrame(const char *data, size_t len);
duckdb::ErrorData DecodeErrorFrame(const char *data, size_t len);

// A materialized query result as an RPC payload: either an error or names,
// types and rows. Encoding consumes the result.
std::string EncodeQueryResult(duckdb::QueryResult &result);
duckdb::unique_ptr<duckdb::QueryResult> DecodeQueryResult(const std::string &payload);

// Arena pages: a result chunk written once into shared memory by the worker
// and read in place by the backend. Fixed-width columns are stored as their
// flat vector data, text and blob columns as offsets plus bytes, each with
// an optional validity mask; nested types are not supported and travel as
// serialized CHUNK frames instead.
std::string EncodeChunkRefFrame(uint32_t page);
uint32_t DecodeChunkRefFrame(const char *data, size_t len);
std::string EncodeChunkFreeFrame(uint32_t page);
uint32_t DecodeChunkFreeFrame(const char *data, size_t len);

bool PageLayoutSupported(const duckdb::vector<duckdb::LogicalType> &types);
// Rows of the flat `chunk`, starting at `start`, that fit into `capacity`
// bytes; 0 when even the first row does not fit.
duckdb::idx_t RowsThatFitPage(duckdb::DataChunk &chunk, duckdb::idx_t start, size_t capacity);
void WritePage(duckdb::DataChunk &chunk, duckdb::idx_t start, duckdb::idx_t count, char *page);
// The chunk references `page` and `strings` (text/blob pointers into the page);
// both must outlive it.
duckdb::unique_ptr<duckdb::DataChunk> ReadPage(const char *page, size_t capacity,
                                               const duckdb::vector<duckdb::LogicalType> &types,
                                               duckdb::vector<duckdb::unsafe_unique_array<duckdb::string_t>> &strings);

} // namespace pgddb
