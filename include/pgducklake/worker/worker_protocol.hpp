#pragma once
// Wire format between a dispatching backend and the duckdb worker. The two
// shm_mq rings are the control plane: every message is one frame, a FrameTag
// byte followed by a payload (query text, schemas, errors, request and reply
// headers, page numbers). Rows never travel in a frame: they are written into
// pages of the worker's arena, the data plane, in either direction.

#include "duckdb.hpp"

#include <string>
#include <utility>
#include <vector>

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

enum class FrameTag : uint8_t {
	// backend -> worker
	QUERY = 1, // the query to run or describe: sql, parameters, session settings
	RPC_REPLY =
	    2, // reply to an RPC frame: how many lent pages were written, then a payload the transport does not read
	CHUNK_FREE = 3, // the backend is done with a result page
	// worker -> backend
	SCHEMA = 10,      // result columns, sent once before any page
	DONE = 12,        // the result is complete
	QUERY_ERROR = 13, // the query failed: exception type + message
	RPC = 14,         // the worker needs the backend; may lend pages for the rows of the answer
	CHUNK_REF = 15,   // a result page the worker wrote
};

constexpr uint32_t NO_ARENA_PAGE = UINT32_MAX;

struct QueryFrame {
	std::string sql;
	// PG $n parameters, named "n", already converted to DuckDB values.
	std::vector<std::pair<std::string, duckdb::Value>> params;
	// DuckDB settings applied to the session connection as SET name = value.
	std::vector<std::pair<std::string, duckdb::Value>> settings;
	// Prepare only: the worker replies SCHEMA then DONE without running the query.
	bool describe_only = false;
	// Opaque to the transport: names the state the worker keeps for the dispatching backend.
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
	// Opaque to the transport: what the dispatching role may do in the worker.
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
// `pages_used`: how many of the request's lent pages were written, in their order.
std::string EncodeRpcReplyFrame(const std::string &payload, uint32_t pages_used);
std::string EncodeSchemaFrame(const ResultSchema &schema);
std::string EncodeDoneFrame();
std::string EncodeErrorFrame(const duckdb::ErrorData &error);
// `error` with its raw message replaced.
duckdb::ErrorData ErrorWithMessage(const duckdb::ErrorData &error, const std::string &message);
// `pages` are the arena pages lent for the reply's rows, to be written in this order.
std::string EncodeRpcFrame(const std::string &payload, const std::vector<uint32_t> &pages);

// Decoders take a complete frame; the tag must match the decoder.
FrameTag DecodeFrameTag(const char *data, size_t len);
QueryFrame DecodeQueryFrame(const char *data, size_t len);
std::string DecodeRpcReplyFrame(const char *data, size_t len, uint32_t &pages_used);
std::string DecodeRpcFrame(const char *data, size_t len, std::vector<uint32_t> &pages);
ResultSchema DecodeSchemaFrame(const char *data, size_t len);
duckdb::ErrorData DecodeErrorFrame(const char *data, size_t len);

// Arena pages carry every row that crosses between a backend and the worker:
// the worker writes result pages and the backend reads them, the backend
// writes the rows the worker asked it for into the pages the worker lent and
// the worker reads them. A page holds either rows, laid out so the reader uses
// them in place (fixed-width columns as their flat vector data, text and blob
// columns as offsets plus bytes, each with an optional validity mask), or one
// part of a serialized chunk, which the reader copies out and decodes once the
// last part arrived. Serialized parts carry what the row layout cannot: nested
// types, and a single row larger than a page.
std::string EncodeChunkRefFrame(uint32_t page);
uint32_t DecodeChunkRefFrame(const char *data, size_t len);
std::string EncodeChunkFreeFrame(uint32_t page);
uint32_t DecodeChunkFreeFrame(const char *data, size_t len);

bool PageLayoutSupported(const duckdb::vector<duckdb::LogicalType> &types);

std::string SerializeChunk(duckdb::DataChunk &chunk);
duckdb::unique_ptr<duckdb::DataChunk> DeserializeChunk(const char *data, size_t len);

// Writes one chunk as a sequence of pages.
class PageWriter {
public:
	// `chunk` must stay as it is until Done(). `row_layout`: the reader knows the
	// chunk's types, so rows may be laid out for reading in place.
	void Begin(duckdb::DataChunk &chunk, bool row_layout);
	bool
	Done() const {
		return !chunk_;
	}
	void WriteNext(char *page, size_t capacity);

private:
	void WriteBytes(char *page, size_t capacity);

	duckdb::DataChunk *chunk_ = nullptr;
	duckdb::idx_t start_ = 0;
	bool row_layout_ = false;
	std::string bytes_; // serialized rows not written yet, from bytes_start_
	size_t bytes_start_ = 0;
	bool in_bytes_ = false;
};

// Reads the pages of a PageWriter back.
class PageReader {
public:
	// The chunk a page completes, or nullptr while parts of it are missing.
	// `in_place` tells that the chunk references the page, which must then
	// outlive it; `owner`, if given, is kept by such a chunk's vectors.
	duckdb::unique_ptr<duckdb::DataChunk> Read(const char *page, size_t capacity,
	                                           const duckdb::vector<duckdb::LogicalType> &types, bool &in_place,
	                                           duckdb::shared_ptr<void> owner = nullptr);
	// Parts of a serialized chunk were read and its last part is still missing.
	bool
	Partial() const {
		return !bytes_.empty();
	}

private:
	std::string bytes_;
};

} // namespace pgducklake
