#include "pgducklake/worker/worker_protocol.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <utility>
#include <vector>

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include "pgducklake/pg/cpp_only_file.hpp" // Must be last include.

namespace pgducklake {

namespace {

using NamedValues = std::vector<std::pair<std::string, duckdb::Value>>;

// Appends one root object whose properties `write` adds; returns the whole stream.
template <class FUNC>
std::string
Serialize(duckdb::MemoryStream &stream, FUNC write) {
	duckdb::BinarySerializer serializer(stream);
	serializer.Begin();
	write(serializer);
	serializer.End();
	return std::string(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
}

// Reads one root object from `data`; `read` consumes its properties.
template <class FUNC>
void
Deserialize(const char *data, size_t len, FUNC read) {
	// Non-owning stream over the caller's bytes; deserializing never writes.
	duckdb::MemoryStream stream(reinterpret_cast<duckdb::data_ptr_t>(const_cast<char *>(data)), len);
	duckdb::BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	read(deserializer);
	deserializer.End();
}

template <class FUNC>
std::string
EncodeFrame(FrameTag tag, FUNC write) {
	duckdb::MemoryStream stream(duckdb::Allocator::DefaultAllocator());
	stream.Write<uint8_t>(static_cast<uint8_t>(tag));
	return Serialize(stream, write);
}

void
ExpectTag(FrameTag expected, const char *data, size_t len) {
	auto tag = DecodeFrameTag(data, len);
	if (tag != expected) {
		throw duckdb::SerializationException("Failed to deserialize frame: expected tag %d, got %d",
		                                     static_cast<int>(expected), static_cast<int>(tag));
	}
}

template <class FUNC>
void
DecodeFrame(FrameTag expected, const char *data, size_t len, FUNC read) {
	ExpectTag(expected, data, len);
	Deserialize(data + 1, len - 1, read);
}

// Each pair is an object {0: name, 1: value}, DuckDB's own pair encoding.
void
WriteNamedValues(duckdb::Serializer &serializer, duckdb::field_id_t id, const char *tag, const NamedValues &values) {
	serializer.WriteList(id, tag, values.size(),
	                     [&](duckdb::Serializer::List &list, duckdb::idx_t i) { list.WriteElement(values[i]); });
}

NamedValues
ReadNamedValues(duckdb::Deserializer &deserializer, duckdb::field_id_t id, const char *tag) {
	NamedValues values;
	deserializer.ReadList(id, tag, [&](duckdb::Deserializer::List &list, duckdb::idx_t) {
		values.push_back(list.ReadElement<NamedValues::value_type>());
	});
	return values;
}

// An error keeps its extra info: the SQLSTATE, detail and hint of a Postgres error live there.
void
WriteError(duckdb::Serializer &s, const duckdb::ErrorData &error) {
	s.WriteProperty(200, "error_type", static_cast<uint8_t>(error.Type()));
	s.WriteProperty(201, "error_message", error.RawMessage().empty() ? error.Message() : error.RawMessage());
	s.WriteProperty(202, "error_extra_info", error.ExtraInfo());
}

duckdb::ErrorData
ReadError(duckdb::Deserializer &d) {
	auto type = static_cast<duckdb::ExceptionType>(d.ReadProperty<uint8_t>(200, "error_type"));
	auto message = d.ReadProperty<std::string>(201, "error_message");
	auto extra_info = d.ReadProperty<duckdb::unordered_map<std::string, std::string>>(202, "error_extra_info");
	return duckdb::ErrorData(duckdb::Exception(extra_info, type, message));
}

} // namespace

std::string
EncodeQueryFrame(const QueryFrame &frame) {
	return EncodeFrame(FrameTag::QUERY, [&](duckdb::Serializer &s) {
		s.WriteProperty(100, "sql", frame.sql);
		WriteNamedValues(s, 101, "params", frame.params);
		WriteNamedValues(s, 102, "settings", frame.settings);
		s.WriteProperty(103, "describe_only", frame.describe_only);
		s.WriteProperty(104, "backend_tag", frame.backend_tag);
		s.WriteProperty(105, "in_transaction", frame.in_transaction);
		s.WriteProperty(106, "begins_transaction", frame.begins_transaction);
		s.WriteProperty(107, "backend_start", frame.backend_start);
		s.WriteProperty(108, "local_transaction_id", frame.local_transaction_id);
		s.WriteProperty(109, "rewrite_output", frame.rewrite_output);
		s.WriteProperty(110, "user_sql", frame.user_sql);
		s.WriteProperty(111, "connection_epoch", frame.connection_epoch);
		s.WriteProperty(112, "privileges", frame.privileges);
	});
}

std::string
EncodeSchemaFrame(const ResultSchema &schema) {
	return EncodeFrame(FrameTag::SCHEMA, [&](duckdb::Serializer &s) {
		s.WriteProperty(100, "types", schema.types);
		s.WriteProperty(101, "names", schema.names);
		s.WriteProperty(102, "bound_all_parameters", schema.bound_all_parameters);
	});
}

std::string
EncodeDoneFrame() {
	return std::string(1, static_cast<char>(FrameTag::DONE));
}

std::string
EncodeErrorFrame(const duckdb::ErrorData &error) {
	return EncodeFrame(FrameTag::QUERY_ERROR, [&](duckdb::Serializer &s) { WriteError(s, error); });
}

duckdb::ErrorData
ErrorWithMessage(const duckdb::ErrorData &error, const std::string &message) {
	return duckdb::ErrorData(duckdb::Exception(error.ExtraInfo(), error.Type(), message));
}

std::string
EncodeRpcFrame(const std::string &payload, const std::vector<uint32_t> &pages) {
	std::string frame(1, static_cast<char>(FrameTag::RPC));
	uint32_t count = static_cast<uint32_t>(pages.size());
	frame.append(reinterpret_cast<const char *>(&count), sizeof(count));
	frame.append(reinterpret_cast<const char *>(pages.data()), count * sizeof(uint32_t));
	return frame + payload;
}

std::string
EncodeRpcReplyFrame(const std::string &payload, uint32_t pages_used) {
	std::string frame(1, static_cast<char>(FrameTag::RPC_REPLY));
	frame.append(reinterpret_cast<const char *>(&pages_used), sizeof(pages_used));
	return frame + payload;
}

FrameTag
DecodeFrameTag(const char *data, size_t len) {
	if (len == 0) {
		throw duckdb::SerializationException("Failed to deserialize frame: empty frame");
	}
	auto tag = static_cast<FrameTag>(static_cast<uint8_t>(data[0]));
	switch (tag) {
	case FrameTag::QUERY:
	case FrameTag::RPC_REPLY:
	case FrameTag::CHUNK_FREE:
	case FrameTag::SCHEMA:
	case FrameTag::DONE:
	case FrameTag::QUERY_ERROR:
	case FrameTag::RPC:
	case FrameTag::CHUNK_REF:
		return tag;
	}
	throw duckdb::SerializationException("Failed to deserialize frame: unknown tag %d", static_cast<int>(tag));
}

QueryFrame
DecodeQueryFrame(const char *data, size_t len) {
	QueryFrame frame;
	DecodeFrame(FrameTag::QUERY, data, len, [&](duckdb::Deserializer &d) {
		frame.sql = d.ReadProperty<std::string>(100, "sql");
		frame.params = ReadNamedValues(d, 101, "params");
		frame.settings = ReadNamedValues(d, 102, "settings");
		frame.describe_only = d.ReadProperty<bool>(103, "describe_only");
		frame.backend_tag = d.ReadProperty<std::string>(104, "backend_tag");
		frame.in_transaction = d.ReadProperty<bool>(105, "in_transaction");
		frame.begins_transaction = d.ReadProperty<bool>(106, "begins_transaction");
		frame.backend_start = d.ReadProperty<int64_t>(107, "backend_start");
		frame.local_transaction_id = d.ReadProperty<uint32_t>(108, "local_transaction_id");
		frame.rewrite_output = d.ReadProperty<bool>(109, "rewrite_output");
		frame.user_sql = d.ReadProperty<bool>(110, "user_sql");
		frame.connection_epoch = d.ReadProperty<uint32_t>(111, "connection_epoch");
		frame.privileges = d.ReadProperty<uint32_t>(112, "privileges");
	});
	return frame;
}

std::string
DecodeRpcReplyFrame(const char *data, size_t len, uint32_t &pages_used) {
	ExpectTag(FrameTag::RPC_REPLY, data, len);
	if (len < 1 + sizeof(pages_used)) {
		throw duckdb::SerializationException("Failed to deserialize frame: truncated RPC reply frame");
	}
	memcpy(&pages_used, data + 1, sizeof(pages_used));
	return std::string(data + 1 + sizeof(pages_used), len - 1 - sizeof(pages_used));
}

std::string
DecodeRpcFrame(const char *data, size_t len, std::vector<uint32_t> &pages) {
	ExpectTag(FrameTag::RPC, data, len);
	uint32_t count;
	if (len < 1 + sizeof(count)) {
		throw duckdb::SerializationException("Failed to deserialize frame: truncated RPC frame");
	}
	memcpy(&count, data + 1, sizeof(count));
	size_t header = 1 + sizeof(count) + (size_t)count * sizeof(uint32_t);
	if (len < header) {
		throw duckdb::SerializationException("Failed to deserialize frame: truncated RPC frame");
	}
	pages.resize(count);
	memcpy(pages.data(), data + 1 + sizeof(count), (size_t)count * sizeof(uint32_t));
	return std::string(data + header, len - header);
}

ResultSchema
DecodeSchemaFrame(const char *data, size_t len) {
	ResultSchema schema;
	DecodeFrame(FrameTag::SCHEMA, data, len, [&](duckdb::Deserializer &d) {
		schema.types = d.ReadProperty<duckdb::vector<duckdb::LogicalType>>(100, "types");
		schema.names = d.ReadProperty<duckdb::vector<std::string>>(101, "names");
		schema.bound_all_parameters = d.ReadProperty<bool>(102, "bound_all_parameters");
	});
	return schema;
}

duckdb::ErrorData
DecodeErrorFrame(const char *data, size_t len) {
	duckdb::ErrorData error;
	DecodeFrame(FrameTag::QUERY_ERROR, data, len, [&](duckdb::Deserializer &d) { error = ReadError(d); });
	return error;
}

std::string
SerializeChunk(duckdb::DataChunk &chunk) {
	duckdb::MemoryStream stream(duckdb::Allocator::DefaultAllocator());
	return Serialize(stream, [&](duckdb::Serializer &s) { chunk.Serialize(s); });
}

duckdb::unique_ptr<duckdb::DataChunk>
DeserializeChunk(const char *data, size_t len) {
	// DataChunk::Deserialize initializes the chunk on the default allocator, so it owns its data.
	auto chunk = duckdb::make_uniq<duckdb::DataChunk>();
	Deserialize(data, len, [&](duckdb::Deserializer &d) { chunk->Deserialize(d); });
	return chunk;
}

} // namespace pgducklake
