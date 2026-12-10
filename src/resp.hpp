#pragma once
// RESP2 protocol: an incremental request parser and reply writers.
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace minikv {

struct ProtocolLimits {
  size_t max_bulk_bytes = 64u * 1024 * 1024;      // one argument
  size_t max_command_bytes = 128u * 1024 * 1024;  // all arguments of one command
  size_t max_args = 1024 * 1024;
  size_t max_inline_bytes = 64 * 1024;
};

enum class ParseStatus { Ok, NeedMore, Error };

/// Incremental parser. Feed it a buffer; it consumes complete commands from the
/// front and remembers where it stopped, so a command split across many reads
/// (or a 64 MB value arriving in 64 KB pieces) is never re-scanned from the start.
class RespParser {
 public:
  explicit RespParser(ProtocolLimits limits = {}) : limits_(limits) {}

  /// Try to read one command from `buf`, advancing `buf` past what was consumed.
  /// Ok: `out` holds the arguments. NeedMore: wait for more bytes (state is kept).
  /// Error: the stream is corrupt and the connection should be closed; see error().
  ParseStatus next(std::string_view& buf, std::vector<std::string>& out);

  const std::string& error() const { return error_; }

 private:
  enum class State { Start, BulkHeader, BulkBody };
  ParseStatus fail(std::string msg);

  ProtocolLimits limits_;
  State state_ = State::Start;
  std::vector<std::string> args_;
  size_t remaining_ = 0;    // arguments still to read for the current command
  size_t bulk_len_ = 0;     // length of the bulk string being read
  size_t total_bytes_ = 0;  // payload bytes accepted for the current command
  std::string error_;
};

// Reply writers. They append to `out`.
void append_simple(std::string& out, std::string_view s);
void append_error(std::string& out, std::string_view s);  // pass the full text, e.g. "ERR bad"
void append_int(std::string& out, long long v);
void append_bulk(std::string& out, std::string_view s);
void append_null(std::string& out);
void append_array_header(std::string& out, size_t n);

/// Encode a command as a RESP array of bulk strings (used by the AOF).
void append_command(std::string& out, const std::vector<std::string>& argv);

}  // namespace minikv
