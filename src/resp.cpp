#include "resp.hpp"

#include <algorithm>
#include <charconv>

namespace minikv {
namespace {

constexpr size_t kMaxHeaderLine = 64;

bool parse_ll(std::string_view s, long long& v) {
  if (s.empty() || s.size() > 20) return false;
  auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
  return ec == std::errc() && p == s.data() + s.size();
}

void split_inline(std::string_view line, std::vector<std::string>& out) {
  out.clear();
  size_t i = 0;
  while (i < line.size()) {
    while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) ++i;
    size_t j = i;
    while (j < line.size() && line[j] != ' ' && line[j] != '\t') ++j;
    if (j > i) out.emplace_back(line.substr(i, j - i));
    i = j;
  }
}

}  // namespace

ParseStatus RespParser::fail(std::string msg) {
  error_ = std::move(msg);
  return ParseStatus::Error;
}

ParseStatus RespParser::next(std::string_view& buf, std::vector<std::string>& out) {
  for (;;) {
    switch (state_) {
      case State::Start: {
        if (buf.empty()) return ParseStatus::NeedMore;
        const size_t nl = buf.find('\n');
        if (buf[0] != '*') {
          // Inline command, e.g. typed into telnet or nc: "SET a 1\r\n".
          if (nl == std::string_view::npos) {
            if (buf.size() > limits_.max_inline_bytes) return fail("too big inline request");
            return ParseStatus::NeedMore;
          }
          if (nl > limits_.max_inline_bytes) return fail("too big inline request");
          std::string_view line = buf.substr(0, nl);
          buf.remove_prefix(nl + 1);
          if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
          split_inline(line, out);
          if (out.empty()) continue;  // blank line
          return ParseStatus::Ok;
        }
        if (nl == std::string_view::npos) {
          if (buf.size() > kMaxHeaderLine) return fail("invalid multibulk length");
          return ParseStatus::NeedMore;
        }
        if (nl < 3 || buf[nl - 1] != '\r') return fail("invalid multibulk length");
        long long n = 0;
        if (!parse_ll(buf.substr(1, nl - 2), n)) return fail("invalid multibulk length");
        buf.remove_prefix(nl + 1);
        if (n <= 0) continue;  // "*0" and "*-1" carry no command
        if (static_cast<unsigned long long>(n) > limits_.max_args) return fail("invalid multibulk length");
        remaining_ = static_cast<size_t>(n);
        args_.clear();
        args_.reserve(std::min<size_t>(remaining_, 1024));
        total_bytes_ = 0;
        state_ = State::BulkHeader;
        continue;
      }
      case State::BulkHeader: {
        if (buf.empty()) return ParseStatus::NeedMore;
        const size_t nl = buf.find('\n');
        if (nl == std::string_view::npos) {
          if (buf.size() > kMaxHeaderLine) return fail("invalid bulk length");
          return ParseStatus::NeedMore;
        }
        if (buf[0] != '$') return fail("expected '$', got '" + std::string(1, buf[0]) + "'");
        if (nl < 3 || buf[nl - 1] != '\r') return fail("invalid bulk length");
        long long len = 0;
        if (!parse_ll(buf.substr(1, nl - 2), len) || len < 0 ||
            static_cast<unsigned long long>(len) > limits_.max_bulk_bytes) {
          return fail("invalid bulk length");
        }
        total_bytes_ += static_cast<size_t>(len);
        if (total_bytes_ > limits_.max_command_bytes) return fail("command too large");
        buf.remove_prefix(nl + 1);
        bulk_len_ = static_cast<size_t>(len);
        state_ = State::BulkBody;
        continue;
      }
      case State::BulkBody: {
        if (buf.size() < bulk_len_ + 2) return ParseStatus::NeedMore;
        if (buf[bulk_len_] != '\r' || buf[bulk_len_ + 1] != '\n') return fail("bad bulk string terminator");
        args_.emplace_back(buf.substr(0, bulk_len_));
        buf.remove_prefix(bulk_len_ + 2);
        if (--remaining_ == 0) {
          state_ = State::Start;
          out = std::move(args_);
          args_.clear();
          return ParseStatus::Ok;
        }
        state_ = State::BulkHeader;
        continue;
      }
    }
  }
}

void append_simple(std::string& out, std::string_view s) {
  out += '+';
  out += s;
  out += "\r\n";
}
void append_error(std::string& out, std::string_view s) {
  out += '-';
  out += s;
  out += "\r\n";
}
void append_int(std::string& out, long long v) {
  out += ':';
  out += std::to_string(v);
  out += "\r\n";
}
void append_bulk(std::string& out, std::string_view s) {
  out += '$';
  out += std::to_string(s.size());
  out += "\r\n";
  out += s;
  out += "\r\n";
}
void append_null(std::string& out) { out += "$-1\r\n"; }
void append_array_header(std::string& out, size_t n) {
  out += '*';
  out += std::to_string(n);
  out += "\r\n";
}
void append_command(std::string& out, const std::vector<std::string>& argv) {
  append_array_header(out, argv.size());
  for (const auto& a : argv) append_bulk(out, a);
}

}  // namespace minikv
