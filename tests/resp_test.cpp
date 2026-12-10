#include "resp.hpp"
#include "test.hpp"

using namespace minikv;

namespace {
struct Result {
  ParseStatus st;
  std::vector<std::string> args;
  size_t left;
};
Result parse_one(RespParser& p, std::string_view in) {
  Result r;
  r.st = p.next(in, r.args);
  r.left = in.size();
  return r;
}
}  // namespace

TEST(resp_simple_array) {
  RespParser p;
  auto r = parse_one(p, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nhi\r\n");
  CHECK(r.st == ParseStatus::Ok);
  CHECK_EQ(r.args.size(), 3u);
  CHECK_EQ(r.args[0], "SET");
  CHECK_EQ(r.args[2], "hi");
  CHECK_EQ(r.left, 0u);
}

TEST(resp_binary_safe_and_empty) {
  RespParser p;
  std::string in = std::string("*2\r\n$3\r\na\r\n\r\n$0\r\n\r\n");
  auto r = parse_one(p, in);
  CHECK(r.st == ParseStatus::Ok);
  CHECK_EQ(r.args[0], std::string("a\r\n"));
  CHECK_EQ(r.args[1], std::string());
}

TEST(resp_pipelined_commands_consume_one_at_a_time) {
  RespParser p;
  std::string in = "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
  std::string_view v(in);
  std::vector<std::string> a;
  CHECK(p.next(v, a) == ParseStatus::Ok);
  CHECK_EQ(v.size(), in.size() / 2);
  CHECK(p.next(v, a) == ParseStatus::Ok);
  CHECK_EQ(v.size(), 0u);
  CHECK(p.next(v, a) == ParseStatus::NeedMore);
}

TEST(resp_byte_by_byte) {
  // A command delivered one byte at a time must parse to the same result.
  const std::string wire = "*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n";
  RespParser p;
  std::string buf;
  std::vector<std::string> a;
  int ok = 0;
  for (char c : wire) {
    buf.push_back(c);
    std::string_view v(buf);
    ParseStatus st = p.next(v, a);
    buf.erase(0, buf.size() - v.size());
    if (st == ParseStatus::Ok) ++ok;
    else CHECK(st == ParseStatus::NeedMore);
  }
  CHECK_EQ(ok, 1);
  CHECK_EQ(a[1], "hello");
  CHECK(buf.empty());
}

TEST(resp_inline) {
  RespParser p;
  auto r = parse_one(p, "SET  a   1 \r\n");
  CHECK(r.st == ParseStatus::Ok);
  CHECK_EQ(r.args.size(), 3u);
  CHECK_EQ(r.args[1], "a");
  auto blank = parse_one(p, "\r\nPING\n");
  CHECK(blank.st == ParseStatus::Ok);  // blank line skipped, then PING with bare \n
  CHECK_EQ(blank.args[0], "PING");
}

TEST(resp_errors) {
  const char* bad[] = {
      "*abc\r\n", "*2\r\n$x\r\n", "*1\r\n$-5\r\n", "*1\r\n+OK\r\n", "*1\r\n$3\r\nabcde\r\n",
      "*99999999999\r\n", "*1\r\n$99999999999\r\n",
  };
  for (const char* b : bad) {
    RespParser p;
    auto r = parse_one(p, b);
    if (r.st != ParseStatus::Error) {
      ++t::failures();
      std::fprintf(stderr, "  FAIL: expected error for %s\n", b);
    }
  }
}

TEST(resp_limits) {
  ProtocolLimits l;
  l.max_bulk_bytes = 10;
  RespParser p(l);
  CHECK(parse_one(p, "*1\r\n$11\r\n").st == ParseStatus::Error);
  ProtocolLimits l2;
  l2.max_inline_bytes = 8;
  RespParser p2(l2);
  CHECK(parse_one(p2, "AAAAAAAAAAAAAAAA").st == ParseStatus::Error);  // no newline, already too long
}

TEST(resp_empty_array_is_skipped) {
  RespParser p;
  std::string in = "*0\r\n*1\r\n$4\r\nPING\r\n";
  std::string_view v(in);
  std::vector<std::string> a;
  CHECK(p.next(v, a) == ParseStatus::Ok);
  CHECK_EQ(a[0], "PING");
}

TEST(resp_writers) {
  std::string o;
  append_simple(o, "OK");
  append_error(o, "ERR x");
  append_int(o, -5);
  append_bulk(o, "ab");
  append_null(o);
  CHECK_EQ(o, "+OK\r\n-ERR x\r\n:-5\r\n$2\r\nab\r\n$-1\r\n");
  std::string c;
  append_command(c, {"SET", "k", "v"});
  CHECK_EQ(c, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
}
