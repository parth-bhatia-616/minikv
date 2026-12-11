#include <atomic>

#include "commands.hpp"
#include "test.hpp"

using namespace minikv;

namespace {
struct Rig {
  std::atomic<int64_t> now{5000000};
  Store store{4, [this] { return now.load(); }};
  Stats stats;
  Commands cmds{store, stats};
  std::string run(std::vector<std::string> argv) {
    std::string out;
    cmds.execute(argv, out);
    return out;
  }
};
}  // namespace

TEST(cmd_basic) {
  Rig r;
  CHECK_EQ(r.run({"PING"}), "+PONG\r\n");
  CHECK_EQ(r.run({"ping", "hey"}), "$3\r\nhey\r\n");
  CHECK_EQ(r.run({"ECHO", "x"}), "$1\r\nx\r\n");
  CHECK_EQ(r.run({"SET", "a", "1"}), "+OK\r\n");
  CHECK_EQ(r.run({"get", "a"}), "$1\r\n1\r\n");
  CHECK_EQ(r.run({"GET", "zz"}), "$-1\r\n");
  CHECK_EQ(r.run({"EXISTS", "a", "zz", "a"}), ":2\r\n");
  CHECK_EQ(r.run({"DEL", "a", "zz"}), ":1\r\n");
}

TEST(cmd_errors) {
  Rig r;
  CHECK_EQ(r.run({"NOPE"}), "-ERR unknown command 'NOPE'\r\n");
  CHECK_EQ(r.run({"GET"}), "-ERR wrong number of arguments for 'get' command\r\n");
  CHECK_EQ(r.run({"GET", "a", "b"}), "-ERR wrong number of arguments for 'get' command\r\n");
  CHECK_EQ(r.run({"SET", "a"}), "-ERR wrong number of arguments for 'set' command\r\n");
  CHECK_EQ(r.run({"MSET", "a", "1", "b"}), "-ERR wrong number of arguments for 'mset' command\r\n");
  CHECK_EQ(r.run({"PING", "a", "b"}), "-ERR wrong number of arguments for 'ping' command\r\n");
}

TEST(cmd_set_options) {
  Rig r;
  CHECK_EQ(r.run({"SET", "k", "v", "NX"}), "+OK\r\n");
  CHECK_EQ(r.run({"SET", "k", "w", "NX"}), "$-1\r\n");
  CHECK_EQ(r.run({"SET", "k", "w", "XX", "EX", "10"}), "+OK\r\n");
  CHECK_EQ(r.run({"TTL", "k"}), ":10\r\n");
  CHECK_EQ(r.run({"PTTL", "k"}), ":10000\r\n");
  CHECK_EQ(r.run({"SET", "k", "x", "KEEPTTL"}), "+OK\r\n");
  CHECK_EQ(r.run({"PTTL", "k"}), ":10000\r\n");
  CHECK_EQ(r.run({"SET", "k", "x"}), "+OK\r\n");
  CHECK_EQ(r.run({"TTL", "k"}), ":-1\r\n");
  CHECK_EQ(r.run({"SET", "k", "x", "px", "1500"}), "+OK\r\n");
  CHECK_EQ(r.run({"TTL", "k"}), ":2\r\n");  // 1.5s rounds up
  CHECK_EQ(r.run({"SET", "z", "x", "XX"}), "$-1\r\n");
  r.now += 2000;
  CHECK_EQ(r.run({"GET", "k"}), "$-1\r\n");
}

TEST(cmd_set_option_errors) {
  Rig r;
  CHECK_EQ(r.run({"SET", "k", "v", "NX", "XX"}), "-ERR syntax error\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "EX"}), "-ERR syntax error\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "EX", "abc"}), "-ERR value is not an integer or out of range\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "EX", "0"}), "-ERR invalid expire time in 'set' command\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "EX", "-5"}), "-ERR invalid expire time in 'set' command\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "EX", "9223372036854775807"}), "-ERR invalid expire time in 'set' command\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "EX", "1", "PX", "1"}), "-ERR syntax error\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "EX", "1", "KEEPTTL"}), "-ERR syntax error\r\n");
  CHECK_EQ(r.run({"SET", "k", "v", "BOGUS"}), "-ERR syntax error\r\n");
  CHECK_EQ(r.run({"GET", "k"}), "$-1\r\n");  // nothing was stored by the failed commands
}

TEST(cmd_set_absolute_past_time_deletes) {
  Rig r;
  r.run({"SET", "k", "v"});
  CHECK_EQ(r.run({"SET", "k", "v2", "PXAT", "1"}), "+OK\r\n");
  CHECK_EQ(r.run({"EXISTS", "k"}), ":0\r\n");
}

TEST(cmd_incr_family) {
  Rig r;
  CHECK_EQ(r.run({"INCR", "n"}), ":1\r\n");
  CHECK_EQ(r.run({"INCRBY", "n", "10"}), ":11\r\n");
  CHECK_EQ(r.run({"DECR", "n"}), ":10\r\n");
  CHECK_EQ(r.run({"DECRBY", "n", "20"}), ":-10\r\n");
  CHECK_EQ(r.run({"INCRBY", "n", "x"}), "-ERR value is not an integer or out of range\r\n");
  r.run({"SET", "s", "abc"});
  CHECK_EQ(r.run({"INCR", "s"}), "-ERR value is not an integer or out of range\r\n");
  r.run({"SET", "m", "9223372036854775807"});
  CHECK_EQ(r.run({"INCR", "m"}), "-ERR increment or decrement would overflow\r\n");
  CHECK_EQ(r.run({"DECRBY", "n", "-9223372036854775808"}), "-ERR value is not an integer or out of range\r\n");
}

TEST(cmd_mset_mget_append_strlen) {
  Rig r;
  CHECK_EQ(r.run({"MSET", "a", "1", "b", "2"}), "+OK\r\n");
  CHECK_EQ(r.run({"MGET", "a", "zz", "b"}), "*3\r\n$1\r\n1\r\n$-1\r\n$1\r\n2\r\n");
  CHECK_EQ(r.run({"APPEND", "a", "xyz"}), ":4\r\n");
  CHECK_EQ(r.run({"STRLEN", "a"}), ":4\r\n");
  CHECK_EQ(r.run({"STRLEN", "none"}), ":0\r\n");
}

TEST(cmd_expire_family) {
  Rig r;
  CHECK_EQ(r.run({"EXPIRE", "k", "10"}), ":0\r\n");
  r.run({"SET", "k", "v"});
  CHECK_EQ(r.run({"EXPIRE", "k", "10"}), ":1\r\n");
  CHECK_EQ(r.run({"TTL", "k"}), ":10\r\n");
  CHECK_EQ(r.run({"PERSIST", "k"}), ":1\r\n");
  CHECK_EQ(r.run({"PERSIST", "k"}), ":0\r\n");
  CHECK_EQ(r.run({"PEXPIRE", "k", "250"}), ":1\r\n");
  CHECK_EQ(r.run({"PTTL", "k"}), ":250\r\n");
  CHECK_EQ(r.run({"PEXPIREAT", "k", std::to_string(r.now.load() + 90)}), ":1\r\n");
  CHECK_EQ(r.run({"PTTL", "k"}), ":90\r\n");
  CHECK_EQ(r.run({"EXPIRE", "k", "0"}), ":1\r\n");  // non-positive: deletes
  CHECK_EQ(r.run({"TTL", "k"}), ":-2\r\n");
  r.run({"SET", "k", "v"});
  CHECK_EQ(r.run({"EXPIRE", "k", "9223372036854775807"}),
           "-ERR invalid expire time in 'expire' command\r\n");
}

TEST(cmd_keys_dbsize_flush) {
  Rig r;
  r.run({"MSET", "user:2", "b", "user:1", "a", "x", "c"});
  CHECK_EQ(r.run({"KEYS", "user:*"}), "*2\r\n$6\r\nuser:1\r\n$6\r\nuser:2\r\n");
  CHECK_EQ(r.run({"DBSIZE"}), ":3\r\n");
  CHECK_EQ(r.run({"FLUSHALL"}), "+OK\r\n");
  CHECK_EQ(r.run({"DBSIZE"}), ":0\r\n");
}

TEST(cmd_quit_closes) {
  Rig r;
  std::string out;
  CHECK(!r.cmds.execute({"quit"}, out));
  CHECK_EQ(out, "+OK\r\n");
}

TEST(cmd_info_and_rewrite_without_aof) {
  Rig r;
  std::string info = r.run({"INFO"});
  CHECK(info.find("total_commands_processed:") != std::string::npos);
  CHECK(info.find("keys:0") != std::string::npos);
  CHECK_EQ(r.run({"REWRITEAOF"}), "-ERR append-only file is not enabled\r\n");
}

TEST(cmd_trusted_callers_skip_auth_and_limits) {
  // No Session (AOF replay, internal use) must behave exactly as before even with a policy set.
  Rig r;
  Policy p;
  p.password = "pw";
  p.disabled = {"SET"};
  p.max_keys = 1;
  r.cmds.set_policy(p);
  CHECK_EQ(r.run({"SET", "a", "1"}), "+OK\r\n");
  CHECK_EQ(r.run({"SET", "b", "1"}), "+OK\r\n");
}
