#include <unistd.h>

#include <cstdlib>
#include <fstream>

#include "aof.hpp"
#include "commands.hpp"
#include "resp.hpp"
#include "test.hpp"

using namespace minikv;

namespace {
std::string tmp_path(const char* tag) {
  static int n = 0;
  return "/tmp/minikv_test_" + std::to_string(::getpid()) + "_" + tag + std::to_string(n++) + ".aof";
}
void write_file(const std::string& p, const std::string& d) {
  std::ofstream o(p, std::ios::binary | std::ios::trunc);
  o << d;
}
std::string read_file(const std::string& p) {
  std::ifstream i(p, std::ios::binary);
  return std::string((std::istreambuf_iterator<char>(i)), std::istreambuf_iterator<char>());
}
std::string cmd(const Argv& a) {
  std::string s;
  append_command(s, a);
  return s;
}
}  // namespace

TEST(aof_replay_missing_file_is_ok) {
  auto r = Aof::replay("/tmp/minikv_does_not_exist.aof", [](const Argv&) {});
  CHECK(r.ok);
  CHECK_EQ(r.commands, 0u);
}

TEST(aof_replay_runs_all_commands) {
  auto p = tmp_path("a");
  write_file(p, cmd({"SET", "a", "1"}) + cmd({"DEL", "a"}) + cmd({"SET", "b", "2"}));
  std::vector<Argv> seen;
  auto r = Aof::replay(p, [&](const Argv& a) { seen.push_back(a); });
  CHECK(r.ok);
  CHECK_EQ(seen.size(), 3u);
  CHECK_EQ(seen[2][1], "b");
  CHECK_EQ(r.truncated_bytes, 0u);
  ::unlink(p.c_str());
}

TEST(aof_replay_truncates_torn_tail) {
  auto p = tmp_path("b");
  std::string good = cmd({"SET", "a", "1"}) + cmd({"SET", "b", "2"});
  std::string torn = cmd({"SET", "c", "333333"});
  torn.resize(torn.size() - 4);  // crash in the middle of a write
  write_file(p, good + torn);
  int n = 0;
  auto r = Aof::replay(p, [&](const Argv&) { ++n; });
  CHECK(r.ok);
  CHECK_EQ(n, 2);
  CHECK_EQ(r.truncated_bytes, torn.size());
  CHECK_EQ(read_file(p), good);  // file was cut back to the last complete command
  ::unlink(p.c_str());
}

TEST(aof_replay_rejects_corruption_in_the_middle) {
  auto p = tmp_path("c");
  write_file(p, cmd({"SET", "a", "1"}) + "*2\r\n$3\r\nSET\r\nGARBAGE\r\n" + cmd({"SET", "b", "2"}));
  auto r = Aof::replay(p, [](const Argv&) {});
  CHECK(!r.ok);
  CHECK(r.error.find("corrupt") != std::string::npos);
  ::unlink(p.c_str());
}

TEST(aof_replay_rejects_inline_commands) {
  auto p = tmp_path("d");
  write_file(p, "SET a 1\r\n");
  auto r = Aof::replay(p, [](const Argv&) {});
  CHECK(!r.ok);
  ::unlink(p.c_str());
}

TEST(aof_roundtrip_through_store) {
  auto p = tmp_path("e");
  {
    Store s(4);
    Aof aof(p, FsyncPolicy::No, 4);
    std::string err;
    CHECK(aof.open(err));
    s.set_sink([&](size_t sh, const Argv& a) { aof.append(sh, a); });
    s.set("a", "1");
    s.set("b", "two\r\nlines");
    SetOptions o;
    o.expire_at_ms = s.now_ms() + 60000;
    s.set("c", "ttl", o);
    int64_t r;
    s.incr_by("n", 41, r);
    s.incr_by("n", 1, r);
    s.append("a", "+x");
    s.del("b");
    s.set_sink(nullptr);
  }
  Store s2(4);
  Stats st;
  Commands c(s2, st);
  auto r = Aof::replay(p, [&](const Argv& a) {
    std::string o;
    c.execute(a, o);
  });
  CHECK(r.ok);
  CHECK_EQ(*s2.get("a"), "1+x");
  CHECK(!s2.get("b"));
  CHECK_EQ(*s2.get("n"), "42");
  CHECK_EQ(*s2.get("c"), "ttl");
  CHECK(s2.ttl_ms("c") > 59000);
  ::unlink(p.c_str());
}

TEST(aof_rewrite_compacts_and_preserves_state) {
  auto p = tmp_path("f");
  Store s(4);
  Aof aof(p, FsyncPolicy::No, 4);
  std::string err;
  CHECK(aof.open(err));
  s.set_sink([&](size_t sh, const Argv& a) { aof.append(sh, a); });
  for (int i = 0; i < 2000; ++i) {
    int64_t r;
    s.incr_by("counter", 1, r);
    s.set("k" + std::to_string(i % 10), std::to_string(i));
  }
  const auto before = read_file(p).size();
  CHECK(aof.rewrite(s, err));
  const auto after = read_file(p).size();
  CHECK(after < before / 20);  // 4000 commands collapsed into 11
  // Writes after the rewrite keep landing in the new file.
  s.set("late", "yes");
  s.set_sink(nullptr);
  aof.close();

  Store s2(4);
  Stats st;
  Commands c(s2, st);
  auto r = Aof::replay(p, [&](const Argv& a) {
    std::string o;
    c.execute(a, o);
  });
  CHECK(r.ok);
  CHECK_EQ(r.commands, 12u);
  CHECK_EQ(*s2.get("counter"), "2000");
  CHECK_EQ(*s2.get("k9"), "1999");
  CHECK_EQ(*s2.get("late"), "yes");
  ::unlink(p.c_str());
}

TEST(aof_fsync_policy_parse) {
  FsyncPolicy f;
  CHECK(parse_fsync_policy("always", f) && f == FsyncPolicy::Always);
  CHECK(parse_fsync_policy("everysec", f) && f == FsyncPolicy::EverySec);
  CHECK(parse_fsync_policy("no", f) && f == FsyncPolicy::No);
  CHECK(!parse_fsync_policy("sometimes", f));
}
