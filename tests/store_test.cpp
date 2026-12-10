#include <atomic>
#include <thread>

#include "store.hpp"
#include "test.hpp"

using namespace minikv;

namespace {
struct Fake {
  std::atomic<int64_t> now{1000000};
  Store::Clock clock() {
    return [this] { return now.load(); };
  }
};
}  // namespace

TEST(store_set_get_del) {
  Store s(4);
  CHECK(!s.get("a"));
  CHECK(s.set("a", "1"));
  CHECK_EQ(*s.get("a"), "1");
  CHECK(s.set("a", "2"));
  CHECK_EQ(*s.get("a"), "2");
  CHECK(s.del("a"));
  CHECK(!s.del("a"));
  CHECK(!s.exists("a"));
}

TEST(store_nx_xx) {
  Store s;
  SetOptions nx;
  nx.nx = true;
  SetOptions xx;
  xx.xx = true;
  CHECK(!s.set("k", "v", xx));
  CHECK(s.set("k", "1", nx));
  CHECK(!s.set("k", "2", nx));
  CHECK(s.set("k", "3", xx));
  CHECK_EQ(*s.get("k"), "3");
}

TEST(store_ttl_expires_lazily) {
  Fake f;
  Store s(4, f.clock());
  SetOptions o;
  o.expire_at_ms = f.now + 500;
  s.set("k", "v", o);
  CHECK_EQ(s.ttl_ms("k"), 500);
  f.now += 499;
  CHECK(s.exists("k"));
  f.now += 1;
  CHECK(!s.exists("k"));
  CHECK_EQ(s.ttl_ms("k"), -2);
  CHECK_EQ(s.dbsize(), 0u);
}

TEST(store_overwrite_clears_ttl_keepttl_keeps) {
  Fake f;
  Store s(4, f.clock());
  SetOptions o;
  o.expire_at_ms = f.now + 1000;
  s.set("k", "v", o);
  SetOptions keep;
  keep.keep_ttl = true;
  s.set("k", "v2", keep);
  CHECK_EQ(s.ttl_ms("k"), 1000);
  s.set("k", "v3");
  CHECK_EQ(s.ttl_ms("k"), -1);
}

TEST(store_expire_persist) {
  Fake f;
  Store s(4, f.clock());
  CHECK(!s.expire_at("nope", f.now + 10));
  s.set("k", "v");
  CHECK(!s.persist("k"));
  CHECK(s.expire_at("k", f.now + 10));
  CHECK_EQ(s.ttl_ms("k"), 10);
  CHECK(s.persist("k"));
  CHECK_EQ(s.ttl_ms("k"), -1);
  CHECK(s.expire_at("k", f.now - 1));  // in the past: deletes
  CHECK(!s.exists("k"));
}

TEST(store_expire_sweep_removes_without_access) {
  Fake f;
  Store s(4, f.clock());
  for (int i = 0; i < 100; ++i) {
    SetOptions o;
    o.expire_at_ms = f.now + 10 + i;
    s.set("k" + std::to_string(i), "v", o);
  }
  s.set("keep", "v");
  f.now += 60;
  size_t n = s.expire_sweep();
  CHECK_EQ(n, 51u);  // k0..k50 have expire <= now
  f.now += 1000;
  CHECK_EQ(s.expire_sweep(), 49u);
  CHECK_EQ(s.dbsize(), 1u);
}

TEST(store_sweep_respects_cap) {
  Fake f;
  Store s(1, f.clock());
  for (int i = 0; i < 50; ++i) {
    SetOptions o;
    o.expire_at_ms = f.now + 1;
    s.set("k" + std::to_string(i), "v", o);
  }
  f.now += 10;
  CHECK_EQ(s.expire_sweep(20), 20u);
  CHECK_EQ(s.expire_sweep(20), 20u);
  CHECK_EQ(s.expire_sweep(20), 10u);
}

TEST(store_incr) {
  Store s;
  int64_t r = 0;
  CHECK(s.incr_by("n", 5, r) == IncrStatus::Ok);
  CHECK_EQ(r, 5);
  CHECK(s.incr_by("n", -7, r) == IncrStatus::Ok);
  CHECK_EQ(r, -2);
  s.set("s", "abc");
  CHECK(s.incr_by("s", 1, r) == IncrStatus::NotInteger);
  s.set("max", "9223372036854775807");
  CHECK(s.incr_by("max", 1, r) == IncrStatus::Overflow);
  CHECK_EQ(*s.get("max"), "9223372036854775807");
  s.set("min", "-9223372036854775808");
  CHECK(s.incr_by("min", -1, r) == IncrStatus::Overflow);
}

TEST(store_incr_preserves_ttl) {
  Fake f;
  Store s(2, f.clock());
  SetOptions o;
  o.expire_at_ms = f.now + 777;
  s.set("n", "1", o);
  int64_t r;
  s.incr_by("n", 1, r);
  CHECK_EQ(s.ttl_ms("n"), 777);
}

TEST(store_append_strlen) {
  Store s;
  CHECK_EQ(s.append("k", "ab"), 2u);
  CHECK_EQ(s.append("k", "cde"), 5u);
  CHECK_EQ(*s.strlen("k"), 5u);
  CHECK(!s.strlen("zzz"));
}

TEST(store_keys_glob_and_flush) {
  Store s;
  for (auto k : {"user:1", "user:2", "order:1", "u"}) s.set(k, "v");
  auto ks = s.keys("user:*");
  CHECK_EQ(ks.size(), 2u);
  CHECK_EQ(s.keys("*").size(), 4u);
  s.flush();
  CHECK_EQ(s.dbsize(), 0u);
}

TEST(glob_cases) {
  CHECK(glob_match("*", ""));
  CHECK(glob_match("h?llo", "hello"));
  CHECK(!glob_match("h?llo", "hllo"));
  CHECK(glob_match("h*llo", "heeeello"));
  CHECK(glob_match("h[ae]llo", "hallo"));
  CHECK(!glob_match("h[^e]llo", "hello"));
  CHECK(glob_match("h[a-b]llo", "hbllo"));
  CHECK(glob_match("a\\*b", "a*b"));
  CHECK(!glob_match("a\\*b", "axb"));
  CHECK(glob_match("*a*b*c*", "xxaxxbxxcxx"));
  CHECK(!glob_match("abc", "abcd"));
  CHECK(glob_match("abc*", "abc"));
  // Must not take exponential time.
  std::string text(2000, 'a');
  CHECK(!glob_match(std::string(30, '*') + "b", text));
}

TEST(parse_int64_strict) {
  int64_t v;
  CHECK(parse_int64("0", v) && v == 0);
  CHECK(parse_int64("-12", v) && v == -12);
  CHECK(parse_int64("9223372036854775807", v));
  CHECK(!parse_int64("9223372036854775808", v));
  CHECK(!parse_int64("", v));
  CHECK(!parse_int64("+1", v));
  CHECK(!parse_int64("01", v));
  CHECK(!parse_int64("-0", v));
  CHECK(!parse_int64("1 ", v));
  CHECK(!parse_int64("1.5", v));
  CHECK(!parse_int64("-", v));
}

TEST(store_journal_order_matches_state) {
  // Replaying what the sink saw must reproduce the final state.
  std::mutex mu;
  std::vector<Argv> log;
  Store s(8);
  s.set_sink([&](size_t, const Argv& a) {
    std::lock_guard lk(mu);
    log.push_back(a);
  });
  s.set("a", "1");
  int64_t r;
  s.incr_by("a", 4, r);
  s.append("b", "x");
  s.expire_at("a", s.now_ms() + 100000);
  s.del("b");
  s.persist("a");
  CHECK_EQ(log.size(), 6u);
  CHECK_EQ(log[0][0], "SET");
  CHECK_EQ(log[1][2], "5");
  CHECK_EQ(log[3][0], "PEXPIREAT");
  CHECK_EQ(log[4][0], "DEL");
  CHECK_EQ(log[5][0], "PERSIST");
}

TEST(store_concurrent_incr_is_atomic) {
  Store s;
  std::vector<std::thread> th;
  for (int i = 0; i < 8; ++i) {
    th.emplace_back([&] {
      int64_t r;
      for (int j = 0; j < 5000; ++j) s.incr_by("c", 1, r);
    });
  }
  for (auto& x : th) x.join();
  CHECK_EQ(*s.get("c"), "40000");
}
