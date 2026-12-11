#include "commands.hpp"

#include <algorithm>
#include <cctype>

#include "resp.hpp"

namespace minikv {
namespace {

constexpr const char* kNotInt = "ERR value is not an integer or out of range";
constexpr const char* kSyntax = "ERR syntax error";

std::string upper(std::string s) {
  for (auto& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  return s;
}

std::string lower(std::string s) {
  for (auto& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

// base + n*unit, or false on int64 overflow.
bool add_scaled(int64_t base, int64_t n, int64_t unit, int64_t& out) {
  int64_t scaled = 0;
  return !__builtin_mul_overflow(n, unit, &scaled) && !__builtin_add_overflow(base, scaled, &out);
}

// Compares without leaking, through timing, how many leading bytes matched.
bool constant_time_equal(const std::string& a, const std::string& b) {
  unsigned char diff = static_cast<unsigned char>(a.size() != b.size());
  const size_t n = std::max(a.size(), b.size());
  for (size_t i = 0; i < n; ++i) {
    const unsigned char x = i < a.size() ? static_cast<unsigned char>(a[i]) : 0;
    const unsigned char y = i < b.size() ? static_cast<unsigned char>(b[i]) : 0;
    diff |= static_cast<unsigned char>(x ^ y);
  }
  return diff == 0;
}

constexpr int kMaxAuthFailures = 3;

bool is_key_creating(const std::string& name) {
  return name == "SET" || name == "MSET" || name == "APPEND" || name == "INCR" || name == "DECR" ||
         name == "INCRBY" || name == "DECRBY";
}

}  // namespace

Commands::Commands(Store& store, Stats& stats, CommandHooks hooks)
    : store_(store), stats_(stats), hooks_(std::move(hooks)) {
  table_ = {
      {"PING", {-1, &Commands::cmd_ping}},
      {"ECHO", {2, &Commands::cmd_echo}},
      {"SET", {-3, &Commands::cmd_set}},
      {"GET", {2, &Commands::cmd_get}},
      {"DEL", {-2, &Commands::cmd_del}},
      {"EXISTS", {-2, &Commands::cmd_exists}},
      {"MSET", {-3, &Commands::cmd_mset}},
      {"MGET", {-2, &Commands::cmd_mget}},
      {"INCR", {2, &Commands::cmd_incr}},
      {"DECR", {2, &Commands::cmd_decr}},
      {"INCRBY", {3, &Commands::cmd_incrby}},
      {"DECRBY", {3, &Commands::cmd_decrby}},
      {"APPEND", {3, &Commands::cmd_append}},
      {"STRLEN", {2, &Commands::cmd_strlen}},
      {"EXPIRE", {3, &Commands::cmd_expire}},
      {"PEXPIRE", {3, &Commands::cmd_pexpire}},
      {"PEXPIREAT", {3, &Commands::cmd_pexpireat}},
      {"TTL", {2, &Commands::cmd_ttl}},
      {"PTTL", {2, &Commands::cmd_pttl}},
      {"PERSIST", {2, &Commands::cmd_persist}},
      {"KEYS", {2, &Commands::cmd_keys}},
      {"DBSIZE", {1, &Commands::cmd_dbsize}},
      {"FLUSHALL", {1, &Commands::cmd_flushall}},
      {"INFO", {-1, &Commands::cmd_info}},
      {"REWRITEAOF", {1, &Commands::cmd_rewriteaof}},
  };
}

bool Commands::execute(const std::vector<std::string>& argv, std::string& out, Session* session) {
  stats_.total_commands.fetch_add(1, std::memory_order_relaxed);
  if (argv.empty()) return true;
  const std::string name = upper(argv[0]);
  if (name == "QUIT") {
    append_simple(out, "OK");
    return false;
  }
  if (session && name == "AUTH") {
    if (argv.size() != 2) {
      append_error(out, "ERR wrong number of arguments for 'auth' command");
      return true;
    }
    if (policy_.password.empty()) {
      append_error(out, "ERR AUTH <password> called without any password configured");
      return true;
    }
    if (constant_time_equal(argv[1], policy_.password)) {
      session->authed = true;
      session->auth_failures = 0;
      append_simple(out, "OK");
      return true;
    }
    append_error(out, "WRONGPASS invalid password");
    return ++session->auth_failures < kMaxAuthFailures;  // hang up after repeated guesses
  }
  if (session && !policy_.password.empty() && !session->authed) {
    append_error(out, "NOAUTH Authentication required.");
    return true;
  }
  auto it = table_.find(name);
  if (it != table_.end() && session && policy_.disabled.count(name)) it = table_.end();
  if (it == table_.end()) {
    std::string shown = argv[0].substr(0, 64);
    append_error(out, "ERR unknown command '" + shown + "'");
    return true;
  }
  const Spec& sp = it->second;
  const int n = static_cast<int>(std::min<size_t>(argv.size(), 1u << 30));
  if ((sp.arity > 0 && n != sp.arity) || (sp.arity < 0 && n < -sp.arity)) {
    append_error(out, "ERR wrong number of arguments for '" + lower(name) + "' command");
    return true;
  }
  if (session && policy_.max_keys > 0 && is_key_creating(name)) {
    // MSET can add many keys at once; for the rest, only a brand-new key counts.
    const size_t incoming = (name == "MSET") ? argv.size() / 2 : (store_.exists(argv[1]) ? 0 : 1);
    if (incoming > 0 && store_.dbsize() + incoming > policy_.max_keys) {
      append_error(out, "OOM command not allowed: the key limit has been reached");
      return true;
    }
  }
  (this->*sp.fn)(argv, out);
  return true;
}

void Commands::cmd_ping(const std::vector<std::string>& a, std::string& out) {
  if (a.size() > 2) return append_error(out, "ERR wrong number of arguments for 'ping' command");
  if (a.size() == 2) return append_bulk(out, a[1]);
  append_simple(out, "PONG");
}

void Commands::cmd_echo(const std::vector<std::string>& a, std::string& out) { append_bulk(out, a[1]); }

void Commands::cmd_set(const std::vector<std::string>& a, std::string& out) {
  SetOptions opt;
  bool have_expire = false;
  for (size_t i = 3; i < a.size(); ++i) {
    const std::string o = upper(a[i]);
    if (o == "NX") {
      if (opt.xx) return append_error(out, kSyntax);
      opt.nx = true;
    } else if (o == "XX") {
      if (opt.nx) return append_error(out, kSyntax);
      opt.xx = true;
    } else if (o == "KEEPTTL") {
      if (have_expire) return append_error(out, kSyntax);
      opt.keep_ttl = true;
    } else if (o == "EX" || o == "PX" || o == "EXAT" || o == "PXAT") {
      if (have_expire || opt.keep_ttl || i + 1 >= a.size()) return append_error(out, kSyntax);
      int64_t n = 0;
      if (!parse_int64(a[++i], n)) return append_error(out, kNotInt);
      const int64_t unit = (o == "EX" || o == "EXAT") ? 1000 : 1;
      const bool absolute = (o == "EXAT" || o == "PXAT");
      int64_t at = 0;
      if (n <= 0 || !add_scaled(absolute ? 0 : store_.now_ms(), n, unit, at)) {
        return append_error(out, "ERR invalid expire time in 'set' command");
      }
      opt.expire_at_ms = at;
      have_expire = true;
    } else {
      return append_error(out, kSyntax);
    }
  }
  if (have_expire && opt.expire_at_ms <= store_.now_ms()) {
    // An absolute time in the past: the key would be born expired. Treat as a delete.
    if (opt.nx && store_.exists(a[1])) return append_null(out);
    if (opt.xx && !store_.exists(a[1])) return append_null(out);
    store_.del(a[1]);
    return append_simple(out, "OK");
  }
  if (store_.set(a[1], a[2], opt)) {
    append_simple(out, "OK");
  } else {
    append_null(out);
  }
}

void Commands::cmd_get(const std::vector<std::string>& a, std::string& out) {
  auto v = store_.get(a[1]);
  if (v) {
    append_bulk(out, *v);
  } else {
    append_null(out);
  }
}

void Commands::cmd_del(const std::vector<std::string>& a, std::string& out) {
  long long n = 0;
  for (size_t i = 1; i < a.size(); ++i) n += store_.del(a[i]) ? 1 : 0;
  append_int(out, n);
}

void Commands::cmd_exists(const std::vector<std::string>& a, std::string& out) {
  long long n = 0;
  for (size_t i = 1; i < a.size(); ++i) n += store_.exists(a[i]) ? 1 : 0;
  append_int(out, n);
}

void Commands::cmd_mset(const std::vector<std::string>& a, std::string& out) {
  if (a.size() % 2 != 1) return append_error(out, "ERR wrong number of arguments for 'mset' command");
  for (size_t i = 1; i < a.size(); i += 2) store_.set(a[i], a[i + 1]);
  append_simple(out, "OK");
}

void Commands::cmd_mget(const std::vector<std::string>& a, std::string& out) {
  append_array_header(out, a.size() - 1);
  for (size_t i = 1; i < a.size(); ++i) {
    auto v = store_.get(a[i]);
    if (v) {
      append_bulk(out, *v);
    } else {
      append_null(out);
    }
  }
}

void Commands::incr_common(const std::string& key, int64_t delta, std::string& out) {
  int64_t r = 0;
  switch (store_.incr_by(key, delta, r)) {
    case IncrStatus::Ok: return append_int(out, r);
    case IncrStatus::NotInteger: return append_error(out, kNotInt);
    case IncrStatus::Overflow: return append_error(out, "ERR increment or decrement would overflow");
  }
}

void Commands::cmd_incr(const std::vector<std::string>& a, std::string& out) { incr_common(a[1], 1, out); }
void Commands::cmd_decr(const std::vector<std::string>& a, std::string& out) { incr_common(a[1], -1, out); }

void Commands::cmd_incrby(const std::vector<std::string>& a, std::string& out) {
  int64_t d = 0;
  if (!parse_int64(a[2], d)) return append_error(out, kNotInt);
  incr_common(a[1], d, out);
}

void Commands::cmd_decrby(const std::vector<std::string>& a, std::string& out) {
  int64_t d = 0;
  if (!parse_int64(a[2], d) || d == INT64_MIN) return append_error(out, kNotInt);
  incr_common(a[1], -d, out);
}

void Commands::cmd_append(const std::vector<std::string>& a, std::string& out) {
  append_int(out, static_cast<long long>(store_.append(a[1], a[2])));
}

void Commands::cmd_strlen(const std::vector<std::string>& a, std::string& out) {
  auto n = store_.strlen(a[1]);
  append_int(out, n ? static_cast<long long>(*n) : 0);
}

void Commands::expire_common(const std::vector<std::string>& a, std::string& out, int64_t unit_ms, bool absolute) {
  int64_t n = 0;
  if (!parse_int64(a[2], n)) return append_error(out, kNotInt);
  int64_t at = 0;
  if (!add_scaled(absolute ? 0 : store_.now_ms(), n, unit_ms, at)) {
    return append_error(out, "ERR invalid expire time in '" + lower(a[0]) + "' command");
  }
  append_int(out, store_.expire_at(a[1], at) ? 1 : 0);
}

void Commands::cmd_expire(const std::vector<std::string>& a, std::string& out) { expire_common(a, out, 1000, false); }
void Commands::cmd_pexpire(const std::vector<std::string>& a, std::string& out) { expire_common(a, out, 1, false); }
void Commands::cmd_pexpireat(const std::vector<std::string>& a, std::string& out) { expire_common(a, out, 1, true); }

void Commands::cmd_ttl(const std::vector<std::string>& a, std::string& out) {
  const int64_t ms = store_.ttl_ms(a[1]);
  // Round up so a key with 1ms left reports 1, not 0 (0 would mean "expired").
  append_int(out, ms >= 0 ? (ms + 999) / 1000 : ms);
}

void Commands::cmd_pttl(const std::vector<std::string>& a, std::string& out) { append_int(out, store_.ttl_ms(a[1])); }

void Commands::cmd_persist(const std::vector<std::string>& a, std::string& out) {
  append_int(out, store_.persist(a[1]) ? 1 : 0);
}

void Commands::cmd_keys(const std::vector<std::string>& a, std::string& out) {
  auto ks = store_.keys(a[1]);
  std::sort(ks.begin(), ks.end());
  append_array_header(out, ks.size());
  for (const auto& k : ks) append_bulk(out, k);
}

void Commands::cmd_dbsize(const std::vector<std::string>&, std::string& out) {
  append_int(out, static_cast<long long>(store_.dbsize()));
}

void Commands::cmd_flushall(const std::vector<std::string>&, std::string& out) {
  store_.flush();
  append_simple(out, "OK");
}

void Commands::cmd_info(const std::vector<std::string>&, std::string& out) {
  std::string s;
  const int64_t up = (Store::system_now_ms() - stats_.start_ms) / 1000;
  s += "# Server\r\nminikv_version:0.1.0\r\nuptime_in_seconds:" + std::to_string(up) + "\r\n";
  s += "# Clients\r\nconnected_clients:" + std::to_string(stats_.connected_clients.load()) + "\r\n";
  s += "rejected_connections:" + std::to_string(stats_.rejected_connections.load()) + "\r\n";
  s += "# Stats\r\ntotal_connections_received:" + std::to_string(stats_.total_connections.load()) + "\r\n";
  s += "total_commands_processed:" + std::to_string(stats_.total_commands.load()) + "\r\n";
  s += "expired_keys:" + std::to_string(store_.expired_total()) + "\r\n";
  s += "# Keyspace\r\nkeys:" + std::to_string(store_.dbsize()) + "\r\n";
  if (hooks_.aof_info) s += "# Persistence\r\n" + hooks_.aof_info();
  append_bulk(out, s);
}

void Commands::cmd_rewriteaof(const std::vector<std::string>&, std::string& out) {
  if (!hooks_.rewrite_aof) return append_error(out, "ERR append-only file is not enabled");
  std::string err;
  if (hooks_.rewrite_aof(err)) {
    append_simple(out, "OK");
  } else {
    append_error(out, "ERR " + err);
  }
}

}  // namespace minikv
