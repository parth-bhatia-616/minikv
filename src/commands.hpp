#pragma once
// Command table and execution. Pure logic: no sockets, so it is easy to test.
#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "store.hpp"

namespace minikv {

struct Stats {
  std::atomic<uint64_t> total_commands{0};
  std::atomic<uint64_t> total_connections{0};
  std::atomic<int64_t> connected_clients{0};
  std::atomic<uint64_t> rejected_connections{0};
  int64_t start_ms = Store::system_now_ms();
};

struct CommandHooks {
  /// Compact the append-only file. Returns false and fills `err` on failure.
  std::function<bool(std::string& err)> rewrite_aof;
  /// Extra lines for INFO ("aof_enabled:1\r\n" ...).
  std::function<std::string()> aof_info;
};

/// Per-connection state. Passing no session means a trusted caller (AOF replay, tests):
/// no authentication and no limits are applied.
struct Session {
  bool authed = false;
  int auth_failures = 0;
};

/// Hardening for a server that is reachable by strangers.
struct Policy {
  std::string password;                       // empty = no authentication
  std::unordered_set<std::string> disabled;   // upper-case command names answered as unknown
  size_t max_keys = 0;                        // 0 = unlimited; new keys beyond this get an OOM error
};

class Commands {
 public:
  Commands(Store& store, Stats& stats, CommandHooks hooks = {});

  /// Run one command, appending the RESP reply to `out`.
  /// Returns false when the connection should be closed after the reply (QUIT).
  bool execute(const std::vector<std::string>& argv, std::string& out, Session* session = nullptr);

  void set_policy(Policy p) { policy_ = std::move(p); }

 private:
  using Handler = void (Commands::*)(const std::vector<std::string>&, std::string&);
  struct Spec {
    int arity;  // >0 exact, <0 minimum (-n means at least n, counting the name)
    Handler fn;
  };

  void cmd_ping(const std::vector<std::string>&, std::string&);
  void cmd_echo(const std::vector<std::string>&, std::string&);
  void cmd_set(const std::vector<std::string>&, std::string&);
  void cmd_get(const std::vector<std::string>&, std::string&);
  void cmd_del(const std::vector<std::string>&, std::string&);
  void cmd_exists(const std::vector<std::string>&, std::string&);
  void cmd_mset(const std::vector<std::string>&, std::string&);
  void cmd_mget(const std::vector<std::string>&, std::string&);
  void cmd_incr(const std::vector<std::string>&, std::string&);
  void cmd_decr(const std::vector<std::string>&, std::string&);
  void cmd_incrby(const std::vector<std::string>&, std::string&);
  void cmd_decrby(const std::vector<std::string>&, std::string&);
  void cmd_append(const std::vector<std::string>&, std::string&);
  void cmd_strlen(const std::vector<std::string>&, std::string&);
  void cmd_expire(const std::vector<std::string>&, std::string&);
  void cmd_pexpire(const std::vector<std::string>&, std::string&);
  void cmd_pexpireat(const std::vector<std::string>&, std::string&);
  void cmd_ttl(const std::vector<std::string>&, std::string&);
  void cmd_pttl(const std::vector<std::string>&, std::string&);
  void cmd_persist(const std::vector<std::string>&, std::string&);
  void cmd_keys(const std::vector<std::string>&, std::string&);
  void cmd_dbsize(const std::vector<std::string>&, std::string&);
  void cmd_flushall(const std::vector<std::string>&, std::string&);
  void cmd_info(const std::vector<std::string>&, std::string&);
  void cmd_rewriteaof(const std::vector<std::string>&, std::string&);

  void incr_common(const std::string& key, int64_t delta, std::string& out);
  void expire_common(const std::vector<std::string>& a, std::string& out, int64_t unit_ms, bool absolute);

  Store& store_;
  Stats& stats_;
  CommandHooks hooks_;
  Policy policy_;
  std::unordered_map<std::string, Spec> table_;
};

}  // namespace minikv
