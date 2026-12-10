#pragma once
// Sharded in-memory string store with per-key TTL.
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace minikv {

struct Entry {
  std::string value;
  int64_t expire_at_ms = -1;  // absolute unix time in ms; -1 = no expiry
};

struct SetOptions {
  int64_t expire_at_ms = -1;
  bool keep_ttl = false;
  bool nx = false;  // only set if the key does not exist
  bool xx = false;  // only set if the key exists
};

enum class IncrStatus { Ok, NotInteger, Overflow };

using Argv = std::vector<std::string>;

/// Keys are hashed to shards; each shard has one mutex. Every mutation is
/// reported to the journal sink *while the shard lock is held*, so the order of
/// records in the append-only file always matches the order of the mutations
/// on any one key.
class Store {
 public:
  using Clock = std::function<int64_t()>;                   // unix ms
  using Sink = std::function<void(size_t shard, const Argv&)>;

  explicit Store(size_t shards = 16, Clock clock = nullptr);
  ~Store();
  Store(const Store&) = delete;
  Store& operator=(const Store&) = delete;

  static int64_t system_now_ms();
  int64_t now_ms() const { return clock_(); }
  size_t shard_count() const { return shards_.size(); }

  /// Install (or clear, with nullptr) the journal sink. Not thread-safe with
  /// concurrent mutations: set it before serving traffic.
  void set_sink(Sink sink) { sink_ = std::move(sink); }

  std::optional<std::string> get(const std::string& key);
  bool exists(const std::string& key);
  /// Returns true if the value was stored (false when NX/XX blocked it).
  bool set(const std::string& key, std::string value, const SetOptions& opt = {});
  bool del(const std::string& key);
  /// Remaining TTL in ms: -2 no such key, -1 no expiry.
  int64_t ttl_ms(const std::string& key);
  /// Set an absolute expiry. A time in the past deletes the key. False if no such key.
  bool expire_at(const std::string& key, int64_t at_ms);
  /// Remove the expiry. True only if the key existed and had one.
  bool persist(const std::string& key);
  IncrStatus incr_by(const std::string& key, int64_t delta, int64_t& result);
  /// Appends and returns the new length.
  size_t append(const std::string& key, const std::string& suffix);
  std::optional<size_t> strlen(const std::string& key);

  std::vector<std::string> keys(const std::string& glob);
  size_t dbsize();
  void flush();

  /// Remove up to `max_per_shard` expired keys from every shard; returns how many.
  size_t expire_sweep(size_t max_per_shard = 1000);
  uint64_t expired_total() const;

  /// Copy one shard's live entries. `while_locked` runs before the shard lock is released.
  void snapshot_shard(size_t i, std::vector<std::pair<std::string, Entry>>& out,
                      const std::function<void()>& while_locked = nullptr);

  /// Load an entry during recovery (no journaling). Past expiry times are dropped.
  void restore(const std::string& key, std::string value, int64_t expire_at_ms);

 private:
  struct Shard {
    std::mutex mu;
    std::unordered_map<std::string, Entry> map;
    std::set<std::pair<int64_t, std::string>> expiries;  // (when, key), soonest first
  };

  size_t shard_of(const std::string& key) const;
  // The helpers below require the shard lock to be held.
  Entry* find_live(Shard& s, const std::string& key, int64_t now);
  void erase_entry(Shard& s, std::unordered_map<std::string, Entry>::iterator it);
  void set_expiry(Shard& s, const std::string& key, Entry& e, int64_t at);
  void put(Shard& s, const std::string& key, std::string value, int64_t expire_at);
  void journal_set(size_t shard, const std::string& key, const Entry& e);
  void journal(size_t shard, Argv argv) {
    if (sink_) sink_(shard, argv);
  }

  Clock clock_;
  Sink sink_;
  std::vector<std::unique_ptr<Shard>> shards_;
  std::atomic<uint64_t> expired_total_{0};
};

/// Redis-style glob: * ? [abc] [^abc] [a-z] and \ escapes. Runs in O(n*m) worst case.
bool glob_match(const std::string& pattern, const std::string& text);

/// Strict base-10 int64 parse: no spaces, no '+', no leading zeros.
bool parse_int64(const std::string& s, int64_t& out);

}  // namespace minikv
