#include "store.hpp"

#include <chrono>
#include <charconv>
#include <functional>

namespace minikv {

int64_t Store::system_now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

Store::Store(size_t shards, Clock clock) : clock_(clock ? std::move(clock) : Clock(system_now_ms)) {
  if (shards == 0) shards = 1;
  shards_.reserve(shards);
  for (size_t i = 0; i < shards; ++i) shards_.push_back(std::make_unique<Shard>());
}
Store::~Store() = default;

size_t Store::shard_of(const std::string& key) const {
  return std::hash<std::string>{}(key) % shards_.size();
}

Entry* Store::find_live(Shard& s, const std::string& key, int64_t now) {
  auto it = s.map.find(key);
  if (it == s.map.end()) return nullptr;
  if (it->second.expire_at_ms >= 0 && it->second.expire_at_ms <= now) {
    erase_entry(s, it);
    expired_total_.fetch_add(1, std::memory_order_relaxed);
    return nullptr;
  }
  return &it->second;
}

void Store::erase_entry(Shard& s, std::unordered_map<std::string, Entry>::iterator it) {
  if (it->second.expire_at_ms >= 0) s.expiries.erase({it->second.expire_at_ms, it->first});
  s.map.erase(it);
}

void Store::set_expiry(Shard& s, const std::string& key, Entry& e, int64_t at) {
  if (e.expire_at_ms >= 0) s.expiries.erase({e.expire_at_ms, key});
  e.expire_at_ms = at;
  if (at >= 0) s.expiries.insert({at, key});
}

void Store::put(Shard& s, const std::string& key, std::string value, int64_t expire_at) {
  auto [it, inserted] = s.map.try_emplace(key);
  (void)inserted;
  it->second.value = std::move(value);
  set_expiry(s, key, it->second, expire_at);
}

void Store::journal_set(size_t shard, const std::string& key, const Entry& e) {
  if (!sink_) return;
  Argv a{"SET", key, e.value};
  if (e.expire_at_ms >= 0) {
    a.emplace_back("PXAT");
    a.emplace_back(std::to_string(e.expire_at_ms));
  }
  sink_(shard, a);
}

std::optional<std::string> Store::get(const std::string& key) {
  Shard& s = *shards_[shard_of(key)];
  std::lock_guard lk(s.mu);
  Entry* e = find_live(s, key, now_ms());
  if (!e) return std::nullopt;
  return e->value;
}

bool Store::exists(const std::string& key) {
  Shard& s = *shards_[shard_of(key)];
  std::lock_guard lk(s.mu);
  return find_live(s, key, now_ms()) != nullptr;
}

bool Store::set(const std::string& key, std::string value, const SetOptions& opt) {
  const size_t si = shard_of(key);
  Shard& s = *shards_[si];
  std::lock_guard lk(s.mu);
  Entry* cur = find_live(s, key, now_ms());
  if ((opt.nx && cur) || (opt.xx && !cur)) return false;
  int64_t exp = opt.expire_at_ms;
  if (opt.keep_ttl && cur) exp = cur->expire_at_ms;
  put(s, key, std::move(value), exp);
  journal_set(si, key, s.map.find(key)->second);
  return true;
}

bool Store::del(const std::string& key) {
  const size_t si = shard_of(key);
  Shard& s = *shards_[si];
  std::lock_guard lk(s.mu);
  auto it = s.map.find(key);
  if (it == s.map.end()) return false;
  const bool live = !(it->second.expire_at_ms >= 0 && it->second.expire_at_ms <= now_ms());
  erase_entry(s, it);
  if (!live) {
    expired_total_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  journal(si, {"DEL", key});
  return true;
}

int64_t Store::ttl_ms(const std::string& key) {
  Shard& s = *shards_[shard_of(key)];
  std::lock_guard lk(s.mu);
  const int64_t now = now_ms();
  Entry* e = find_live(s, key, now);
  if (!e) return -2;
  if (e->expire_at_ms < 0) return -1;
  return e->expire_at_ms - now;
}

bool Store::expire_at(const std::string& key, int64_t at_ms) {
  const size_t si = shard_of(key);
  Shard& s = *shards_[si];
  std::lock_guard lk(s.mu);
  const int64_t now = now_ms();
  Entry* e = find_live(s, key, now);
  if (!e) return false;
  if (at_ms <= now) {
    erase_entry(s, s.map.find(key));
    journal(si, {"DEL", key});
    return true;
  }
  set_expiry(s, key, *e, at_ms);
  journal(si, {"PEXPIREAT", key, std::to_string(at_ms)});
  return true;
}

bool Store::persist(const std::string& key) {
  const size_t si = shard_of(key);
  Shard& s = *shards_[si];
  std::lock_guard lk(s.mu);
  Entry* e = find_live(s, key, now_ms());
  if (!e || e->expire_at_ms < 0) return false;
  set_expiry(s, key, *e, -1);
  journal(si, {"PERSIST", key});
  return true;
}

IncrStatus Store::incr_by(const std::string& key, int64_t delta, int64_t& result) {
  const size_t si = shard_of(key);
  Shard& s = *shards_[si];
  std::lock_guard lk(s.mu);
  Entry* e = find_live(s, key, now_ms());
  int64_t cur = 0;
  if (e && !parse_int64(e->value, cur)) return IncrStatus::NotInteger;
  int64_t next = 0;
  if (__builtin_add_overflow(cur, delta, &next)) return IncrStatus::Overflow;
  if (e) {
    e->value = std::to_string(next);
  } else {
    put(s, key, std::to_string(next), -1);
    e = &s.map.find(key)->second;
  }
  result = next;
  journal_set(si, key, *e);
  return IncrStatus::Ok;
}

size_t Store::append(const std::string& key, const std::string& suffix) {
  const size_t si = shard_of(key);
  Shard& s = *shards_[si];
  std::lock_guard lk(s.mu);
  Entry* e = find_live(s, key, now_ms());
  if (e) {
    e->value += suffix;
  } else {
    put(s, key, suffix, -1);
    e = &s.map.find(key)->second;
  }
  journal_set(si, key, *e);
  return e->value.size();
}

std::optional<size_t> Store::strlen(const std::string& key) {
  Shard& s = *shards_[shard_of(key)];
  std::lock_guard lk(s.mu);
  Entry* e = find_live(s, key, now_ms());
  if (!e) return std::nullopt;
  return e->value.size();
}

std::vector<std::string> Store::keys(const std::string& glob) {
  std::vector<std::string> out;
  const bool all = (glob == "*");
  for (auto& sp : shards_) {
    std::lock_guard lk(sp->mu);
    const int64_t now = now_ms();
    for (const auto& [k, e] : sp->map) {
      if (e.expire_at_ms >= 0 && e.expire_at_ms <= now) continue;
      if (all || glob_match(glob, k)) out.push_back(k);
    }
  }
  return out;
}

size_t Store::dbsize() {
  size_t n = 0;
  for (auto& sp : shards_) {
    std::lock_guard lk(sp->mu);
    const int64_t now = now_ms();
    for (const auto& kv : sp->map) {
      if (!(kv.second.expire_at_ms >= 0 && kv.second.expire_at_ms <= now)) ++n;
    }
  }
  return n;
}

void Store::flush() {
  for (size_t i = 0; i < shards_.size(); ++i) {
    Shard& s = *shards_[i];
    std::lock_guard lk(s.mu);
    // One DEL per key rather than a FLUSHALL record: a global record in the log could
    // wipe keys written to *other* shards between this shard's flush and the next one.
    if (sink_) {
      for (const auto& kv : s.map) sink_(i, {"DEL", kv.first});
    }
    s.map.clear();
    s.expiries.clear();
  }
}

size_t Store::expire_sweep(size_t max_per_shard) {
  size_t removed = 0;
  for (auto& sp : shards_) {
    std::lock_guard lk(sp->mu);
    const int64_t now = now_ms();
    size_t n = 0;
    while (n < max_per_shard && !sp->expiries.empty() && sp->expiries.begin()->first <= now) {
      auto it = sp->map.find(sp->expiries.begin()->second);
      if (it != sp->map.end()) sp->map.erase(it);
      sp->expiries.erase(sp->expiries.begin());
      ++n;
    }
    removed += n;
  }
  expired_total_.fetch_add(removed, std::memory_order_relaxed);
  return removed;
}

uint64_t Store::expired_total() const { return expired_total_.load(std::memory_order_relaxed); }

void Store::snapshot_shard(size_t i, std::vector<std::pair<std::string, Entry>>& out,
                           const std::function<void()>& while_locked) {
  Shard& s = *shards_[i];
  std::lock_guard lk(s.mu);
  const int64_t now = now_ms();
  out.clear();
  out.reserve(s.map.size());
  for (const auto& [k, e] : s.map) {
    if (e.expire_at_ms >= 0 && e.expire_at_ms <= now) continue;
    out.emplace_back(k, e);
  }
  if (while_locked) while_locked();
}

void Store::restore(const std::string& key, std::string value, int64_t expire_at_ms) {
  Shard& s = *shards_[shard_of(key)];
  std::lock_guard lk(s.mu);
  if (expire_at_ms >= 0 && expire_at_ms <= now_ms()) return;
  put(s, key, std::move(value), expire_at_ms);
}

bool parse_int64(const std::string& s, int64_t& out) {
  if (s.empty() || s.size() > 20) return false;
  size_t i = (s[0] == '-') ? 1 : 0;
  if (i == s.size()) return false;
  if (s[i] == '0' && s.size() > i + 1) return false;  // leading zero
  if (s[i] == '0' && i == 1) return false;            // "-0"
  auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  return ec == std::errc() && p == s.data() + s.size();
}

namespace {

// Match one bracket expression starting at pattern[pi] == '['. Returns the index
// after the closing ']' and sets `matched`.
size_t match_bracket(const std::string& p, size_t pi, char c, bool& matched) {
  size_t i = pi + 1;
  bool negate = false;
  if (i < p.size() && p[i] == '^') {
    negate = true;
    ++i;
  }
  bool hit = false;
  while (i < p.size() && p[i] != ']') {
    if (p[i] == '\\' && i + 1 < p.size()) {
      ++i;
      if (p[i] == c) hit = true;
      ++i;
    } else if (i + 2 < p.size() && p[i + 1] == '-' && p[i + 2] != ']') {
      char lo = p[i], hi = p[i + 2];
      if (lo > hi) std::swap(lo, hi);
      if (c >= lo && c <= hi) hit = true;
      i += 3;
    } else {
      if (p[i] == c) hit = true;
      ++i;
    }
  }
  matched = (hit != negate);
  return i < p.size() ? i + 1 : i;  // unterminated class: treat the rest as the class
}

}  // namespace

bool glob_match(const std::string& p, const std::string& t) {
  // Iterative matcher with single-star backtracking: O(len(p) * len(t)).
  size_t pi = 0, ti = 0, star_p = std::string::npos, star_t = 0;
  while (ti < t.size()) {
    if (pi < p.size() && p[pi] == '*') {
      star_p = pi++;
      star_t = ti;
      continue;
    }
    bool ok = false;
    size_t next_p = pi;
    if (pi < p.size()) {
      if (p[pi] == '?') {
        ok = true;
        next_p = pi + 1;
      } else if (p[pi] == '[') {
        next_p = match_bracket(p, pi, t[ti], ok);
      } else if (p[pi] == '\\' && pi + 1 < p.size()) {
        ok = (p[pi + 1] == t[ti]);
        next_p = pi + 2;
      } else {
        ok = (p[pi] == t[ti]);
        next_p = pi + 1;
      }
    }
    if (ok) {
      pi = next_p;
      ++ti;
    } else if (star_p != std::string::npos) {
      pi = star_p + 1;
      ti = ++star_t;
    } else {
      return false;
    }
  }
  while (pi < p.size() && p[pi] == '*') ++pi;
  return pi == p.size();
}

}  // namespace minikv
