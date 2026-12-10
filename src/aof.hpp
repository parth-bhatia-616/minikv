#pragma once
// Append-only file: every mutation is logged as a RESP command and replayed at startup.
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "store.hpp"

namespace minikv {

enum class FsyncPolicy { Always, EverySec, No };
bool parse_fsync_policy(const std::string& s, FsyncPolicy& out);

struct ReplayResult {
  bool ok = false;
  std::string error;
  uint64_t commands = 0;
  uint64_t truncated_bytes = 0;  // incomplete tail that was cut off
};

class Aof {
 public:
  Aof(std::string path, FsyncPolicy policy, size_t shard_count);
  ~Aof();
  Aof(const Aof&) = delete;
  Aof& operator=(const Aof&) = delete;

  /// Read the file (if present) and feed each command to `apply`. An incomplete
  /// final record (a crash mid-write) is truncated away; corruption anywhere
  /// else is an error, because silently skipping it would lose data.
  static ReplayResult replay(const std::string& path, const std::function<void(const Argv&)>& apply);

  bool open(std::string& err);
  void close();

  /// Log one command. Called by the store with the shard lock held.
  void append(size_t shard, const Argv& argv);

  /// Compact the log to the minimum commands that rebuild the current data.
  /// Writes keep flowing while it runs; see docs/DESIGN.md.
  bool rewrite(Store& store, std::string& err);

  std::string info() const;
  uint64_t bytes_written() const { return bytes_.load(std::memory_order_relaxed); }

 private:
  bool write_all(int fd, const char* data, size_t n);
  void sync_loop();

  std::string path_;
  FsyncPolicy policy_;
  size_t shard_count_;

  mutable std::mutex mu_;  // guards fd_, rewrite state and the write order
  int fd_ = -1;
  bool rewriting_ = false;
  std::vector<bool> snapshotted_;
  std::string rewrite_buf_;  // commands issued after their shard was snapshotted
  std::atomic<uint64_t> bytes_{0};
  std::atomic<uint64_t> rewrites_{0};
  std::atomic<bool> write_error_{false};
  bool dirty_ = false;

  std::thread syncer_;
  std::mutex sync_mu_;
  std::condition_variable sync_cv_;
  bool stop_ = false;
};

}  // namespace minikv
