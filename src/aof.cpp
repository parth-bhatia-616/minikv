#include "aof.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <chrono>
#include <cstring>
#include <fstream>

#include "resp.hpp"

namespace minikv {

bool parse_fsync_policy(const std::string& s, FsyncPolicy& out) {
  if (s == "always") out = FsyncPolicy::Always;
  else if (s == "everysec") out = FsyncPolicy::EverySec;
  else if (s == "no") out = FsyncPolicy::No;
  else return false;
  return true;
}

Aof::Aof(std::string path, FsyncPolicy policy, size_t shard_count)
    : path_(std::move(path)), policy_(policy), shard_count_(shard_count) {}

Aof::~Aof() { close(); }

ReplayResult Aof::replay(const std::string& path, const std::function<void(const Argv&)>& apply) {
  ReplayResult r;
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    if (errno == ENOENT) {
      r.ok = true;
      return r;
    }
    r.error = "cannot open " + path + ": " + std::strerror(errno);
    return r;
  }
  std::string data((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  in.close();

  RespParser parser;
  std::string_view view(data);
  size_t good = 0;  // bytes up to the end of the last complete command
  Argv argv;
  for (;;) {
    std::string_view before = view;
    ParseStatus st = parser.next(view, argv);
    if (st == ParseStatus::Ok) {
      // The AOF only ever holds RESP arrays; an inline command means corruption.
      if (before.empty() || before[0] != '*') {
        r.error = "append-only file is corrupt at byte " + std::to_string(good) + ": expected a RESP array";
        return r;
      }
      apply(argv);
      ++r.commands;
      good = data.size() - view.size();
    } else if (st == ParseStatus::NeedMore) {
      break;
    } else {
      r.error = "append-only file is corrupt near byte " + std::to_string(data.size() - view.size()) + ": " +
                parser.error();
      return r;
    }
  }
  if (good < data.size()) {
    r.truncated_bytes = data.size() - good;
    if (::truncate(path.c_str(), static_cast<off_t>(good)) != 0) {
      r.error = "cannot truncate " + path + ": " + std::strerror(errno);
      return r;
    }
  }
  r.ok = true;
  return r;
}

bool Aof::open(std::string& err) {
  std::lock_guard lk(mu_);
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd_ < 0) {
    err = "cannot open " + path_ + ": " + std::strerror(errno);
    return false;
  }
  struct stat st {};
  if (::fstat(fd_, &st) == 0) bytes_.store(static_cast<uint64_t>(st.st_size));
  if (policy_ == FsyncPolicy::EverySec && !syncer_.joinable()) {
    stop_ = false;
    syncer_ = std::thread(&Aof::sync_loop, this);
  }
  return true;
}

void Aof::close() {
  {
    std::lock_guard lk(sync_mu_);
    stop_ = true;
  }
  sync_cv_.notify_all();
  if (syncer_.joinable()) syncer_.join();
  std::lock_guard lk(mu_);
  if (fd_ >= 0) {
    ::fdatasync(fd_);
    ::close(fd_);
    fd_ = -1;
  }
}

bool Aof::write_all(int fd, const char* data, size_t n) {
  while (n > 0) {
    ssize_t w = ::write(fd, data, n);
    if (w < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    data += w;
    n -= static_cast<size_t>(w);
  }
  return true;
}

void Aof::append(size_t shard, const Argv& argv) {
  std::string rec;
  append_command(rec, argv);
  std::lock_guard lk(mu_);
  if (fd_ < 0) return;
  if (!write_all(fd_, rec.data(), rec.size())) {
    // Disk full or I/O error. Serving on with silent data loss would be worse than
    // failing loudly, so the first failure is reported and the flag is exposed in INFO.
    if (!write_error_.exchange(true)) {
      std::fprintf(stderr, "minikv: AOF write failed: %s\n", std::strerror(errno));
    }
    return;
  }
  bytes_.fetch_add(rec.size(), std::memory_order_relaxed);
  if (rewriting_ && snapshotted_[shard]) rewrite_buf_ += rec;
  if (policy_ == FsyncPolicy::Always) {
    ::fdatasync(fd_);
  } else {
    dirty_ = true;
  }
}

void Aof::sync_loop() {
  std::unique_lock lk(sync_mu_);
  while (!stop_) {
    sync_cv_.wait_for(lk, std::chrono::seconds(1), [this] { return stop_; });
    lk.unlock();
    int fd = -1;
    {
      std::lock_guard g(mu_);
      if (dirty_ && fd_ >= 0) {
        dirty_ = false;
        fd = ::dup(fd_);
      }
    }
    if (fd >= 0) {
      ::fdatasync(fd);
      ::close(fd);
    }
    lk.lock();
  }
}

bool Aof::rewrite(Store& store, std::string& err) {
  {
    std::lock_guard lk(mu_);
    if (fd_ < 0) {
      err = "append-only file is not open";
      return false;
    }
    if (rewriting_) {
      err = "rewrite already in progress";
      return false;
    }
    rewriting_ = true;
    snapshotted_.assign(shard_count_, false);
    rewrite_buf_.clear();
  }
  const std::string tmp = path_ + ".rewrite";
  auto fail = [&](const std::string& msg) {
    std::lock_guard lk(mu_);
    rewriting_ = false;
    rewrite_buf_.clear();
    ::unlink(tmp.c_str());
    err = msg;
    return false;
  };

  int tfd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (tfd < 0) return fail("cannot create " + tmp + ": " + std::strerror(errno));

  std::vector<std::pair<std::string, Entry>> snap;
  std::string chunk;
  for (size_t i = 0; i < shard_count_; ++i) {
    // Marking happens under the shard lock, so every later write to this shard
    // lands in rewrite_buf_ and every earlier one is already in `snap`.
    store.snapshot_shard(i, snap, [&] {
      std::lock_guard lk(mu_);
      snapshotted_[i] = true;
    });
    chunk.clear();
    for (const auto& [k, e] : snap) {
      Argv a{"SET", k, e.value};
      if (e.expire_at_ms >= 0) {
        a.emplace_back("PXAT");
        a.emplace_back(std::to_string(e.expire_at_ms));
      }
      append_command(chunk, a);
      if (chunk.size() >= (1u << 20)) {
        if (!write_all(tfd, chunk.data(), chunk.size())) {
          ::close(tfd);
          return fail(std::string("write failed: ") + std::strerror(errno));
        }
        chunk.clear();
      }
    }
    if (!write_all(tfd, chunk.data(), chunk.size())) {
      ::close(tfd);
      return fail(std::string("write failed: ") + std::strerror(errno));
    }
  }

  // Finish: append what arrived during the rewrite, then swap files atomically.
  std::lock_guard lk(mu_);
  if (!write_all(tfd, rewrite_buf_.data(), rewrite_buf_.size()) || ::fsync(tfd) != 0) {
    ::close(tfd);
    rewriting_ = false;
    rewrite_buf_.clear();
    ::unlink(tmp.c_str());
    err = std::string("write failed: ") + std::strerror(errno);
    return false;
  }
  ::close(tfd);
  if (::rename(tmp.c_str(), path_.c_str()) != 0) {
    rewriting_ = false;
    rewrite_buf_.clear();
    ::unlink(tmp.c_str());
    err = std::string("rename failed: ") + std::strerror(errno);
    return false;
  }
  int nfd = ::open(path_.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC);
  if (nfd < 0) {
    rewriting_ = false;
    rewrite_buf_.clear();
    err = std::string("reopen failed: ") + std::strerror(errno);
    return false;
  }
  ::close(fd_);
  fd_ = nfd;
  struct stat st {};
  if (::fstat(fd_, &st) == 0) bytes_.store(static_cast<uint64_t>(st.st_size));
  rewriting_ = false;
  rewrite_buf_.clear();
  rewrites_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

std::string Aof::info() const {
  const char* pol = policy_ == FsyncPolicy::Always ? "always" : policy_ == FsyncPolicy::EverySec ? "everysec" : "no";
  std::string s = "aof_enabled:1\r\naof_fsync:" + std::string(pol) + "\r\n";
  s += "aof_current_size:" + std::to_string(bytes_.load()) + "\r\n";
  s += "aof_rewrites:" + std::to_string(rewrites_.load()) + "\r\n";
  s += "aof_last_write_status:" + std::string(write_error_.load() ? "err" : "ok") + "\r\n";
  return s;
}

}  // namespace minikv
