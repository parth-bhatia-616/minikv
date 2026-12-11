#pragma once
// Multi-threaded epoll TCP server.
#include <atomic>
#include <condition_variable>
#include <unordered_set>
#include <mutex>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "aof.hpp"
#include "commands.hpp"
#include "resp.hpp"
#include "store.hpp"

namespace minikv {

struct ServerConfig {
  std::string host = "127.0.0.1";
  uint16_t port = 6380;  // 0 = pick a free port (see Server::port())
  size_t threads = 2;    // I/O worker threads
  size_t shards = 16;
  size_t max_clients = 10000;
  std::string aof_path;  // empty = no persistence
  FsyncPolicy fsync = FsyncPolicy::EverySec;
  ProtocolLimits limits;
  Policy policy;  // password, disabled commands, key limit
  int sweep_interval_ms = 100;
};

class Worker;

class Server {
 public:
  explicit Server(ServerConfig cfg);
  ~Server();
  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;

  /// Recover from the AOF, bind, and start all threads. False + `err` on failure.
  bool start(std::string& err);
  /// Stop accepting, close connections, flush the AOF. Safe to call twice and from any thread.
  void stop();
  /// Block until stop() is called.
  void wait();

  uint16_t port() const { return port_; }
  Store& store() { return *store_; }
  Stats& stats() { return stats_; }

 private:
  void accept_loop();
  void expire_loop();

  ServerConfig cfg_;
  Stats stats_;
  std::unique_ptr<Store> store_;
  std::unique_ptr<Aof> aof_;
  std::unique_ptr<Commands> commands_;
  std::vector<std::unique_ptr<Worker>> workers_;
  std::thread acceptor_, expirer_;
  int listen_fd_ = -1;
  int wake_fd_ = -1;  // eventfd that interrupts the acceptor
  uint16_t port_ = 0;
  std::atomic<bool> running_{false};
  std::atomic<bool> stopped_{true};
  std::atomic<bool> done_{false};  // set once stop() has finished tearing everything down
  size_t next_worker_ = 0;
  std::mutex wait_mu_;
  std::condition_variable wait_cv_;
};

}  // namespace minikv
