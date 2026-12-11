#include "server.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <unordered_map>

namespace minikv {
namespace {

constexpr size_t kReadChunk = 64 * 1024;
constexpr size_t kOutHighWater = 1 << 20;  // stop reading from a client that has this much unsent reply

struct Conn {
  int fd = -1;
  RespParser parser;
  std::string in;
  std::string out;
  size_t out_off = 0;
  bool closing = false;
  Session session;
  uint32_t interest = 0;
  explicit Conn(int f, const ProtocolLimits& l) : fd(f), parser(l) {}
  size_t pending() const { return out.size() - out_off; }
};

void signal_fd(int fd) {
  uint64_t one = 1;
  ssize_t r = ::write(fd, &one, sizeof one);
  (void)r;
}

}  // namespace

class Worker {
 public:
  Worker(Commands& cmds, Stats& stats, const ProtocolLimits& limits)
      : cmds_(cmds), stats_(stats), limits_(limits) {}
  ~Worker() { stop(); }

  bool init() {
    epfd_ = ::epoll_create1(EPOLL_CLOEXEC);
    wake_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (epfd_ < 0 || wake_ < 0) return false;
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = wake_;
    return ::epoll_ctl(epfd_, EPOLL_CTL_ADD, wake_, &ev) == 0;
  }

  void start() { thread_ = std::thread(&Worker::run, this); }

  void stop() {
    if (!stop_.exchange(true) && wake_ >= 0) signal_fd(wake_);
    if (thread_.joinable()) thread_.join();
    for (auto& kv : conns_) {
      ::close(kv.first);
      stats_.connected_clients.fetch_sub(1);
    }
    conns_.clear();
    if (epfd_ >= 0) ::close(epfd_);
    if (wake_ >= 0) ::close(wake_);
    epfd_ = wake_ = -1;
    std::lock_guard lk(mu_);
    for (int fd : pending_) {
      ::close(fd);
      stats_.connected_clients.fetch_sub(1);
    }
    pending_.clear();
  }

  /// Called from the acceptor thread. Takes ownership of `fd`.
  void add(int fd) {
    {
      std::lock_guard lk(mu_);
      pending_.push_back(fd);
    }
    signal_fd(wake_);
  }

 private:
  void run() {
    epoll_event evs[128];
    while (!stop_.load()) {
      int n = ::epoll_wait(epfd_, evs, 128, -1);
      if (n < 0) {
        if (errno == EINTR) continue;
        break;
      }
      bool wake = false;
      for (int i = 0; i < n; ++i) {
        const int fd = evs[i].data.fd;
        if (fd == wake_) {
          wake = true;
          continue;
        }
        auto it = conns_.find(fd);  // looked up by fd: a conn closed earlier in this batch is simply gone
        if (it == conns_.end()) continue;
        handle(*it->second, evs[i].events);
      }
      if (wake) {
        uint64_t v;
        ssize_t r = ::read(wake_, &v, sizeof v);
        (void)r;
        adopt_pending();
      }
    }
  }

  void adopt_pending() {
    std::vector<int> fds;
    {
      std::lock_guard lk(mu_);
      fds.swap(pending_);
    }
    for (int fd : fds) {
      auto c = std::make_unique<Conn>(fd, limits_);
      c->interest = EPOLLIN;
      epoll_event ev{};
      ev.events = EPOLLIN;
      ev.data.fd = fd;
      if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) != 0) {
        ::close(fd);
        stats_.connected_clients.fetch_sub(1);
        continue;
      }
      conns_[fd] = std::move(c);
    }
  }

  void close_conn(Conn& c) {
    const int fd = c.fd;
    ::epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    stats_.connected_clients.fetch_sub(1);
    conns_.erase(fd);  // destroys c
  }

  void handle(Conn& c, uint32_t ev) {
    if (ev & EPOLLERR) return close_conn(c);
    if (ev & (EPOLLIN | EPOLLHUP)) {
      if (!read_some(c)) return close_conn(c);
    }
    // Always service: EPOLLOUT drains output and may unblock buffered input.
    service(c);
  }

  // Returns false if the connection is finished (EOF or hard error).
  bool read_some(Conn& c) {
    for (;;) {
      ssize_t r = ::recv(c.fd, scratch_, sizeof scratch_, 0);
      if (r > 0) {
        c.in.append(scratch_, static_cast<size_t>(r));
        return true;
      }
      if (r == 0) return false;
      if (errno == EINTR) continue;
      return errno == EAGAIN || errno == EWOULDBLOCK;
    }
  }

  // Parse and run buffered commands. Returns true if it stopped early because
  // the client is not reading its replies.
  bool process(Conn& c) {
    if (c.closing) return false;
    std::string_view view(c.in);
    bool stalled = false;
    while (!c.closing) {
      if (c.pending() >= kOutHighWater) {
        stalled = true;
        break;
      }
      ParseStatus st = c.parser.next(view, args_);
      if (st == ParseStatus::NeedMore) break;
      if (st == ParseStatus::Error) {
        append_error(c.out, "ERR Protocol error: " + c.parser.error());
        c.closing = true;
        break;
      }
      if (!cmds_.execute(args_, c.out, &c.session)) c.closing = true;
    }
    c.in.erase(0, c.in.size() - view.size());
    if (c.closing) c.in.clear();
    return stalled;
  }

  // Returns false on a fatal socket error.
  bool flush(Conn& c) {
    while (c.pending() > 0) {
      ssize_t w = ::send(c.fd, c.out.data() + c.out_off, c.pending(), MSG_NOSIGNAL);
      if (w > 0) {
        c.out_off += static_cast<size_t>(w);
        continue;
      }
      if (w < 0 && errno == EINTR) continue;
      if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return true;
      return false;
    }
    c.out.clear();
    c.out_off = 0;
    return true;
  }

  void service(Conn& c) {
    for (;;) {
      const bool stalled = process(c);
      if (!flush(c)) return close_conn(c);
      if (c.pending() == 0) {
        if (c.closing) return close_conn(c);
        if (stalled) continue;  // output drained: go on with the buffered input
      }
      break;
    }
    uint32_t want = 0;
    if (c.pending() > 0) want |= EPOLLOUT;
    if (!c.closing && c.pending() < kOutHighWater) want |= EPOLLIN;
    if (want != c.interest) {
      epoll_event ev{};
      ev.events = want;
      ev.data.fd = c.fd;
      if (::epoll_ctl(epfd_, EPOLL_CTL_MOD, c.fd, &ev) != 0) return close_conn(c);
      c.interest = want;
    }
  }

  Commands& cmds_;
  Stats& stats_;
  ProtocolLimits limits_;
  int epfd_ = -1;
  int wake_ = -1;
  std::thread thread_;
  std::atomic<bool> stop_{false};
  std::mutex mu_;
  std::vector<int> pending_;
  std::unordered_map<int, std::unique_ptr<Conn>> conns_;
  std::vector<std::string> args_;
  char scratch_[kReadChunk];
};

Server::Server(ServerConfig cfg) : cfg_(std::move(cfg)) {}
Server::~Server() { stop(); }

bool Server::start(std::string& err) {
  if (!stopped_.load()) {
    err = "already started";
    return false;
  }
  if (cfg_.threads == 0) cfg_.threads = 1;
  store_ = std::make_unique<Store>(cfg_.shards);

  CommandHooks hooks;
  if (!cfg_.aof_path.empty()) {
    aof_ = std::make_unique<Aof>(cfg_.aof_path, cfg_.fsync, store_->shard_count());
    hooks.rewrite_aof = [this](std::string& e) { return aof_->rewrite(*store_, e); };
    hooks.aof_info = [this] { return aof_->info(); };
  }
  commands_ = std::make_unique<Commands>(*store_, stats_, hooks);
  commands_->set_policy(cfg_.policy);

  if (aof_) {
    std::string sink;
    ReplayResult r = Aof::replay(cfg_.aof_path, [&](const Argv& a) {
      sink.clear();
      commands_->execute(a, sink);
    });
    if (!r.ok) {
      err = r.error;
      return false;
    }
    if (r.truncated_bytes > 0) {
      std::fprintf(stderr, "minikv: dropped %llu bytes of incomplete data at the end of the AOF\n",
                   static_cast<unsigned long long>(r.truncated_bytes));
    }
    stats_.total_commands.store(0);
    if (!aof_->open(err)) return false;
    store_->set_sink([this](size_t shard, const Argv& a) { aof_->append(shard, a); });
  }

  listen_fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (listen_fd_ < 0) {
    err = std::string("socket: ") + std::strerror(errno);
    return false;
  }
  int one = 1;
  ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(cfg_.port);
  if (::inet_pton(AF_INET, cfg_.host.c_str(), &addr.sin_addr) != 1) {
    err = "invalid bind address: " + cfg_.host;
    ::close(listen_fd_);
    listen_fd_ = -1;
    return false;
  }
  if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 || ::listen(listen_fd_, 511) != 0) {
    err = "cannot listen on " + cfg_.host + ":" + std::to_string(cfg_.port) + ": " + std::strerror(errno);
    ::close(listen_fd_);
    listen_fd_ = -1;
    return false;
  }
  socklen_t len = sizeof addr;
  ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
  port_ = ntohs(addr.sin_port);

  wake_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  for (size_t i = 0; i < cfg_.threads; ++i) {
    auto w = std::make_unique<Worker>(*commands_, stats_, cfg_.limits);
    if (!w->init()) {
      err = "cannot create epoll instance";
      return false;
    }
    workers_.push_back(std::move(w));
  }
  running_ = true;
  stopped_ = false;
  done_ = false;
  for (auto& w : workers_) w->start();
  acceptor_ = std::thread(&Server::accept_loop, this);
  expirer_ = std::thread(&Server::expire_loop, this);
  return true;
}

void Server::accept_loop() {
  pollfd fds[2] = {{listen_fd_, POLLIN, 0}, {wake_fd_, POLLIN, 0}};
  while (running_.load()) {
    if (::poll(fds, 2, -1) < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (fds[1].revents) break;
    for (;;) {
      int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
      if (fd < 0) break;  // EAGAIN, or a transient error: poll will tell us again
      if (static_cast<size_t>(stats_.connected_clients.load()) >= cfg_.max_clients) {
        stats_.rejected_connections.fetch_add(1);  // count first: a client may check INFO right after the error
        static const char msg[] = "-ERR max number of clients reached\r\n";
        ssize_t r = ::send(fd, msg, sizeof msg - 1, MSG_NOSIGNAL);
        (void)r;
        ::close(fd);
        continue;
      }
      int one = 1;
      ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
      stats_.connected_clients.fetch_add(1);
      stats_.total_connections.fetch_add(1);
      workers_[next_worker_++ % workers_.size()]->add(fd);
    }
  }
}

void Server::expire_loop() {
  std::unique_lock lk(wait_mu_);
  while (running_.load()) {
    wait_cv_.wait_for(lk, std::chrono::milliseconds(cfg_.sweep_interval_ms), [this] { return !running_.load(); });
    if (!running_.load()) break;
    lk.unlock();
    store_->expire_sweep();
    lk.lock();
  }
}

void Server::stop() {
  if (stopped_.exchange(true)) return;
  {
    std::lock_guard lk(wait_mu_);
    running_ = false;
  }
  wait_cv_.notify_all();
  if (wake_fd_ >= 0) signal_fd(wake_fd_);
  if (acceptor_.joinable()) acceptor_.join();
  if (expirer_.joinable()) expirer_.join();
  for (auto& w : workers_) w->stop();
  workers_.clear();
  if (listen_fd_ >= 0) ::close(listen_fd_);
  if (wake_fd_ >= 0) ::close(wake_fd_);
  listen_fd_ = wake_fd_ = -1;
  if (store_) store_->set_sink(nullptr);
  if (aof_) aof_->close();
  {
    std::lock_guard lk(wait_mu_);
    done_ = true;
  }
  wait_cv_.notify_all();
}

void Server::wait() {
  std::unique_lock lk(wait_mu_);
  wait_cv_.wait(lk, [this] { return done_.load(); });
}

}  // namespace minikv
