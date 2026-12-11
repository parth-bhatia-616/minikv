#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <fstream>
#include <thread>

#include "server.hpp"
#include "test.hpp"

using namespace minikv;

namespace {

// Blocking test client that understands RESP replies.
class Client {
 public:
  explicit Client(uint16_t port) {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    ok_ = ::connect(fd_, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0;
    timeval tv{5, 0};
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  }
  ~Client() {
    if (fd_ >= 0) ::close(fd_);
  }
  bool ok() const { return ok_; }

  void send_raw(const std::string& s) {
    size_t off = 0;
    while (off < s.size()) {
      ssize_t w = ::send(fd_, s.data() + off, s.size() - off, MSG_NOSIGNAL);
      if (w <= 0) return;
      off += static_cast<size_t>(w);
    }
  }
  static std::string encode(const Argv& a) {
    std::string s;
    append_command(s, a);
    return s;
  }
  // Read exactly one RESP value and return its raw bytes ("" on EOF/timeout).
  std::string read_reply() {
    std::string raw;
    return read_value(raw) ? raw : std::string();
  }
  std::string call(const Argv& a) {
    send_raw(encode(a));
    return read_reply();
  }
  // True if the server closed the connection (EOF within the timeout).
  bool at_eof() {
    char c;
    return ::recv(fd_, &c, 1, 0) == 0;
  }

 private:
  bool fill(size_t n) {
    while (buf_.size() - pos_ < n) {
      char tmp[65536];
      ssize_t r = ::recv(fd_, tmp, sizeof tmp, 0);
      if (r <= 0) return false;
      buf_.append(tmp, static_cast<size_t>(r));
    }
    return true;
  }
  bool read_line(std::string& line) {
    for (;;) {
      size_t nl = buf_.find("\r\n", pos_);
      if (nl != std::string::npos) {
        line = buf_.substr(pos_, nl - pos_);
        pos_ = nl + 2;
        return true;
      }
      char tmp[65536];
      ssize_t r = ::recv(fd_, tmp, sizeof tmp, 0);
      if (r <= 0) return false;
      buf_.append(tmp, static_cast<size_t>(r));
    }
  }
  bool read_value(std::string& raw) {
    std::string line;
    if (!read_line(line) || line.empty()) return false;
    raw += line + "\r\n";
    if (line[0] == '$') {
      long n = std::stol(line.substr(1));
      if (n < 0) return true;
      if (!fill(static_cast<size_t>(n) + 2)) return false;
      raw += buf_.substr(pos_, static_cast<size_t>(n) + 2);
      pos_ += static_cast<size_t>(n) + 2;
    } else if (line[0] == '*') {
      long n = std::stol(line.substr(1));
      for (long i = 0; i < n; ++i)
        if (!read_value(raw)) return false;
    }
    if (pos_ > (1u << 20)) {
      buf_.erase(0, pos_);
      pos_ = 0;
    }
    return true;
  }

  int fd_ = -1;
  bool ok_ = false;
  std::string buf_;
  size_t pos_ = 0;
};

std::string tmp_aof(const char* tag) {
  static int n = 0;
  return "/tmp/minikv_srv_" + std::to_string(::getpid()) + "_" + tag + std::to_string(n++) + ".aof";
}

ServerConfig base_cfg() {
  ServerConfig c;
  c.port = 0;
  c.threads = 2;
  c.sweep_interval_ms = 20;
  return c;
}

}  // namespace

TEST(server_ping_set_get) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK(c.ok());
  CHECK_EQ(c.call({"PING"}), "+PONG\r\n");
  CHECK_EQ(c.call({"SET", "a", "hello"}), "+OK\r\n");
  CHECK_EQ(c.call({"GET", "a"}), "$5\r\nhello\r\n");
  CHECK_EQ(c.call({"GET", "nope"}), "$-1\r\n");
}

TEST(server_pipelining_keeps_order) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  std::string batch;
  for (int i = 0; i < 2000; ++i) batch += Client::encode({"INCR", "n"});
  c.send_raw(batch);
  bool in_order = true;
  for (int i = 1; i <= 2000; ++i) {
    if (c.read_reply() != ":" + std::to_string(i) + "\r\n") in_order = false;
  }
  CHECK(in_order);
}

TEST(server_command_split_across_many_packets) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  std::string wire = Client::encode({"SET", "split", "value-123"}) + Client::encode({"GET", "split"});
  for (char ch : wire) {
    c.send_raw(std::string(1, ch));
    std::this_thread::sleep_for(std::chrono::microseconds(200));
  }
  CHECK_EQ(c.read_reply(), "+OK\r\n");
  CHECK_EQ(c.read_reply(), "$9\r\nvalue-123\r\n");
}

TEST(server_large_value) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  std::string big(8 * 1024 * 1024, 'x');
  big[12345] = 'Y';
  CHECK_EQ(c.call({"SET", "big", big}), "+OK\r\n");
  std::string reply = c.call({"GET", "big"});
  CHECK_EQ(reply.size(), big.size() + 12);  // "$8388608\r\n" (10) + data + "\r\n" (2)
  CHECK(reply.find('Y') == std::string("$8388608\r\n").size() + 12345);
}

TEST(server_inline_commands) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  c.send_raw("SET greeting hi\r\nGET greeting\r\n");
  CHECK_EQ(c.read_reply(), "+OK\r\n");
  CHECK_EQ(c.read_reply(), "$2\r\nhi\r\n");
}

TEST(server_protocol_error_closes_connection) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  c.send_raw("*1\r\n$abc\r\n");
  std::string r = c.read_reply();
  CHECK(r.rfind("-ERR Protocol error", 0) == 0);
  CHECK(c.at_eof());
  // The server is still fine for other clients.
  Client d(srv.port());
  CHECK_EQ(d.call({"PING"}), "+PONG\r\n");
}

TEST(server_quit) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"QUIT"}), "+OK\r\n");
  CHECK(c.at_eof());
}

TEST(server_concurrent_clients_incr) {
  ServerConfig cfg = base_cfg();
  cfg.threads = 4;
  Server srv(cfg);
  std::string err;
  CHECK(srv.start(err));
  const uint16_t port = srv.port();
  std::vector<std::thread> th;
  std::atomic<int> bad{0};
  for (int t = 0; t < 8; ++t) {
    th.emplace_back([&] {
      Client c(port);
      for (int i = 0; i < 500; ++i) {
        if (c.call({"INCR", "shared"})[0] != ':') ++bad;
      }
    });
  }
  for (auto& x : th) x.join();
  CHECK_EQ(bad.load(), 0);
  Client c(port);
  CHECK_EQ(c.call({"GET", "shared"}), "$4\r\n4000\r\n");
}

TEST(server_key_expires_in_real_time) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"SET", "k", "v", "PX", "60"}), "+OK\r\n");
  CHECK_EQ(c.call({"GET", "k"}), "$1\r\nv\r\n");
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  CHECK_EQ(c.call({"GET", "k"}), "$-1\r\n");
  // The background sweeper removes keys nobody asks for.
  c.call({"SET", "idle", "v", "PX", "30"});
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  CHECK_EQ(srv.store().expired_total() >= 1u, true);
}

TEST(server_max_clients) {
  ServerConfig cfg = base_cfg();
  cfg.max_clients = 2;
  Server srv(cfg);
  std::string err;
  CHECK(srv.start(err));
  Client a(srv.port()), b(srv.port());
  CHECK_EQ(a.call({"PING"}), "+PONG\r\n");
  CHECK_EQ(b.call({"PING"}), "+PONG\r\n");
  Client c(srv.port());
  CHECK_EQ(c.read_reply(), "-ERR max number of clients reached\r\n");
  CHECK(c.at_eof());
  CHECK_EQ(srv.stats().rejected_connections.load(), 1u);
}

TEST(server_slow_reader_does_not_grow_memory_unbounded) {
  // A client that pipelines a lot of big replies without reading must not crash
  // the server, and other clients must keep working.
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client setup(srv.port());
  setup.call({"SET", "blob", std::string(256 * 1024, 'z')});
  Client slow(srv.port());
  std::string batch;
  for (int i = 0; i < 200; ++i) batch += Client::encode({"GET", "blob"});
  slow.send_raw(batch);
  Client other(srv.port());
  CHECK_EQ(other.call({"PING"}), "+PONG\r\n");
  // Now drain: every reply must arrive intact and in full.
  int good = 0;
  for (int i = 0; i < 200; ++i) {
    if (slow.read_reply().size() == 256 * 1024 + std::string("$262144\r\n\r\n").size()) ++good;
  }
  CHECK_EQ(good, 200);
}

TEST(server_persistence_survives_restart) {
  const std::string p = tmp_aof("p");
  {
    ServerConfig cfg = base_cfg();
    cfg.aof_path = p;
    cfg.fsync = FsyncPolicy::Always;
    Server srv(cfg);
    std::string err;
    CHECK(srv.start(err));
    Client c(srv.port());
    c.call({"SET", "name", "parth"});
    c.call({"INCRBY", "visits", "41"});
    c.call({"INCR", "visits"});
    c.call({"SET", "temp", "x", "EX", "100"});
    c.call({"SET", "gone", "x"});
    c.call({"DEL", "gone"});
    srv.stop();
  }
  {
    ServerConfig cfg = base_cfg();
    cfg.aof_path = p;
    Server srv(cfg);
    std::string err;
    CHECK(srv.start(err));
    Client c(srv.port());
    CHECK_EQ(c.call({"GET", "name"}), "$5\r\nparth\r\n");
    CHECK_EQ(c.call({"GET", "visits"}), "$2\r\n42\r\n");
    CHECK_EQ(c.call({"GET", "gone"}), "$-1\r\n");
    std::string ttl = c.call({"TTL", "temp"});
    CHECK(ttl == ":100\r\n" || ttl == ":99\r\n");
  }
  ::unlink(p.c_str());
}

TEST(server_refuses_to_start_on_corrupt_aof) {
  const std::string p = tmp_aof("bad");
  {
    std::ofstream o(p, std::ios::binary);
    o << "*2\r\n$3\r\nGET\r\nnonsense\r\n";
  }
  ServerConfig cfg = base_cfg();
  cfg.aof_path = p;
  Server srv(cfg);
  std::string err;
  CHECK(!srv.start(err));
  CHECK(err.find("corrupt") != std::string::npos);
  ::unlink(p.c_str());
}

TEST(server_rewriteaof_under_concurrent_writes_loses_nothing) {
  const std::string p = tmp_aof("rw");
  std::atomic<bool> stop{false};
  int64_t expected = 0;
  {
    ServerConfig cfg = base_cfg();
    cfg.aof_path = p;
    cfg.fsync = FsyncPolicy::No;
    cfg.threads = 3;
    Server srv(cfg);
    std::string err;
    CHECK(srv.start(err));
    const uint16_t port = srv.port();
    std::atomic<int64_t> done{0};
    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
      writers.emplace_back([&, t] {
        Client c(port);
        int i = 0;
        while (!stop.load()) {
          c.call({"INCR", "total"});
          c.call({"SET", "w" + std::to_string(t) + ":" + std::to_string(i % 50), std::to_string(i)});
          done.fetch_add(1);
          ++i;
        }
      });
    }
    Client admin(port);
    for (int round = 0; round < 5; ++round) {
      std::this_thread::sleep_for(std::chrono::milliseconds(30));
      CHECK_EQ(admin.call({"REWRITEAOF"}), "+OK\r\n");
    }
    stop = true;
    for (auto& w : writers) w.join();
    expected = done.load();
    Client c(port);
    CHECK_EQ(c.call({"GET", "total"}), "$" + std::to_string(std::to_string(expected).size()) + "\r\n" +
                                          std::to_string(expected) + "\r\n");
    srv.stop();
  }
  // Restart from the rewritten file: the counter must match exactly.
  ServerConfig cfg = base_cfg();
  cfg.aof_path = p;
  Server srv(cfg);
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"GET", "total"}), "$" + std::to_string(std::to_string(expected).size()) + "\r\n" +
                                         std::to_string(expected) + "\r\n");
  ::unlink(p.c_str());
}

TEST(server_stop_is_idempotent_and_restartable_port) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"PING"}), "+PONG\r\n");
  srv.stop();
  srv.stop();
  srv.wait();  // must return immediately once stopped
  CHECK(c.at_eof());
}

// ---- hardening: password, disabled commands, key limit ----

TEST(server_requires_auth_and_accepts_the_right_password) {
  ServerConfig cfg = base_cfg();
  cfg.policy.password = "s3cret";
  Server srv(cfg);
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"GET", "a"}), "-NOAUTH Authentication required.\r\n");
  CHECK_EQ(c.call({"SET", "a", "1"}), "-NOAUTH Authentication required.\r\n");
  CHECK_EQ(c.call({"PING"}), "-NOAUTH Authentication required.\r\n");
  CHECK_EQ(c.call({"AUTH", "wrong"}), "-WRONGPASS invalid password\r\n");
  CHECK_EQ(c.call({"AUTH", "s3cret"}), "+OK\r\n");
  CHECK_EQ(c.call({"SET", "a", "1"}), "+OK\r\n");
  CHECK_EQ(c.call({"GET", "a"}), "$1\r\n1\r\n");
  // A second connection starts unauthenticated again.
  Client d(srv.port());
  CHECK_EQ(d.call({"GET", "a"}), "-NOAUTH Authentication required.\r\n");
}

TEST(server_hangs_up_after_repeated_wrong_passwords) {
  ServerConfig cfg = base_cfg();
  cfg.policy.password = "s3cret";
  Server srv(cfg);
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"AUTH", "a"}), "-WRONGPASS invalid password\r\n");
  CHECK_EQ(c.call({"AUTH", "b"}), "-WRONGPASS invalid password\r\n");
  CHECK_EQ(c.call({"AUTH", "c"}), "-WRONGPASS invalid password\r\n");
  CHECK(c.at_eof());
}

TEST(server_auth_without_configured_password_is_an_error) {
  Server srv(base_cfg());
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"AUTH", "x"}), "-ERR AUTH <password> called without any password configured\r\n");
  CHECK_EQ(c.call({"PING"}), "+PONG\r\n");
}

TEST(server_disabled_commands_look_unknown) {
  ServerConfig cfg = base_cfg();
  cfg.policy.disabled = {"FLUSHALL", "KEYS"};
  Server srv(cfg);
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"SET", "a", "1"}), "+OK\r\n");
  CHECK_EQ(c.call({"flushall"}), "-ERR unknown command 'flushall'\r\n");
  CHECK_EQ(c.call({"KEYS", "*"}), "-ERR unknown command 'KEYS'\r\n");
  CHECK_EQ(c.call({"GET", "a"}), "$1\r\n1\r\n");  // data survived
}

TEST(server_max_keys_blocks_new_keys_but_not_updates_or_deletes) {
  ServerConfig cfg = base_cfg();
  cfg.policy.max_keys = 2;
  Server srv(cfg);
  std::string err;
  CHECK(srv.start(err));
  Client c(srv.port());
  CHECK_EQ(c.call({"SET", "a", "1"}), "+OK\r\n");
  CHECK_EQ(c.call({"SET", "b", "1"}), "+OK\r\n");
  const std::string oom = "-OOM command not allowed: the key limit has been reached\r\n";
  CHECK_EQ(c.call({"SET", "c", "1"}), oom);
  CHECK_EQ(c.call({"INCR", "n"}), oom);
  CHECK_EQ(c.call({"MSET", "x", "1", "y", "2"}), oom);
  CHECK_EQ(c.call({"SET", "a", "2"}), "+OK\r\n");  // overwrite is fine
  CHECK_EQ(c.call({"DEL", "a"}), ":1\r\n");
  CHECK_EQ(c.call({"SET", "c", "1"}), "+OK\r\n");  // room again
}
