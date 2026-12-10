// Closed-loop load generator: N client threads, each pipelining `depth` commands at a time.
//   minikv_bench [--port 6380] [--clients 8] [--requests 200000] [--depth 1] [--value-size 64] [--mix 90]
// --mix is the percentage of GETs (the rest are SETs).
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "resp.hpp"

using namespace minikv;
using Clock = std::chrono::steady_clock;

namespace {

struct Options {
  uint16_t port = 6380;
  int clients = 8;
  long requests = 200000;
  int depth = 1;
  size_t value_size = 64;
  int mix = 90;
};

bool read_exact_replies(int fd, std::string& buf, size_t& pos, int n) {
  // Count n complete replies. Only simple strings, integers, nulls and bulk strings occur here.
  while (n > 0) {
    for (;;) {
      size_t nl = buf.find("\r\n", pos);
      if (nl != std::string::npos) {
        char type = buf[pos];
        if (type == '$') {
          long len = std::strtol(buf.c_str() + pos + 1, nullptr, 10);
          size_t need = (len < 0) ? 0 : static_cast<size_t>(len) + 2;
          if (buf.size() >= nl + 2 + need) {
            pos = nl + 2 + need;
            break;
          }
        } else {
          pos = nl + 2;
          break;
        }
      }
      char tmp[65536];
      ssize_t r = ::recv(fd, tmp, sizeof tmp, 0);
      if (r <= 0) return false;
      buf.append(tmp, static_cast<size_t>(r));
    }
    --n;
  }
  if (pos > 0) {
    buf.erase(0, pos);
    pos = 0;
  }
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  Options o;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i];
    long v = std::atol(argv[i + 1]);
    if (k == "--port") o.port = static_cast<uint16_t>(v);
    else if (k == "--clients") o.clients = static_cast<int>(v);
    else if (k == "--requests") o.requests = v;
    else if (k == "--depth") o.depth = static_cast<int>(v);
    else if (k == "--value-size") o.value_size = static_cast<size_t>(v);
    else if (k == "--mix") o.mix = static_cast<int>(v);
    else { std::fprintf(stderr, "unknown option %s\n", k.c_str()); return 2; }
  }
  const long per_client = o.requests / o.clients;
  std::vector<std::vector<double>> lat(static_cast<size_t>(o.clients));
  std::vector<std::thread> th;
  std::atomic<int> failed{0};
  const auto t0 = Clock::now();
  for (int c = 0; c < o.clients; ++c) {
    th.emplace_back([&, c] {
      int fd = ::socket(AF_INET, SOCK_STREAM, 0);
      sockaddr_in a{};
      a.sin_family = AF_INET;
      a.sin_port = htons(o.port);
      ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
      if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) {
        ++failed;
        return;
      }
      int one = 1;
      ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
      std::string value(o.value_size, 'v'), buf;
      size_t pos = 0;
      unsigned seed = static_cast<unsigned>(c) * 7919u + 1;
      auto& L = lat[static_cast<size_t>(c)];
      L.reserve(static_cast<size_t>(per_client / o.depth) + 1);
      for (long done = 0; done < per_client; done += o.depth) {
        const int n = static_cast<int>(std::min<long>(o.depth, per_client - done));
        std::string batch;
        for (int i = 0; i < n; ++i) {
          seed = seed * 1103515245u + 12345u;
          const std::string key = "key:" + std::to_string((seed >> 8) % 100000);
          if (static_cast<int>((seed >> 4) % 100) < o.mix) append_command(batch, {"GET", key});
          else append_command(batch, {"SET", key, value});
        }
        const auto s = Clock::now();
        size_t off = 0;
        while (off < batch.size()) {
          ssize_t w = ::send(fd, batch.data() + off, batch.size() - off, MSG_NOSIGNAL);
          if (w <= 0) { ++failed; ::close(fd); return; }
          off += static_cast<size_t>(w);
        }
        if (!read_exact_replies(fd, buf, pos, n)) { ++failed; ::close(fd); return; }
        L.push_back(std::chrono::duration<double, std::micro>(Clock::now() - s).count());
      }
      ::close(fd);
    });
  }
  for (auto& t : th) t.join();
  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  if (failed.load() > 0) {
    std::fprintf(stderr, "%d clients failed (is the server running on port %u?)\n", failed.load(), o.port);
    return 1;
  }
  std::vector<double> all;
  for (auto& l : lat) all.insert(all.end(), l.begin(), l.end());
  std::sort(all.begin(), all.end());
  auto pct = [&](double p) { return all[std::min(all.size() - 1, static_cast<size_t>(p * static_cast<double>(all.size())))]; };
  const long total = per_client * o.clients;
  std::printf("clients=%d depth=%d value=%zuB mix=%d%%GET\n", o.clients, o.depth, o.value_size, o.mix);
  std::printf("%ld requests in %.2fs: %.0f req/s\n", total, secs, static_cast<double>(total) / secs);
  std::printf("round-trip latency (per batch of %d): p50=%.0fus p99=%.0fus max=%.0fus\n", o.depth, pct(0.50), pct(0.99), all.back());
  return 0;
}
