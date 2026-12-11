#include <cctype>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include "server.hpp"

using namespace minikv;

static void usage(const char* prog) {
  std::fprintf(stderr,
               "usage: %s [options]\n"
               "  --host ADDR       bind address (default 127.0.0.1)\n"
               "  --port N          TCP port (default 6380)\n"
               "  --threads N       I/O threads (default 2)\n"
               "  --aof PATH        enable persistence, logging to PATH\n"
               "  --fsync POLICY    always | everysec | no (default everysec)\n"
               "  --max-clients N   connection limit (default 10000)\n"
               "  --requirepass PW  require AUTH (or set MINIKV_PASSWORD, which keeps it out of ps)\n"
               "  --disable-commands A,B  answer these commands as unknown (e.g. FLUSHALL,KEYS,REWRITEAOF)\n"
               "  --max-keys N      refuse new keys beyond N (default unlimited)\n"
               "  --max-value-bytes N  largest single argument (default 64 MiB)\n",
               prog);
}

static bool to_ul(const char* s, unsigned long max, unsigned long& out) {
  char* end = nullptr;
  errno = 0;
  unsigned long v = std::strtoul(s, &end, 10);
  if (errno != 0 || end == s || *end != '\0' || v > max) return false;
  out = v;
  return true;
}

int main(int argc, char** argv) {
  ServerConfig cfg;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    auto need = [&](const char* name) -> const char* {
      if (i + 1 >= argc) {
        std::fprintf(stderr, "%s needs a value\n", name);
        std::exit(2);
      }
      return argv[++i];
    };
    unsigned long v = 0;
    if (a == "--host") {
      cfg.host = need("--host");
    } else if (a == "--port") {
      if (!to_ul(need("--port"), 65535, v)) { std::fprintf(stderr, "bad --port\n"); return 2; }
      cfg.port = static_cast<uint16_t>(v);
    } else if (a == "--threads") {
      if (!to_ul(need("--threads"), 256, v) || v == 0) { std::fprintf(stderr, "bad --threads\n"); return 2; }
      cfg.threads = v;
    } else if (a == "--max-clients") {
      if (!to_ul(need("--max-clients"), 1000000, v) || v == 0) { std::fprintf(stderr, "bad --max-clients\n"); return 2; }
      cfg.max_clients = v;
    } else if (a == "--aof") {
      cfg.aof_path = need("--aof");
    } else if (a == "--fsync") {
      if (!parse_fsync_policy(need("--fsync"), cfg.fsync)) { std::fprintf(stderr, "bad --fsync\n"); return 2; }
    } else if (a == "--requirepass") {
      cfg.policy.password = need("--requirepass");
    } else if (a == "--disable-commands") {
      std::string list = need("--disable-commands");
      size_t pos = 0;
      while (pos <= list.size()) {
        size_t comma = list.find(',', pos);
        if (comma == std::string::npos) comma = list.size();
        std::string name = list.substr(pos, comma - pos);
        for (auto& ch : name) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
        if (!name.empty()) cfg.policy.disabled.insert(name);
        pos = comma + 1;
      }
    } else if (a == "--max-keys") {
      if (!to_ul(need("--max-keys"), 1000000000, v)) { std::fprintf(stderr, "bad --max-keys\n"); return 2; }
      cfg.policy.max_keys = v;
    } else if (a == "--max-value-bytes") {
      if (!to_ul(need("--max-value-bytes"), 1ul << 30, v) || v == 0) { std::fprintf(stderr, "bad --max-value-bytes\n"); return 2; }
      cfg.limits.max_bulk_bytes = v;
      if (cfg.limits.max_command_bytes < v) cfg.limits.max_command_bytes = v;
    } else if (a == "--help" || a == "-h") {
      usage(argv[0]);
      return 0;
    } else {
      std::fprintf(stderr, "unknown option: %s\n", a.c_str());
      usage(argv[0]);
      return 2;
    }
  }

  if (cfg.policy.password.empty()) {
    if (const char* env = std::getenv("MINIKV_PASSWORD")) cfg.policy.password = env;
  }
  if (cfg.host != "127.0.0.1" && cfg.host != "localhost" && cfg.policy.password.empty()) {
    std::fprintf(stderr, "minikv: warning: listening on %s with no password; anyone who can reach the port can read and wipe your data\n", cfg.host.c_str());
  }

  // Block the signals before any thread exists so every thread inherits the mask,
  // then handle them synchronously on one thread instead of in a signal handler.
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGINT);
  sigaddset(&set, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &set, nullptr);

  Server server(cfg);
  std::string err;
  if (!server.start(err)) {
    std::fprintf(stderr, "minikv: %s\n", err.c_str());
    return 1;
  }
  std::fprintf(stderr, "minikv listening on %s:%u (%zu threads, aof=%s)\n", cfg.host.c_str(), server.port(),
               cfg.threads, cfg.aof_path.empty() ? "off" : cfg.aof_path.c_str());

  std::thread sig_thread([&] {
    int sig = 0;
    sigwait(&set, &sig);
    std::fprintf(stderr, "minikv: signal %d, shutting down\n", sig);
    server.stop();
  });
  server.wait();
  // If stop() was not triggered by a signal, wake the signal thread so it can exit.
  pthread_kill(sig_thread.native_handle(), SIGTERM);
  sig_thread.join();
  return 0;
}
