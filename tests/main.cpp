#include <cstring>

#include "test.hpp"

namespace t {
std::vector<Case>& registry() {
  static std::vector<Case> r;
  return r;
}
int& failures() {
  static int f = 0;
  return f;
}
}  // namespace t

int main(int argc, char** argv) {
  const char* filter = argc > 1 ? argv[1] : nullptr;
  int ran = 0, bad = 0;
  for (auto& c : t::registry()) {
    if (filter && !std::strstr(c.name, filter)) continue;
    const int before = t::failures();
    std::fprintf(stderr, "[ RUN  ] %s\n", c.name);
    c.fn();
    ++ran;
    if (t::failures() != before) {
      ++bad;
      std::fprintf(stderr, "[ FAIL ] %s\n", c.name);
    }
  }
  std::fprintf(stderr, "%d tests, %d failed\n", ran, bad);
  return bad == 0 ? 0 : 1;
}
