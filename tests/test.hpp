#pragma once
// Tiny test harness: TEST(name) { CHECK(...); CHECK_EQ(a, b); }
#include <cstdio>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace t {

struct Case {
  const char* name;
  std::function<void()> fn;
};
std::vector<Case>& registry();
int& failures();

struct Registrar {
  Registrar(const char* n, std::function<void()> f) { registry().push_back({n, std::move(f)}); }
};

template <class T>
std::string show(const T& v) {
  std::ostringstream os;
  os << v;
  return os.str();
}

}  // namespace t

#define TEST(name)                                       \
  static void test_##name();                             \
  static t::Registrar reg_##name(#name, test_##name);    \
  static void test_##name()

#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) {                                                               \
      ++t::failures();                                                           \
      std::fprintf(stderr, "  FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);     \
    }                                                                            \
  } while (0)

#define CHECK_EQ(a, b)                                                                              \
  do {                                                                                              \
    auto va_ = (a);                                                                               \
    auto vb_ = (b);                                                                               \
    if (!(va_ == vb_)) {                                                                            \
      ++t::failures();                                                                              \
      std::fprintf(stderr, "  FAIL %s:%d: %s == %s\n    left:  %s\n    right: %s\n", __FILE__,      \
                   __LINE__, #a, #b, t::show(va_).c_str(), t::show(vb_).c_str());                   \
    }                                                                                               \
  } while (0)
