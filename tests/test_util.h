#pragma once

// Minimal test harness (no external deps): TEST(name) registers a case,
// ASSERT_* macros abort the process with a location on failure, and each
// test binary defines main() via RUN_ALL_TESTS_MAIN().

#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common/env.h"

namespace testing_internal {

struct TestCase {
  const char* name;
  std::function<void()> fn;
};

inline std::vector<TestCase>& Tests() {
  static std::vector<TestCase> tests;
  return tests;
}

struct Registrar {
  Registrar(const char* name, std::function<void()> fn) { Tests().push_back({name, fn}); }
};

template <typename T>
std::string Repr(const T& v) {
  std::ostringstream os;
  os << v;
  return os.str();
}

inline int RunAll(int argc, char** argv) {
  const char* filter = argc > 1 ? argv[1] : nullptr;
  int ran = 0;
  for (auto& t : Tests()) {
    if (filter && std::string(t.name).find(filter) == std::string::npos) continue;
    fprintf(stderr, "[ RUN  ] %s\n", t.name);
    auto start = std::chrono::steady_clock::now();
    t.fn();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - start)
                  .count();
    fprintf(stderr, "[  OK  ] %s (%lldms)\n", t.name, static_cast<long long>(ms));
    ran++;
  }
  fprintf(stderr, "[ DONE ] %d test(s) passed\n", ran);
  return ran == 0 ? 1 : 0;
}

// Fresh scratch directory per test.
inline std::string TempDir(const std::string& name) {
  std::string dir = "./test-tmp/" + name + "-" + std::to_string(::getpid());
  minietcd::env::RemoveDirRecursive(dir);
  minietcd::env::CreateDirs(dir);
  return dir;
}

// Polls `pred` until true or timeout; returns whether it became true.
inline bool WaitFor(const std::function<bool()>& pred, int timeout_ms) {
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return pred();
}

}  // namespace testing_internal

#define TEST(name)                                                          \
  static void test_##name();                                                \
  static ::testing_internal::Registrar reg_##name(#name, test_##name);      \
  static void test_##name()

#define FAIL_AT(msg)                                                        \
  do {                                                                      \
    fprintf(stderr, "[ FAIL ] %s:%d: %s\n", __FILE__, __LINE__, msg);       \
    ::abort();                                                              \
  } while (0)

#define ASSERT_TRUE(x)                                                      \
  do {                                                                      \
    if (!(x)) FAIL_AT("expected true: " #x);                                \
  } while (0)

#define ASSERT_FALSE(x)                                                     \
  do {                                                                      \
    if (x) FAIL_AT("expected false: " #x);                                  \
  } while (0)

#define ASSERT_EQ(a, b)                                                     \
  do {                                                                      \
    auto va = (a);                                                          \
    auto vb = (b);                                                          \
    if (!(va == vb)) {                                                      \
      std::string m = std::string("expected " #a " == " #b " ; got ") +     \
                      ::testing_internal::Repr(va) + " vs " +               \
                      ::testing_internal::Repr(vb);                         \
      FAIL_AT(m.c_str());                                                   \
    }                                                                       \
  } while (0)

#define ASSERT_OK(s)                                                        \
  do {                                                                      \
    auto st = (s);                                                          \
    if (!st.ok()) FAIL_AT(("status not ok: " + st.ToString()).c_str());     \
  } while (0)

#define RUN_ALL_TESTS_MAIN()                                                \
  int main(int argc, char** argv) { return ::testing_internal::RunAll(argc, argv); }
