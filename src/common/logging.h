#pragma once

#include <cstdarg>
#include <cstdio>
#include <ctime>
#include <sys/time.h>

namespace minietcd {
namespace log_internal {

enum Level { kDebug = 0, kInfo = 1, kWarn = 2, kError = 3 };

// Global minimum level; settable via --log-level or MINIETCD_LOG env.
inline int& MinLevel() {
  static int level = kInfo;
  return level;
}

inline void Logv(int level, const char* file, int line, const char* fmt, ...) {
  if (level < MinLevel()) return;
  static const char* names[] = {"DBG", "INF", "WRN", "ERR"};
  struct timeval tv;
  gettimeofday(&tv, nullptr);
  struct tm tm_buf;
  localtime_r(&tv.tv_sec, &tm_buf);
  char msg[1024];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(msg, sizeof(msg), fmt, ap);
  va_end(ap);
  // Single fprintf so lines from concurrent threads do not interleave.
  fprintf(stderr, "%02d:%02d:%02d.%03d %s %s:%d] %s\n", tm_buf.tm_hour, tm_buf.tm_min,
          tm_buf.tm_sec, static_cast<int>(tv.tv_usec / 1000), names[level], file, line, msg);
}

}  // namespace log_internal
}  // namespace minietcd

#define MLOG_DEBUG(...) \
  ::minietcd::log_internal::Logv(::minietcd::log_internal::kDebug, __FILE__, __LINE__, __VA_ARGS__)
#define MLOG_INFO(...) \
  ::minietcd::log_internal::Logv(::minietcd::log_internal::kInfo, __FILE__, __LINE__, __VA_ARGS__)
#define MLOG_WARN(...) \
  ::minietcd::log_internal::Logv(::minietcd::log_internal::kWarn, __FILE__, __LINE__, __VA_ARGS__)
#define MLOG_ERROR(...) \
  ::minietcd::log_internal::Logv(::minietcd::log_internal::kError, __FILE__, __LINE__, __VA_ARGS__)
