#pragma once

// Thin POSIX filesystem helpers shared by the storage engine and raft.
// Durability-sensitive call sites are explicit about fsync of both the file
// and its parent directory (rename is only durable after the dir fsync).

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "common/status.h"

namespace minietcd {
namespace env {

inline Status IOErr(const std::string& ctx) {
  return Status::IOError(ctx + ": " + std::strerror(errno));
}

inline bool FileExists(const std::string& path) {
  struct stat st;
  return ::stat(path.c_str(), &st) == 0;
}

inline int64_t FileSize(const std::string& path) {
  struct stat st;
  if (::stat(path.c_str(), &st) != 0) return -1;
  return st.st_size;
}

inline Status CreateDirIfMissing(const std::string& dir) {
  if (::mkdir(dir.c_str(), 0755) == 0 || errno == EEXIST) return Status::OK();
  return IOErr("mkdir " + dir);
}

// mkdir -p
inline Status CreateDirs(const std::string& dir) {
  std::string cur;
  for (size_t i = 0; i < dir.size(); i++) {
    cur += dir[i];
    if (dir[i] == '/' || i + 1 == dir.size()) {
      if (cur != "/" && !cur.empty()) {
        Status s = CreateDirIfMissing(cur);
        if (!s.ok()) return s;
      }
    }
  }
  return Status::OK();
}

inline Status ListDir(const std::string& dir, std::vector<std::string>* out) {
  out->clear();
  DIR* d = ::opendir(dir.c_str());
  if (d == nullptr) return IOErr("opendir " + dir);
  struct dirent* e;
  while ((e = ::readdir(d)) != nullptr) {
    std::string name = e->d_name;
    if (name != "." && name != "..") out->push_back(name);
  }
  ::closedir(d);
  return Status::OK();
}

inline Status RemoveFile(const std::string& path) {
  if (::unlink(path.c_str()) != 0 && errno != ENOENT) return IOErr("unlink " + path);
  return Status::OK();
}

inline Status RemoveDirRecursive(const std::string& dir) {
  std::vector<std::string> names;
  if (!FileExists(dir)) return Status::OK();
  Status s = ListDir(dir, &names);
  if (!s.ok()) return s;
  for (const auto& n : names) {
    std::string p = dir + "/" + n;
    struct stat st;
    if (::stat(p.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
      s = RemoveDirRecursive(p);
    } else {
      s = RemoveFile(p);
    }
    if (!s.ok()) return s;
  }
  if (::rmdir(dir.c_str()) != 0) return IOErr("rmdir " + dir);
  return Status::OK();
}

inline Status FsyncDir(const std::string& dir) {
  int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd < 0) return IOErr("open dir " + dir);
  Status s = Status::OK();
  if (::fsync(fd) != 0) s = IOErr("fsync dir " + dir);
  ::close(fd);
  return s;
}

inline Status ReadFileToString(const std::string& path, std::string* out) {
  out->clear();
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) return IOErr("open " + path);
  char buf[1 << 16];
  ssize_t n;
  while ((n = ::read(fd, buf, sizeof(buf))) > 0) out->append(buf, n);
  Status s = (n < 0) ? IOErr("read " + path) : Status::OK();
  ::close(fd);
  return s;
}

// Durable atomic replace: write tmp, fsync, rename over target, fsync dir.
inline Status WriteFileAtomic(const std::string& path, const std::string& data) {
  std::string tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) return IOErr("open " + tmp);
  const char* p = data.data();
  size_t left = data.size();
  while (left > 0) {
    ssize_t n = ::write(fd, p, left);
    if (n < 0) {
      ::close(fd);
      return IOErr("write " + tmp);
    }
    p += n;
    left -= n;
  }
  if (::fsync(fd) != 0) {
    ::close(fd);
    return IOErr("fsync " + tmp);
  }
  ::close(fd);
  if (::rename(tmp.c_str(), path.c_str()) != 0) return IOErr("rename " + tmp);
  size_t slash = path.find_last_of('/');
  return FsyncDir(slash == std::string::npos ? "." : path.substr(0, slash));
}

// Hard link if possible (same filesystem), else copy. Used by Checkpoint().
inline Status LinkOrCopy(const std::string& src, const std::string& dst) {
  if (::link(src.c_str(), dst.c_str()) == 0) return Status::OK();
  std::string data;
  Status s = ReadFileToString(src, &data);
  if (!s.ok()) return s;
  return WriteFileAtomic(dst, data);
}

}  // namespace env
}  // namespace minietcd
