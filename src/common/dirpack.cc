#include "common/dirpack.h"

#include <fcntl.h>
#include <unistd.h>

#include "common/coding.h"
#include "common/crc32c.h"
#include "common/env.h"

namespace minietcd {
namespace dirpack {

static const char kMagic[8] = {'M', 'E', 'P', 'K', '0', '0', '0', '1'};

Status Pack(const std::string& src_dir, const std::string& dest_file) {
  std::vector<std::string> names;
  Status s = env::ListDir(src_dir, &names);
  if (!s.ok()) return s;

  std::string tmp = dest_file + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) return env::IOErr("open " + tmp);

  auto write_all = [&](std::string_view data) -> Status {
    const char* p = data.data();
    size_t left = data.size();
    while (left > 0) {
      ssize_t n = ::write(fd, p, left);
      if (n < 0) return env::IOErr("write pack");
      p += n;
      left -= n;
    }
    return Status::OK();
  };

  std::string header(kMagic, 8);
  PutFixed32(&header, static_cast<uint32_t>(names.size()));
  s = write_all(header);

  for (const auto& name : names) {
    if (!s.ok()) break;
    std::string data;
    s = env::ReadFileToString(src_dir + "/" + name, &data);
    if (!s.ok()) break;
    std::string meta;
    PutLengthPrefixed(&meta, name);
    PutFixed64(&meta, data.size());
    PutFixed32(&meta, crc32c::Mask(crc32c::Value(data.data(), data.size())));
    s = write_all(meta);
    if (s.ok()) s = write_all(data);
  }
  if (s.ok() && ::fsync(fd) != 0) s = env::IOErr("fsync pack");
  ::close(fd);
  if (!s.ok()) {
    env::RemoveFile(tmp);
    return s;
  }
  if (::rename(tmp.c_str(), dest_file.c_str()) != 0) return env::IOErr("rename pack");
  size_t slash = dest_file.find_last_of('/');
  return env::FsyncDir(slash == std::string::npos ? "." : dest_file.substr(0, slash));
}

Status Unpack(const std::string& src_file, const std::string& dest_dir) {
  std::string data;
  Status s = env::ReadFileToString(src_file, &data);
  if (!s.ok()) return s;
  if (data.size() < 12 || memcmp(data.data(), kMagic, 8) != 0)
    return Status::Corruption("bad snapshot pack magic");

  s = env::CreateDirs(dest_dir);
  if (!s.ok()) return s;

  uint32_t count = DecodeFixed32(data.data() + 8);
  std::string_view in(data);
  in.remove_prefix(12);
  for (uint32_t i = 0; i < count; i++) {
    std::string_view name;
    if (!GetLengthPrefixed(&in, &name) || in.size() < 12)
      return Status::Corruption("truncated pack entry header");
    uint64_t size = DecodeFixed64(in.data());
    uint32_t crc = crc32c::Unmask(DecodeFixed32(in.data() + 8));
    in.remove_prefix(12);
    if (in.size() < size) return Status::Corruption("truncated pack entry body");
    std::string_view body(in.data(), size);
    if (crc32c::Value(body.data(), body.size()) != crc)
      return Status::Corruption("pack entry crc mismatch: " + std::string(name));
    // Reject path tricks: entries must be plain file names.
    if (name.find('/') != std::string_view::npos || name == "." || name == "..")
      return Status::Corruption("bad pack entry name");
    s = env::WriteFileAtomic(dest_dir + "/" + std::string(name), std::string(body));
    if (!s.ok()) return s;
    in.remove_prefix(size);
  }
  return env::FsyncDir(dest_dir);
}

}  // namespace dirpack
}  // namespace minietcd
