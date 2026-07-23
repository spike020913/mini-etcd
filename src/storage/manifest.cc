#include "storage/manifest.h"

#include <cstdio>
#include <sstream>

#include "common/env.h"

namespace minietcd {

namespace {

std::string ToHex(const std::string& s) {
  static const char* d = "0123456789abcdef";
  std::string out;
  out.reserve(s.size() * 2);
  for (unsigned char c : s) {
    out += d[c >> 4];
    out += d[c & 0xf];
  }
  return out.empty() ? "-" : out;
}

bool FromHex(const std::string& h, std::string* out) {
  out->clear();
  if (h == "-") return true;
  if (h.size() % 2 != 0) return false;
  auto val = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
  };
  for (size_t i = 0; i < h.size(); i += 2) {
    int hi = val(h[i]), lo = val(h[i + 1]);
    if (hi < 0 || lo < 0) return false;
    out->push_back(static_cast<char>((hi << 4) | lo));
  }
  return true;
}

}  // namespace

Status SaveManifest(const std::string& dir, const ManifestData& m) {
  std::ostringstream out;
  out << "minietcd-manifest v1\n";
  out << "next_file " << m.next_file_number << "\n";
  out << "last_seq " << m.last_sequence << "\n";
  for (int level = 0; level < kNumLevels; level++) {
    for (const auto& f : m.levels[level]) {
      out << "file " << level << " " << f.number << " " << f.file_size << " " << f.entries << " "
          << ToHex(f.min_ukey) << " " << ToHex(f.max_ukey) << "\n";
    }
  }
  return env::WriteFileAtomic(dir + "/MANIFEST", out.str());
}

Status LoadManifest(const std::string& dir, ManifestData* m) {
  std::string data;
  std::string path = dir + "/MANIFEST";
  if (!env::FileExists(path)) return Status::NotFound("no manifest");
  Status s = env::ReadFileToString(path, &data);
  if (!s.ok()) return s;

  *m = ManifestData();
  std::istringstream in(data);
  std::string line;
  if (!std::getline(in, line) || line != "minietcd-manifest v1")
    return Status::Corruption("bad manifest header");

  while (std::getline(in, line)) {
    if (line.empty()) continue;
    std::istringstream ls(line);
    std::string tok;
    ls >> tok;
    if (tok == "next_file") {
      ls >> m->next_file_number;
    } else if (tok == "last_seq") {
      ls >> m->last_sequence;
    } else if (tok == "file") {
      int level;
      FileMeta f;
      std::string min_hex, max_hex;
      ls >> level >> f.number >> f.file_size >> f.entries >> min_hex >> max_hex;
      if (ls.fail() || level < 0 || level >= kNumLevels)
        return Status::Corruption("bad manifest file line: " + line);
      if (!FromHex(min_hex, &f.min_ukey) || !FromHex(max_hex, &f.max_ukey))
        return Status::Corruption("bad manifest key hex");
      m->levels[level].push_back(std::move(f));
    } else {
      return Status::Corruption("unknown manifest token: " + tok);
    }
  }
  return Status::OK();
}

}  // namespace minietcd
