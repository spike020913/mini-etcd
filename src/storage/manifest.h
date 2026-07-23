#pragma once

// Manifest: the authoritative record of which SSTables are live at which
// level, plus engine counters. mini-etcd rewrites the full manifest on every
// version change (flush/compaction) and swaps it in with an atomic rename —
// simpler than LevelDB's incremental VersionEdit log, and cheap at our file
// counts (tens of files, not tens of thousands).
//
// Crash safety: files are first written and fsynced, then the manifest that
// references them is atomically replaced. A crash in between leaves orphan
// .sst files, which Open() garbage-collects.

#include <cstdint>
#include <string>
#include <vector>

#include "common/status.h"

namespace minietcd {

constexpr int kNumLevels = 7;

struct FileMeta {
  uint64_t number = 0;
  uint64_t file_size = 0;
  uint64_t entries = 0;
  std::string min_ukey, max_ukey;  // inclusive user-key range
};

struct ManifestData {
  std::vector<FileMeta> levels[kNumLevels];
  uint64_t next_file_number = 1;
  uint64_t last_sequence = 0;

  uint64_t TotalFiles() const {
    uint64_t n = 0;
    for (const auto& l : levels) n += l.size();
    return n;
  }
};

// Serializes to <dir>/MANIFEST (atomic replace). Load returns NotFound if
// no manifest exists (fresh database).
Status SaveManifest(const std::string& dir, const ManifestData& m);
Status LoadManifest(const std::string& dir, ManifestData* m);

}  // namespace minietcd
