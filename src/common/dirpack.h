#pragma once

// Packs a flat directory (an LSM checkpoint) into one file so raft can ship
// snapshots as a single sequential chunk stream, and unpacks it on the
// receiving follower.
//
// Format: "MEPK0001" | count(4) | count * [ name(lenpref) | size(8) |
//         crc32c(4) | bytes ]

#include <string>

#include "common/status.h"

namespace minietcd {
namespace dirpack {

Status Pack(const std::string& src_dir, const std::string& dest_file);
Status Unpack(const std::string& src_file, const std::string& dest_dir);

}  // namespace dirpack
}  // namespace minietcd
