// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <hivedb/mirrored_writer.hpp>
#include <string>
#include <vector>
namespace hivedb::quorum {
struct Transport {
  std::string endpoint;
  std::string ca, cert, key;
  unsigned timeout_ms{2000};
  bool loopback_test_only{}; // Restrict mTLS to numeric loopback endpoints.
};
struct Group {
  std::string name;
  std::uint64_t stream{}, epoch{}, file_id{};
  unsigned ttl_seconds{6};
};
struct Session {
  std::uint64_t node{}, term{};
  bool operator==(const Session &) const = default;
};
struct Status {
  MirrorHead confirmed;
  // Present only for this process's successful campaign. Advisory until CAS.
  std::optional<Session> writer;
  bool pending{};
};

// One trusted, single-threaded dispatcher per node, with a private D02 file.
// Use independent storage on nodes 1, 2 and 3. Only the quorum can pick a
// writer.
class Replica final {
public:
  static void provision(const Group &, const Transport &);
  Replica(const Group &, const Transport &, unsigned node,
          const std::filesystem::path &local_file,
          std::optional<MirrorHead> minimum = {});
  ~Replica();
  Replica(const Replica &) = delete;
  Replica &operator=(const Replica &) = delete;
  // Run repeatedly on each node. Set eligible=false for a follower-only
  // replica. A writer must stop polling and let its lease expire to relinquish
  // leadership.
  [[nodiscard]] Status poll(bool eligible = true);
  // Journals the exact input. No client acknowledgement until resolve succeeds.
  void propose(Session, const MirrorHead &parent, std::uint64_t request_id,
               std::span<const Row> rows);
  [[nodiscard]] std::optional<Receipt> resolve(std::uint64_t request_id);

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
} // namespace hivedb::quorum
