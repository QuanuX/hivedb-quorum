// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <hivedb/quorum.hpp>

namespace hivedb::quorum::detail {
struct Condition {
  std::string key;
  std::optional<std::string> value; // nullopt requires an absent key
};
struct Put {
  std::string key, value;
  std::int64_t lease{};
};
// Keys and values are arbitrary binary strings. Exact linearizable reads.
// No retries of uncertain mutations. Throw hivedb::Error on transport failures.
class Etcd {
public:
  explicit Etcd(const Transport &);
  ~Etcd();
  Etcd(const Etcd &) = delete;
  Etcd &operator=(const Etcd &) = delete;
  std::optional<std::string> get(const std::string &key);
  bool txn(const std::vector<Condition> &, const std::vector<Put> &);
  std::int64_t grant(unsigned seconds);
private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
} // namespace hivedb::quorum::detail
