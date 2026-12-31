// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include "etcd.hpp"
#include <algorithm>
#include <bit>
#include <chrono>
#include <fstream>
#include <limits>
#include <unistd.h>

namespace hivedb::quorum {
namespace {
using U = std::uint64_t;
using I = std::int64_t;
using Clock = std::chrono::steady_clock;
using Bytes = std::string;
using View = std::string_view;
using Path = std::filesystem::path;
using detail::Etcd;

// One native 64 KiB chunk plus one 4 KiB footer per entry. Stay below
// all three beta limits regardless of the sequence of smaller batches.
constexpr U batch_limit = 2048, entry_limit = 900;

void require(bool valid, Errc code, const char *why) {
  if (!valid)
    throw Error(code, why);
}
void valid(bool ok) { require(ok, Errc::corrupt, "invalid quorum history"); }

Bytes prefix(const Group &g) {
  require(g.file_id && g.stream && g.epoch && !g.name.empty() &&
              g.name.size() <= 96 && g.ttl_seconds >= 2 &&
              g.ttl_seconds <= 300 &&
              g.name.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklm"
                                       "nopqrstuvwxyz0123456789_-") ==
                  std::string::npos,
          Errc::invalid_input, "invalid quorum identity or lease duration");
  return "/hivedb/v1/" + g.name + "/";
}
MirrorHead genesis(const Group &g) {
  return {g.file_id, g.stream, g.epoch, 0, 0, {}};
}
struct Output {
  Bytes data;
  void word(U x) {
    for (unsigned i = 0; i < 8; ++i)
      data.push_back(
          std::bit_cast<char>(static_cast<unsigned char>(x >> (i * 8))));
  }
  void session(Session t) {
    word(t.node);
    word(t.term);
  }
  void head(const MirrorHead &h) {
    word(h.file_id);
    word(h.stream);
    word(h.epoch);
    word(h.generation);
    word(h.last_seq);
    data.append(reinterpret_cast<const char *>(h.root.data()), h.root.size());
  }
};
struct Input {
  View rest;
  U word() {
    valid(rest.size() >= 8);
    U x = 0;
    for (unsigned i = 0; i < 8; ++i)
      x |= U(static_cast<unsigned char>(rest[i])) << (i * 8);
    rest.remove_prefix(8);
    return x;
  }
  MirrorHead head() {
    MirrorHead h{word(), word(), word(), word(), word(), {}};
    valid(rest.size() >= h.root.size());
    std::copy_n(rest.begin(), h.root.size(), h.root.begin());
    rest.remove_prefix(h.root.size());
    return h;
  }
};

struct State {
  Session owner{};
  MirrorHead confirmed{};
  U pending{};
};
Bytes encode(const Group &g, const State &state) {
  Output out{"HQS1"};
  out.word(g.ttl_seconds);
  out.session(state.owner);
  out.head(state.confirmed);
  out.word(state.pending);
  return out.data;
}
State decode_state(const Group &g, const Bytes &raw) {
  valid(raw.starts_with("HQS1"));
  Input in{View(raw).substr(4)};
  require(in.word() == g.ttl_seconds, Errc::conflict,
          "inconsistent lease duration");
  State state{{in.word(), in.word()}, in.head(), in.word()};
  const auto &h = state.confirmed;
  require(g.stream == h.stream && g.epoch == h.epoch && g.file_id == h.file_id,
          Errc::conflict, "capture identity mismatch");
  valid(in.rest.empty() && h.generation <= entry_limit &&
        h.last_seq <= Limits{}.max_rows && h.last_seq >= h.generation &&
        (h.generation || h == genesis(g)) && state.owner.node <= 3 &&
        (state.owner.node != 0) == (state.owner.term != 0) &&
        (state.owner.term || (!state.pending && !h.generation)) &&
        (!state.pending || h.generation < entry_limit));
  return state;
}
Bytes token(Session writer) {
  Output out{"HQT1"};
  out.session(writer);
  return out.data;
}
Bytes vote(Session writer, const MirrorHead &tip) {
  Output out{"HQV1"};
  out.session(writer);
  out.head(tip);
  return out.data;
}

void check_rows(const MirrorHead &h, U id, std::span<const Row> rows) {
  require(id && !rows.empty(), Errc::invalid_input, "missing request or rows");
  require(h.generation < entry_limit && rows.size() <= batch_limit &&
              h.last_seq <= Limits{}.max_rows - rows.size(),
          Errc::capacity, "rotate the quorum capture or split the batch");
  for (U i = 0; i < rows.size(); ++i)
    require(rows[i].arrival_seq == h.last_seq + i + 1, Errc::invalid_input,
            "noncontiguous arrival sequence");
}
Bytes command(const MirrorHead &h, U id, std::span<const Row> rows) {
  check_rows(h, id, rows);
  Output out{"HQC1"};
  out.head(h);
  out.word(id);
  out.word(rows.size());
  for (const auto &r : rows) {
    out.word(r.arrival_seq);
    out.word(U(r.ingress_ns));
    out.word(U(r.exchange_ns));
    out.word(U(r.value));
  }
  return out.data;
}
struct Batch {
  U id;
  std::vector<Row> rows;
};
Batch batch(const MirrorHead &expected, const Bytes &raw) {
  valid(raw.starts_with("HQC1"));
  Input in{View(raw).substr(4)};
  valid(in.head() == expected);
  Batch b{in.word(), {}};
  const U size = in.word();
  valid(size && size <= batch_limit && in.rest.size() == size * 32);
  b.rows.reserve(size);
  while (!in.rest.empty())
    b.rows.push_back({in.word(), std::bit_cast<I>(in.word()),
                      std::bit_cast<I>(in.word()),
                      std::bit_cast<I>(in.word())});
  check_rows(expected, b.id, b.rows);
  return b;
}
Snapshot image(const Path &file, U journal_tip) {
  std::ifstream f(file, std::ios::binary | std::ios::ate);
  const auto size = f.tellg();
  valid(size > 0 && size <= std::streamoff(Limits{}.max_bytes));
  std::vector<std::uint8_t> data(static_cast<std::size_t>(size));
  f.seekg(0);
  require(bool(f.read(reinterpret_cast<char *>(data.data()), size)) &&
              f.peek() == std::char_traits<char>::eof(),
          Errc::io, "short replica read");
  auto s = decode(data);
  valid(s.version() == 2 && !s.degraded() && s.generation() <= entry_limit);
  // This profile uses exactly one minimum-size D02 chunk and footer per
  // command. A crash between payload sync and slot publication can leave a
  // suffix. Only the next already chosen entry may overwrite that suffix.
  constexpr U extent = 65536 + 4096, slots = 8192;
  const U published = slots + s.generation() * extent;
  valid(data.size() >= published);
  if (data.size() != published) {
    require(data.size() - published <= extent && s.generation() < journal_tip,
            Errc::outcome_unknown, "unanchored replica suffix");
    s = decode_exact(std::span(data).first(published));
    valid(s.version() == 2 && !s.degraded());
  }
  return s;
}
} // namespace

void Replica::provision(const Group &group, const Transport &transport) {
  const auto dir = prefix(group);
  Etcd db(transport);
  const auto empty = encode(group, {{}, genesis(group), 0});
  require(db.txn({{dir + "state", {}},
                  {dir + "active", {}},
                  {dir + "entry/1", {}},
                  {dir + "genesis", {}}},
                 {{dir + "genesis", empty}, {dir + "state", empty}}),
          Errc::conflict, "group already initialized");
}

struct Replica::Impl {
  const pid_t pid = ::getpid();
  const Group group;
  const Bytes dir;
  const unsigned node;
  Etcd db;
  std::unique_ptr<AppendSession> native;
  std::vector<Receipt> log;
  U floor{};
  std::optional<Session> owned;
  Clock::time_point refresh{};
  Bytes last_vote;

  Bytes entry(U seq) const { return dir + "entry/" + std::to_string(seq); }
  Bytes ready(U id) const { return dir + "ready/" + std::to_string(id); }
  Bytes need(const Bytes &key) {
    auto value = db.get(key);
    require(value.has_value(), Errc::corrupt, "missing quorum key");
    return std::move(*value);
  }
  MirrorHead head(U gen) const {
    valid(gen <= log.size());
    auto h = genesis(group);
    if (gen) {
      const auto &r = log[gen - 1];
      h.generation = r.generation;
      h.root = r.root;
      h.last_seq = r.last_seq;
    }
    return h;
  }
  void process() const {
    require(pid == ::getpid() && native, Errc::outcome_unknown,
            "reopen the replica");
  }
  State state() {
    process();
    auto s = decode_state(group, need(dir + "state"));
    require(s.confirmed.generation >= floor, Errc::stale_head,
            "quorum history rolled back");
    return s;
  }
  void remember(const Receipt &r, const Batch &b) {
    valid(r.generation == log.size() + 1 && r.request_id == b.id &&
          r.first_seq == b.rows.front().arrival_seq &&
          r.last_seq == b.rows.back().arrival_seq);
    log.push_back(r);
  }
  Receipt publish(const MirrorHead &parent, const Batch &b) {
    try {
      return native->append(parent.root, b.id, b.rows);
    } catch (...) {
      native.reset();
      throw;
    }
  }
  // A chosen entry is immutable, even if its proposer has disappeared.
  // A locally materialized pending tip is never a read or ack frontier.
  void follow(const State &s) {
    const U n = s.confirmed.generation;
    const U tip = n + U(s.pending != 0);
    require(log.size() <= tip, Errc::stale_head, "local file ahead of journal");
    while (log.size() < tip) {
      const auto parent = head(log.size());
      if (log.size() == n)
        valid(parent == s.confirmed);
      auto b = batch(parent, need(entry(log.size() + 1)));
      if (log.size() == n)
        valid(b.id == s.pending);
      const auto r = publish(parent, b);
      remember(r, b);
    }
    require(head(n) == s.confirmed, Errc::conflict,
            "confirmed receipt mismatch");
    if (s.pending)
      valid(log.back().request_id == s.pending);
    floor = n;
  }

  Impl(const Group &g, const Transport &t, unsigned id, const Path &file,
       const std::optional<MirrorHead> &minimum)
      : group(g), dir(prefix(g)), node(id), db(t) {
    require(node >= 1 && node <= 3, Errc::invalid_input,
            "expected member 1, 2 or 3");
    valid(need(dir + "genesis") == encode(group, {{}, genesis(group), 0}));
    const auto initial = decode_state(group, need(dir + "state"));
    if (minimum) {
      require(minimum->generation <= initial.confirmed.generation &&
                  minimum->stream == g.stream && minimum->epoch == g.epoch &&
                  minimum->file_id == g.file_id,
              Errc::stale_head, "acknowledged floor absent");
      // Authenticate the caller's floor before creating or extending a file.
      auto pinned = initial.confirmed;
      if (minimum->generation < pinned.generation) {
        const auto bytes = need(entry(minimum->generation + 1));
        valid(bytes.starts_with("HQC1"));
        pinned = Input{View(bytes).substr(4)}.head();
      }
      require(*minimum == pinned, Errc::stale_head,
              "acknowledged floor changed");
    }
    if (!std::filesystem::exists(file))
      create(file, g.stream, g.epoch, g.file_id);
    native = std::make_unique<AppendSession>(file, g.file_id);
    const auto existing =
        image(file, initial.confirmed.generation + U(initial.pending != 0));
    require(existing.file_id() == g.file_id && existing.stream() == g.stream &&
                existing.epoch() == g.epoch &&
                existing.generation() <=
                    initial.confirmed.generation + U(initial.pending != 0),
            Errc::conflict, "wrong or unanchored local history");
    log.reserve(entry_limit);
    for (const auto &r : existing.receipts()) {
      const auto parent = head(log.size());
      auto b = batch(parent, need(entry(log.size() + 1)));
      require(r.request_id == b.id && r.first_seq == parent.last_seq + 1 &&
                  r.last_seq == parent.last_seq + b.rows.size() &&
                  std::ranges::equal(
                      b.rows,
                      existing.rows().subspan(parent.last_seq, b.rows.size())),
              Errc::conflict, "divergent local replica");
      if (r.generation == existing.generation())
        valid(publish(parent, b) ==
              r); // Re-establish durability after a process crash.
      remember(r, b);
    }
    follow(initial);
    if (minimum)
      require(head(minimum->generation) == *minimum, Errc::stale_head,
              "acknowledged floor changed");
  }

  std::vector<detail::Condition> guard(const State &s) const {
    return {{dir + "state", encode(group, s)},
            {dir + "active", token(s.owner)}};
  }
  Status poll(bool eligible) {
    auto s = state();
    follow(s);
    auto leader = db.get(dir + "active");
    if (!leader || *leader != token(s.owner) || owned != s.owner)
      owned.reset();
    if (!leader && eligible) {
      require(s.owner.term < std::numeric_limits<U>::max(), Errc::capacity,
              "term exhausted");
      auto next = s;
      next.owner = {node, s.owner.term + 1};
      const auto now = Clock::now();
      const auto lease = db.grant(group.ttl_seconds);
      if (db.txn({{dir + "state", encode(group, s)}, {dir + "active", {}}},
                 {{dir + "state", encode(group, next)},
                  {dir + "active", token(next.owner), lease}})) {
        owned = next.owner;
        s = next;
        leader = token(next.owner);
        refresh = now + std::chrono::milliseconds(300 * group.ttl_seconds);
      }
    } else if (owned && Clock::now() >= refresh) {
      const auto now = Clock::now();
      const auto lease = db.grant(group.ttl_seconds);
      if (!db.txn(guard(s), {{dir + "active", token(s.owner), lease}})) {
        owned.reset();
        return {s.confirmed, {}, bool(s.pending)};
      }
      refresh = now + std::chrono::milliseconds(300 * group.ttl_seconds);
    }
    // Both durable replicas vote on the same native receipt in this term.
    // Votes are historical durability evidence, not a liveness oracle.
    if (s.pending && leader && *leader == token(s.owner)) {
      const auto tip = head(log.size());
      const auto ballot = vote(s.owner, tip);
      if (ballot != last_vote) {
        if (!db.txn(guard(s), {{ready(node), ballot}})) {
          owned.reset();
          return {s.confirmed, {}, true};
        }
        last_vote = ballot;
      }
      if (owned) {
        for (unsigned other = 1; other <= 3; ++other) {
          if (other == node || db.get(ready(other)) != ballot)
            continue;
          auto checks = guard(s);
          checks.push_back({ready(node), ballot});
          checks.push_back({ready(other), ballot});
          State final{s.owner, tip, 0};
          if (db.txn(checks, {{dir + "state", encode(group, final)}})) {
            s = final;
            floor = tip.generation;
          }
          break;
        }
      }
    }
    return {s.confirmed, owned, bool(s.pending)};
  }

  void propose(Session caller, const MirrorHead &parent, U id,
               std::span<const Row> rows) {
    const auto s = state();
    require(owned && *owned == caller && caller == s.owner, Errc::stale_head,
            "not the elected writer");
    follow(s);
    const auto bytes = command(parent, id, rows);
    const auto known = std::ranges::find(log, id, &Receipt::request_id);
    if (known != log.end()) {
      require(need(entry(known->generation)) == bytes, Errc::conflict,
              "changed request");
      require(db.get(dir + "active") == token(caller), Errc::stale_head,
              "expired writer");
      return;
    }
    require(!s.pending, Errc::busy, "resolve the pending command first");
    require(parent == s.confirmed, Errc::stale_head, "wrong parent");
    auto next = s;
    next.pending = id;
    const auto key = entry(parent.generation + 1);
    auto checks = guard(s);
    checks.push_back({key, {}});
    require(
        db.txn(checks, {{key, bytes}, {dir + "state", encode(group, next)}}),
        Errc::stale_head, "lease expired or quorum state changed");
  }

  std::optional<Receipt> resolve(U id) {
    require(id != 0, Errc::invalid_input, "zero request ID");
    auto s = state();
    follow(s);
    const auto found = std::ranges::find(log, id, &Receipt::request_id);
    if (found == log.end() || found->generation > s.confirmed.generation)
      return {};
    return *found;
  }
};

Replica::Replica(const Group &g, const Transport &t, unsigned node,
                 const Path &file, std::optional<MirrorHead> minimum)
    : impl_(std::make_unique<Impl>(g, t, node, file, minimum)) {}
Replica::~Replica() = default;
Status Replica::poll(bool eligible) { return impl_->poll(eligible); }
void Replica::propose(Session caller, const MirrorHead &parent, U id,
                      std::span<const Row> rows) {
  impl_->propose(caller, parent, id, rows);
}
std::optional<Receipt> Replica::resolve(U id) { return impl_->resolve(id); }
} // namespace hivedb::quorum
