// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <future>
#include <hivedb/quorum.hpp>
#include <iostream>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
namespace {
using namespace hivedb;
using namespace hivedb::quorum;
using namespace std::chrono_literals;
using Path = std::filesystem::path;
void check(bool ok, const char *what) {
  if (!ok)
    throw std::runtime_error(what);
}
template <class F> void reject(Errc code, F operation) {
  try {
    operation();
  } catch (const Error &e) {
    if (e.code() == code)
      return;
    throw;
  }
  throw std::runtime_error("operation should have failed");
}
void run(const Path &root, const Transport &primary, const Transport &second,
         const Transport &third) {
  const Group g{"election", 41, 9, 777, 2};
  auto wrong = primary;
  wrong.ca.clear();
  reject(Errc::invalid_input, [&] { Replica::provision(g, wrong); });
  wrong = primary;
  wrong.endpoint = "https://192.0.2.1";
  reject(Errc::invalid_input, [&] { Replica::provision(g, wrong); });
  wrong.endpoint = "http://127.0.0.1:2379";
  reject(Errc::invalid_input, [&] { Replica::provision(g, wrong); });
  wrong.loopback_test_only = false;
  reject(Errc::invalid_input, [&] { Replica::provision(g, wrong); });
  Replica::provision(g, primary);
  reject(Errc::conflict, [&] { Replica::provision(g, third); });
  reject(Errc::invalid_input, [&] { Replica bad(g, third, 4, root / "4"); });
  auto wrong_group = g;
  wrong_group.file_id++;
  reject(Errc::corrupt,
         [&] { Replica bad(wrong_group, primary, 1, root / "unbound"); });
  check(!std::filesystem::exists(root / "unbound"),
        "unbound replica created a file");
  Replica a(g, primary, 1, root / "a"), b(g, second, 2, root / "b");
  auto c = std::make_unique<Replica>(g, third, 3, root / "c");
  auto contest = std::async(std::launch::async, [&] { return a.poll(); });
  const auto status_b = b.poll();
  const auto status_a = contest.get();
  check(bool(status_a.writer) != bool(status_b.writer), "split election");
  auto &owner = status_a.writer ? a : b;
  auto &other = status_a.writer ? b : a;
  const auto term = status_a.writer ? *status_a.writer : *status_b.writer;
  const auto empty = status_a.confirmed;
  check(term.term == 1 && !empty.generation && !c->poll().writer,
        "original election");
  std::vector<Row> rows;
  for (std::int64_t i = 1; i <= 2048; ++i)
    rows.push_back({static_cast<std::uint64_t>(i), -i, i % 13,
                    i == 2048 ? INT64_MIN : INT64_MAX});
  reject(Errc::stale_head, [&] { other.propose(term, empty, 9, rows); });
  auto oversized = rows;
  oversized.push_back({2049, 0, 0, 0});
  reject(Errc::capacity, [&] { owner.propose(term, empty, 9, oversized); });
  auto broken = rows;
  broken.back().arrival_seq++;
  reject(Errc::invalid_input, [&] { owner.propose(term, empty, 9, broken); });
  owner.propose(term, empty, 9, rows);
  check(owner.poll().pending && !owner.resolve(9), "single copy acknowledged");
  owner.propose(term, empty, 9, rows);
  broken = rows;
  broken.back().value++;
  reject(Errc::conflict, [&] { owner.propose(term, empty, 9, broken); });
  reject(Errc::busy, [&] { owner.propose(term, empty, 10, rows); });
  (void)other.poll(false);
  const auto first = owner.poll();
  const auto receipt = other.resolve(9);
  check(receipt && receipt->last_seq == 2048 &&
            first.confirmed.root == receipt->root && first.writer == term &&
            !first.pending,
        "second vote");
  const Row last{2049, -1, 5, 8};
  const auto tail = std::span{&last, 1};
  owner.propose(term, first.confirmed, 10, tail);
  (void)owner.poll();
  check(!owner.resolve(10), "stale peer vote advanced pending head");
  // Leave the elected writer alive but stop its renewals. The competing node
  // must recover the intent and acquire a new term before writing anything.
  auto limit = std::chrono::steady_clock::now() + 12s;
  auto next = other.poll();
  while (!next.writer && std::chrono::steady_clock::now() < limit) {
    std::this_thread::sleep_for(50ms);
    next = other.poll();
  }
  check(next.writer && next.writer->term > term.term && next.pending &&
            !other.resolve(10),
        "old term vote reused or failed to promote");
  reject(Errc::stale_head,
         [&] { owner.propose(term, first.confirmed, 10, tail); });
  const auto follower = c->poll(false);
  check(!follower.writer && follower.pending, "wrong follower state");
  const auto advanced = other.poll();
  check(advanced.confirmed.generation == 2 && other.resolve(10) &&
            !advanced.pending,
        "handoff");
  other.propose(*next.writer, empty, 9, rows);
  check(other.resolve(9) == receipt &&
            other.poll().confirmed == advanced.confirmed,
        "old request changed");
  reject(Errc::conflict,
         [&] { other.propose(*next.writer, empty, 9, broken); });
  reject(Errc::stale_head,
         [&] { other.propose(*next.writer, first.confirmed, 11, tail); });
  check(!owner.poll().writer && owner.resolve(10) == other.resolve(10),
        "stale writer rejoined incorrectly");
  c.reset();
  auto forged = advanced.confirmed;
  forged.root.front() ^= 1;
  reject(Errc::stale_head,
         [&] { Replica invalid(g, third, 3, root / "c", forged); });
  reject(Errc::stale_head,
         [&] { Replica invalid(g, third, 3, root / "missing", forged); });
  auto wrong_prefix = first.confirmed;
  wrong_prefix.last_seq--;
  reject(Errc::stale_head,
         [&] { Replica invalid(g, third, 3, root / "missing", wrong_prefix); });
  check(!std::filesystem::exists(root / "missing"),
        "floor conflict mutated the replica");
  forged.generation++;
  reject(Errc::stale_head,
         [&] { Replica invalid(g, third, 3, root / "ahead", forged); });
  check(!std::filesystem::exists(root / "ahead"), "rollback created a file");
  {
    Replica restart(g, third, 3, root / "c", first.confirmed);
    check(restart.resolve(9) == receipt, "existing replica restart");
  }
  {
    Replica rebuild(g, third, 3, root / "replacement", advanced.confirmed);
    check(rebuild.resolve(9) == receipt &&
              rebuild.resolve(10) == other.resolve(10),
          "empty replica rebuild");
  }
  const auto local = open_snapshot(root / "replacement");
  // Reproduce a full second payload without its alternate slot, then also
  // test a partial payload. Neither may be served until the input is replayed.
  for (auto bytes : {std::uintmax_t(123), std::uintmax_t(69632)}) {
    auto interrupted = root / ("torn-" + std::to_string(bytes));
    create(interrupted, 41, 9, 777);
    check(append(interrupted, 777, {}, 9, rows) == receipt,
          "seed interrupted file");
    auto offset = std::filesystem::file_size(interrupted);
    std::ifstream source(root / "replacement", std::ios::binary);
    source.seekg(static_cast<std::streamoff>(offset));
    std::string suffix(bytes, '\0');
    check(bool(source.read(suffix.data(), suffix.size())), "staging suffix");
    {
      std::ofstream f(interrupted, std::ios::binary | std::ios::app);
      check(bool(f.write(suffix.data(), suffix.size())), "interrupted payload");
    }
    {
      Replica repaired(g, third, 3, interrupted, first.confirmed);
      check(repaired.resolve(10) == other.resolve(10), "interrupted replay");
    }
    check(std::filesystem::file_size(interrupted) ==
                  std::filesystem::file_size(root / "replacement") &&
              open_snapshot(interrupted).root() == local.root(),
          "unexpected repaired image");
    {
      std::ofstream f(interrupted, std::ios::binary | std::ios::app);
      f.put('x');
    }
    reject(Errc::outcome_unknown,
           [&] { Replica invalid(g, third, 3, interrupted); });
  }
  check(local.root() == advanced.confirmed.root &&
            local.rows().back() == last &&
            std::ranges::equal(local.rows().first(rows.size()), rows),
        "rebuilt content");
  auto divergent = root / "divergent";
  create(divergent, 41, 9, 777);
  const auto wrong_tip = append(divergent, 777, {}, 9, broken);
  reject(Errc::conflict, [&] { Replica bad(g, third, 3, divergent); });
  check(open_snapshot(divergent).root() == wrong_tip.root,
        "changed conflicting history");
  auto pid = ::fork();
  check(pid >= 0, "fork");
  if (!pid) {
    try {
      (void)other.poll();
    } catch (const Error &e) {
      ::_exit(e.code() == Errc::outcome_unknown ? 0 : 2);
    }
    ::_exit(1);
  }
  int status{};
  check(::waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
            WEXITSTATUS(status) == 0,
        "inherited lease");
  std::cout
      << "PASS election race, lease fencing, unconfirmed intent, two matching "
         "votes, exact historical retry, restart, replacement and divergence\n";
}
} // namespace
int main(int argc, char **argv) try {
  if (argc != 7 || !std::getenv("HIVEDB_QUORUM_LAB"))
    return 2;
  auto endpoint = [](const char *origin) {
    return Transport{origin, "ca.crt", "client.crt", "client.key", 2000, true};
  };
  run(".", endpoint(argv[1]), endpoint(argv[2]), endpoint(argv[3]));
  return 0;
} catch (const std::exception &e) {
  std::cerr << e.what() << '\n';
  return 1;
}
