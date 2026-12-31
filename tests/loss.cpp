// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <hivedb/quorum.hpp>
#include <iostream>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace {
using namespace hivedb;
using namespace hivedb::quorum;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using U = std::uint64_t;
namespace fs = std::filesystem;
const Group group{"loss", 77, 1, 21, 3};
constexpr U width = 256, samples = 32, acknowledged = samples + 1,
            pending = acknowledged + 1, resumed = pending + 1;

void check(bool ok, const char *message) {
  if (!ok)
    throw std::runtime_error(message);
}
bool uncertain(const Error &e) {
  return e.code() == Errc::io || e.code() == Errc::outcome_unknown;
}
template <typename F>
void eventually(const char *message, F attempt,
                std::chrono::microseconds pause = 500us) {
  const auto until = Clock::now() + 20s;
  do {
    try {
      if (attempt())
        return;
    } catch (const Error &e) {
      if (!uncertain(e))
        throw;
    }
    std::this_thread::sleep_for(pause);
  } while (Clock::now() < until);
  throw std::runtime_error(message);
}
U micros(Clock::time_point begin) {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                               begin)
      .count();
}
std::array<Row, width> batch(U id) {
  std::array<Row, width> rows;
  for (U i = 0; i < width; ++i) {
    const U n = width * (id - 1) + i + 1;
    const auto t = static_cast<std::int64_t>(n);
    rows[i] = {n, t, t - t % 7 * 2, t % 37 - 18};
  }
  return rows;
}
// An independent native writer provides every expected receipt, including
// the reply the interrupted client never obtained.
Snapshot reference(const fs::path &file) {
  create(file, group.stream, group.epoch, group.file_id);
  Digest root{};
  for (U id = 1; id <= resumed; ++id)
    root = append(file, group.file_id, root, id, batch(id)).root;
  return open_snapshot(file);
}
MirrorHead head(const Snapshot &expected, U id) {
  return {group.file_id, group.stream,
          group.epoch,   id,
          id * width,    id ? expected.receipts()[id - 1].root : Digest{}};
}
void replay(const fs::path &file, const Snapshot &expected, U count) {
  auto image = open_snapshot(file);
  check(!image.degraded() && image.version() == 2 &&
            image.file_id() == group.file_id && image.epoch() == group.epoch &&
            image.stream() == group.stream && image.generation() == count &&
            image.root() == head(expected, count).root &&
            std::ranges::equal(image.rows(),
                               expected.rows().first(count * width)) &&
            std::ranges::equal(image.receipts(),
                               expected.receipts().first(count)),
        "inexact D02 replay");
}

// Readiness markers synchronize the fault injector only. No election,
// proposal, vote or data synchronization goes through these markers.
void primary(const fs::path &dir, const Transport &endpoint,
             const Snapshot &expected) {
  Replica::provision(group, endpoint);
  Replica writer(group, endpoint, 1, dir / "one/data.d02");
  Status state{};
  eventually("primary election", [&] {
    state = writer.poll();
    return state.writer.has_value();
  });
  const auto session = *state.writer;
  check(session.node == 1, "wrong initial owner");
  check(fs::create_directory(dir / "ready"), "ready marker");
  std::array<U, samples> times{};
  for (U id = 1; id <= acknowledged; ++id) {
    auto input = batch(id);
    const auto parent = head(expected, id - 1);
    const auto start = Clock::now();
    writer.propose(session, parent, id, input);
    std::optional<Receipt> result;
    eventually("primary confirmation", [&] {
      const auto status = writer.poll();
      check(status.writer == session, "lost healthy primary");
      result = writer.resolve(id);
      return result.has_value();
    });
    const auto elapsed = micros(start);
    check(*result == expected.receipts()[id - 1], "wrong acknowledged receipt");
    if (id > 1)
      times[id - 2] = elapsed;
  }
  std::sort(times.begin(), times.end());
  std::cout << "quorum batches=" << samples << " rows_per_batch=" << width
            << " p50_us=" << (times[15] + times[16]) / 2
            << " p99_us=" << times.back() << std::endl;
  check(fs::create_directory(dir / "committed"), "commit marker");
  eventually("follower synchronization",
             [&] { return fs::exists(dir / "synced"); });
  writer.propose(session, head(expected, acknowledged), pending,
                 batch(pending));
  // Do not poll or resolve this proposal before the primary dies.
  std::ofstream term(dir / "term");
  term << session.term << '\n';
  term.close();
  check(term && fs::create_directory(dir / "journaled"), "journal marker");
  ::alarm(15);
  for (;;)
    ::pause();
}
struct Child {
  pid_t pid;
  ~Child() {
    if (pid > 0) {
      ::kill(pid, SIGKILL);
      ::waitpid(pid, nullptr, 0);
    }
  }
  bool alive() {
    if (::waitpid(pid, nullptr, WNOHANG) == 0)
      return true;
    pid = -1;
    throw std::runtime_error("primary exited before loss injection");
  }
  void interrupt() {
    check(::kill(pid, SIGKILL) == 0, "cannot kill primary");
    int status{};
    check(::waitpid(pid, &status, 0) == pid, "wait for primary");
    pid = -1;
    check(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL, "primary signal");
  }
};
pid_t member(std::string_view text) {
  pid_t pid{};
  auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), pid);
  check(ec == std::errc{} && end == text.data() + text.size() && pid > 1 &&
            pid != ::getpid() && pid != ::getppid() && ::kill(pid, 0) == 0,
        "expected a live lab member");
  return pid;
}
void run(const fs::path &dir, const std::array<Transport, 3> &endpoints,
         const std::array<pid_t, 3> &members) {
  for (auto name : {"one", "two", "three"})
    check(fs::create_directory(dir / name), "expected an empty lab");
  const auto expected = reference(dir / "reference.d02");
  // Fork before initializing any network client or opening any replica file.
  const auto pid = ::fork();
  check(pid >= 0, "fork failed");
  if (pid == 0) {
    try {
      primary(dir, endpoints[0], expected);
    } catch (const std::exception &e) {
      std::cerr << "primary: " << e.what() << '\n';
    }
    ::_exit(1);
  }
  Child primary_process{pid};
  eventually("primary readiness", [&] {
    return primary_process.alive() && fs::exists(dir / "ready");
  });
  const auto two = dir / "two/data.d02", three = dir / "three/data.d02";
  {
    Replica a(group, endpoints[1], 2, two), b(group, endpoints[2], 3, three);
    eventually("followers catching up", [&] {
      primary_process.alive();
      auto sa = a.poll(false);
      auto sb = b.poll(false);
      check(!sa.writer && !sb.writer, "ineligible follower became writer");
      return fs::exists(dir / "committed") &&
             sa.confirmed == head(expected, acknowledged) &&
             sb.confirmed == sa.confirmed;
    });
    check(fs::create_directory(dir / "synced"), "sync marker");
    eventually("interrupted proposal", [&] {
      return primary_process.alive() && fs::exists(dir / "journaled");
    });
    U term{};
    check(bool(std::ifstream(dir / "term") >> term) && term, "first term");
    const auto failure = Clock::now();
    primary_process.interrupt();
    check(::kill(members[0], SIGKILL) == 0, "first voter loss");
    replay(dir / "one/data.d02", expected, acknowledged);
    check(fs::remove_all(dir / "one") > 0, "primary storage removal");
    Replica *next = nullptr;
    Session owner{};
    eventually(
        "no confirmed failover",
        [&] {
          auto sa = a.poll();
          auto sb = b.poll();
          check(!(sa.writer && sb.writer), "competing writers");
          if (!sa.writer && !sb.writer)
            return false;
          next = sa.writer ? &a : &b;
          owner = sa.writer ? *sa.writer : *sb.writer;
          check(owner.term > term && owner.node == (sa.writer ? 2U : 3U),
                "invalid promotion");
          const auto receipt = next->resolve(pending);
          if (!receipt)
            return false;
          check(*receipt == expected.receipts()[pending - 1],
                "pending receipt mismatch");
          return true;
        },
        20ms);
    const auto recovered = micros(failure);
    next->propose(owner, head(expected, pending), resumed, batch(resumed));
    eventually("fresh write failed", [&] {
      const auto sa = a.poll();
      const auto sb = b.poll();
      return sa.confirmed == head(expected, resumed) &&
             sb.confirmed == sa.confirmed &&
             next->resolve(resumed) == expected.receipts().back();
    });
    const auto fresh = micros(failure);
    for (Replica *replica : {&a, &b}) {
      check(replica->resolve(pending) == expected.receipts()[pending - 1] &&
                replica->resolve(resumed) == expected.receipts().back(),
            "receipt resolution differs across replicas");
    }
    std::cout << "promoted=" << owner.node << " term=" << owner.term
              << " acknowledged_rows=" << acknowledged * width
              << " recovered_rows=" << width << " recovery_us=" << recovered
              << " through_fresh_write_us=" << fresh << std::endl;
    // Leave the active writer's own endpoint running. A dead local endpoint
    // alone would not demonstrate loss of majority.
    check(::kill(members[owner.node == 2 ? 2 : 1], SIGKILL) == 0,
          "second voter loss");
    bool stopped = false;
    try {
      next->propose(owner, head(expected, resumed), resumed + 1,
                    batch(resumed + 1));
    } catch (const Error &e) {
      if (!uncertain(e))
        throw;
      stopped = true;
    }
    check(stopped, "minority allowed a proposal");
  }
  replay(two, expected, resumed);
  replay(three, expected, resumed);
  check(!fs::exists(dir / "one"), "primary storage unexpectedly restored");
  std::cout << "PASS identical replay on both surviving copies rows="
            << width * resumed << " receipts=" << resumed
            << " minority_refused=1\n";
}
} // namespace

int main(int argc, char **argv) try {
  check(argc == 7, "run via cluster.sh");
  const auto lab = std::getenv("HIVEDB_QUORUM_LAB");
  check(lab && fs::current_path().string() + ":" + argv[4] + ":" + argv[5] +
                       ":" + argv[6] ==
                   lab,
        "test can only stop members of a temporary cluster");
  std::array<Transport, 3> endpoints{};
  std::array<pid_t, 3> members{};
  for (unsigned i = 0; i < 3; ++i) {
    endpoints[i] = Transport{argv[1 + i], "ca.crt", "client.crt", "client.key",
                             2000, true};
    members[i] = member(argv[4 + i]);
  }
  run(".", endpoints, members);
  return 0;
} catch (const std::exception &e) {
  std::cerr << "loss: " << e.what() << '\n';
  return 1;
}
