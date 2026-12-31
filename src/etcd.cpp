// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include "etcd.hpp"
#include <arpa/inet.h>
#include <charconv>
#include <curl/curl.h>
#include <json-c/json_tokener.h>
#include <openssl/evp.h>
#include <string_view>

namespace hivedb::quorum::detail {
namespace {
using Text = std::string_view;
using Json = std::unique_ptr<json_object, decltype(&json_object_put)>;
constexpr std::size_t max_wire = 2 * 1024 * 1024;
constexpr std::size_t max_value = 256 * 1024;

void require(bool condition, Errc code, const char *message) {
  if (!condition)
    throw Error(code, message);
}

void input(bool ok) {
  require(ok, Errc::invalid_input, "invalid etcd request or endpoint");
}

void check(bool ok, Errc code) {
  require(ok, code, "unable to confirm etcd gateway response");
}

// Accept an origin only. Keep test traffic on a numeric loopback address and
// never forward credentials to a plaintext endpoint, redirect or proxy.
std::string origin(const Transport &t) {
  auto path = [](const std::string &p) {
    return !p.empty() && p.find('\0') == std::string::npos;
  };
  input(t.timeout_ms > 0 && t.timeout_ms <= 60000 && t.endpoint.size() <= 512);
  const bool plain = t.loopback_test_only;
  const Text scheme = plain ? "http://" : "https://";
  input(t.endpoint.starts_with(scheme));
  if (plain)
    input(t.ca.empty() && t.cert.empty() && t.key.empty());
  else
    input(path(t.ca) && path(t.cert) && path(t.key));

  Text url = t.endpoint;
  if (url.ends_with('/'))
    url.remove_suffix(1);
  auto host = url.substr(scheme.size());
  auto end = host.find(':');
  if (host.starts_with('[')) {
    end = host.find(']');
    input(end != Text::npos);
    in6_addr addr{};
    input(inet_pton(AF_INET6, std::string(host.substr(1, end - 1)).c_str(),
                    &addr) == 1);
    ++end;
  }
  if (end != Text::npos && end < host.size()) {
    input(host[end] == ':');
    const auto port = host.substr(end + 1);
    unsigned number{};
    const auto [p, ec] =
        std::from_chars(port.data(), port.data() + port.size(), number);
    input(ec == std::errc{} && p == port.data() + port.size() && number &&
          number <= 65535);
    host = host.substr(0, end);
  }
  input(!host.empty() && url.find('\0') == Text::npos);
  if (!host.starts_with('['))
    input(host.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrs"
                                 "tuvwxyz0123456789-.") == Text::npos);
  if (plain)
    input(host == "127.0.0.1" || host == "[::1]");
  return std::string(url);
}

std::string encode(Text data) {
  input(data.size() <= max_value);
  if (data.empty())
    return {};
  const auto n = 4 * ((data.size() + 2) / 3);
  std::string out(n + 1, '\0');
  const auto size =
      EVP_EncodeBlock(reinterpret_cast<unsigned char *>(out.data()),
                      reinterpret_cast<const unsigned char *>(data.data()),
                      static_cast<int>(data.size()));
  check(size == static_cast<int>(n), Errc::io);
  out.resize(n);
  return out;
}

std::string decode(Text value) {
  if (value.empty())
    return {};
  check(value.size() % 4 == 0 && value.size() <= 4 * ((max_value + 2) / 3),
        Errc::io);
  std::string out(3 * (value.size() / 4), '\0');
  const auto n =
      EVP_DecodeBlock(reinterpret_cast<unsigned char *>(out.data()),
                      reinterpret_cast<const unsigned char *>(value.data()),
                      static_cast<int>(value.size()));
  check(n == static_cast<int>(out.size()), Errc::io);
  out.resize(out.size() - value.ends_with('=') - value.ends_with("=="));
  check(out.size() <= max_value && encode(out) == value, Errc::io);
  return out;
}

json_object *field(json_object *obj, const char *name, json_type kind,
                   Errc code, bool optional = false) {
  json_object *value{};
  if (!json_object_object_get_ex(obj, name, &value)) {
    check(optional, code);
    return nullptr;
  }
  check(value && json_object_is_type(value, kind), code);
  return value;
}

Text text(json_object *obj, const char *name, Errc code,
          bool optional = false) {
  const auto value = field(obj, name, json_type_string, code, optional);
  if (!value)
    return {};
  return {json_object_get_string(value),
          static_cast<std::size_t>(json_object_get_string_len(value))};
}

template <typename Number> Number positive(Text value, Errc code) {
  check(!value.empty(), code);
  Number result{};
  const auto [p, ec] =
      std::from_chars(value.data(), value.data() + value.size(), result);
  check(ec == std::errc{} && p == value.data() + value.size() && result > 0,
        code);
  return result;
}

Json parse(const std::string &body, Errc code) {
  std::unique_ptr<json_tokener, decltype(&json_tokener_free)> parser(
      json_tokener_new_ex(16), json_tokener_free);
  check(parser != nullptr, code);
  json_tokener_set_flags(parser.get(),
                         JSON_TOKENER_STRICT | JSON_TOKENER_VALIDATE_UTF8);
  Json reply(json_tokener_parse_ex(parser.get(), body.data(),
                                   static_cast<int>(body.size())),
             json_object_put);
  check(reply && json_tokener_get_error(parser.get()) == json_tokener_success &&
            json_tokener_get_parse_end(parser.get()) == body.size() &&
            json_object_is_type(reply.get(), json_type_object),
        code);
  json_object *unused{};
  check(!json_object_object_get_ex(reply.get(), "error", &unused) &&
            !json_object_object_get_ex(reply.get(), "code", &unused),
        code);
  auto header = field(reply.get(), "header", json_type_object, code);
  positive<std::uint64_t>(text(header, "cluster_id", code), code);
  positive<std::uint64_t>(text(header, "revision", code), code);
  return reply;
}

std::size_t receive(char *ptr, std::size_t size, std::size_t count,
                    void *target) noexcept {
  auto &out = *static_cast<std::string *>(target);
  if (!size || count > (max_wire - out.size()) / size)
    return 0;
  try {
    out.append(ptr, size * count);
    return size * count;
  } catch (...) {
    return 0;
  }
}

std::string key64(const std::string &key) {
  input(!key.empty() && key.size() <= 4096);
  return encode(key);
}
} // namespace

struct Etcd::Impl {
  const std::string url;
  std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> headers{
      nullptr, curl_slist_free_all};
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> handle{nullptr,
                                                             curl_easy_cleanup};

  template <typename T> void option(CURLoption key, T value) {
    check(curl_easy_setopt(handle.get(), key, value) == CURLE_OK, Errc::io);
  }

  explicit Impl(const Transport &t) : url(origin(t)) {
    static const CURLcode initialized = curl_global_init(CURL_GLOBAL_DEFAULT);
    check(initialized == CURLE_OK, Errc::io);
    handle.reset(curl_easy_init());
    check(handle != nullptr, Errc::io);
    for (const auto line : {"Content-Type: application/json", "Expect:"}) {
      auto updated = curl_slist_append(headers.get(), line);
      check(updated != nullptr, Errc::io);
      headers.release();
      headers.reset(updated);
    }
    option(CURLOPT_HTTPHEADER, headers.get());
    option(CURLOPT_HTTP_VERSION, static_cast<long>(CURL_HTTP_VERSION_1_1));
    option(CURLOPT_PROXY, "");
    option(CURLOPT_FOLLOWLOCATION, 0L);
    option(CURLOPT_PROTOCOLS_STR, t.loopback_test_only ? "http" : "https");
    option(CURLOPT_TIMEOUT_MS, static_cast<long>(t.timeout_ms));
    option(CURLOPT_NOSIGNAL, 1L);
    option(CURLOPT_WRITEFUNCTION, &receive);
    if (!t.loopback_test_only) {
      option(CURLOPT_SSL_VERIFYPEER, 1L);
      option(CURLOPT_SSL_VERIFYHOST, 2L);
      option(CURLOPT_SSLVERSION, static_cast<long>(CURL_SSLVERSION_TLSv1_2));
      option(CURLOPT_CAINFO, t.ca.c_str());
      option(CURLOPT_SSLCERT, t.cert.c_str());
      option(CURLOPT_SSLKEY, t.key.c_str());
    }
  }

  Json post(const char *path, const std::string &payload, Errc code) {
    input(payload.size() <= max_wire);
    std::string response;
    option(CURLOPT_URL, (url + path).c_str());
    option(CURLOPT_WRITEDATA, &response);
    option(CURLOPT_POSTFIELDSIZE, static_cast<long>(payload.size()));
    option(CURLOPT_POSTFIELDS, payload.c_str());
    // A stale, reused connection can trigger transparent replay by libcurl.
    // Reads may reuse a connection. Mutations get a fresh one and are never
    // retried.
    option(CURLOPT_FRESH_CONNECT, code == Errc::outcome_unknown ? 1L : 0L);
    check(curl_easy_perform(handle.get()) == CURLE_OK, code);
    long status{};
    check(curl_easy_getinfo(handle.get(), CURLINFO_RESPONSE_CODE, &status) ==
                  CURLE_OK &&
              status == 200,
          code);
    return parse(response, code);
  }
};

Etcd::Etcd(const Transport &t) : impl_(std::make_unique<Impl>(t)) {}
Etcd::~Etcd() = default;

std::optional<std::string> Etcd::get(const std::string &key) {
  constexpr auto code = Errc::io;
  const auto k = key64(key);
  auto reply = impl_->post(
      "/v3/kv/range", "{\"key\":\"" + k + "\",\"serializable\":false}", code);
  const auto count = text(reply.get(), "count", code, true);
  auto kvs = field(reply.get(), "kvs", json_type_array, code, true);
  if (count.empty() || count == "0") {
    check(!kvs || !json_object_array_length(kvs), code);
    return std::nullopt;
  }
  check(count == "1" && kvs && json_object_array_length(kvs) == 1, code);
  auto kv = json_object_array_get_idx(kvs, 0);
  check(kv && json_object_is_type(kv, json_type_object) &&
            text(kv, "key", code) == k,
        code);
  return decode(text(kv, "value", code, true));
}

bool Etcd::txn(const std::vector<Condition> &conditions,
               const std::vector<Put> &puts) {
  input(!conditions.empty() && conditions.size() <= 64 && !puts.empty() &&
        puts.size() <= 64);
  // Only base64 and formatted integer strings enter the JSON template.
  std::string payload = "{\"compare\":[";
  bool comma = false;
  for (const auto &condition : conditions) {
    const auto key = key64(condition.key);
    if (comma)
      payload += ',';
    comma = true;
    if (!condition.value) {
      payload +=
          "{\"key\":\"" + key +
          "\",\"target\":\"VERSION\",\"version\":\"0\",\"result\":\"EQUAL\"}";
    } else {
      if (condition.value->empty())
        payload += "{\"key\":\"" + key +
                   "\",\"target\":\"VERSION\",\"version\":\"0\",\"result\":"
                   "\"GREATER\"},";
      payload += "{\"key\":\"" + key + "\",\"target\":\"VALUE\",\"value\":\"" +
                 encode(*condition.value) + "\",\"result\":\"EQUAL\"}";
    }
    input(payload.size() <= max_wire);
  }
  payload += "],\"success\":[";
  comma = false;
  for (const auto &put : puts) {
    input(put.lease >= 0);
    if (comma)
      payload += ',';
    comma = true;
    payload += "{\"request_put\":{\"key\":\"" + key64(put.key) +
               "\",\"value\":\"" + encode(put.value) + "\"";
    if (put.lease)
      payload += ",\"lease\":\"" + std::to_string(put.lease) + "\"";
    payload += "}}";
    input(payload.size() <= max_wire);
  }
  payload += "]}";
  constexpr auto code = Errc::outcome_unknown;
  auto reply = impl_->post("/v3/kv/txn", payload, code);
  auto success = field(reply.get(), "succeeded", json_type_boolean, code, true);
  auto results = field(reply.get(), "responses", json_type_array, code, true);
  // The gateway omits protobuf fields with their default (false or empty)
  // values.
  if (!success || !json_object_get_boolean(success)) {
    check(!results || !json_object_array_length(results), code);
    return false;
  }
  check(results && json_object_array_length(results) == puts.size(), code);
  for (std::size_t i = 0; i < puts.size(); ++i) {
    auto op = json_object_array_get_idx(results, i);
    check(op && json_object_is_type(op, json_type_object), code);
    field(op, "response_put", json_type_object, code);
  }
  return true;
}

std::int64_t Etcd::grant(unsigned seconds) {
  input(seconds > 0);
  constexpr auto code = Errc::outcome_unknown;
  auto reply = impl_->post(
      "/v3/lease/grant", "{\"TTL\":\"" + std::to_string(seconds) + "\"}", code);
  positive<std::int64_t>(text(reply.get(), "TTL", code), code);
  return positive<std::int64_t>(text(reply.get(), "ID", code), code);
}
} // namespace hivedb::quorum::detail
