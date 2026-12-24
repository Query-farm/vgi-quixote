#pragma once
#include <arrow/c/bridge.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <quixote/interchange.h>
#include <vgi_rpc/client.h>
#include <vgi_rpc/http_client.h>

#include <atomic>
#include <map>
#include <stop_token>
#include <thread>

#include "schemas.h"
#include "vgi.h"

namespace vq {
namespace rpc = vgi_rpc;
using Array = std::shared_ptr<arrow::Array>;
using Schema = std::shared_ptr<arrow::Schema>;
using Fields = std::map<std::string, Array>;
inline void Check(const arrow::Status& s) {
  if (!s.ok()) throw std::runtime_error(s.ToString());
}
template <class T>
T Get(arrow::Result<T> r) {
  Check(r.status());
  return std::move(*r);
}
inline Array One(const arrow::Scalar& s) { return Get(arrow::MakeArrayFromScalar(s, 1)); }
inline Array Text(std::string s) { return One(arrow::StringScalar(std::move(s))); }
inline Array Bin(std::string s) { return One(arrow::BinaryScalar(std::move(s))); }
inline Array Enum(std::string s) {
  return Get(arrow::DictionaryArray::FromArrays(One(arrow::Int16Scalar(0)), Text(s)));
}
inline Array List(Array a) { return One(arrow::ListScalar(std::move(a))); }
inline Array Path(const std::string& name) { return List(Text(name)); }
Batch Row(Schema schema, const Fields& fields);
std::string Encode(Schema schema, const Batch& b = {});
inline std::string Encode(const Batch& b) { return Encode(b->schema(), b); }
Batch Decode(const std::string& bytes);
Schema ReadSchema(const std::string& bytes);
std::string Bytes(const Batch& b, const std::string& name);
std::vector<std::string> Items(const Batch& b, const std::string& name);
bool Flag(const Batch&, const std::string&);
inline Array Optional(const Batch& b) { return b ? Bin(Encode(b)) : nullptr; }
inline Batch Wrap(const Batch& b) {
  return Row(wire::CatalogAttachParams(), {{"request", Bin(Encode(b))}});
}
using Stream = std::variant<rpc::ClientStream, rpc::HttpStreamSession>;
// Only the owner starts I/O. Cancel can run on any thread, even before Start.
// HTTP stop callbacks may take socket locks, so dispatch them off Quixote's
// cancelling thread. A local worker just polls the token.
class Interrupt {
  std::stop_source stop;
  std::jthread dispatcher;
  const bool http;

 public:
  std::atomic<bool> cancelled{false};
  explicit Interrupt(const Options& options) : http(!options.url.empty()) {}
  std::stop_token Start() {
    if (http && !dispatcher.joinable())
      dispatcher = std::jthread([this] {
        cancelled.wait(false);
        stop.request_stop();
      });
    return stop.get_token();
  }
  void Cancel() noexcept {
    cancelled = true;
    if (http)
      cancelled.notify_all();
    else
      stop.request_stop();
  }
  ~Interrupt() {
    Cancel();
    if (dispatcher.joinable()) dispatcher.join();
  }
};
struct SubprocessIO {
  std::stop_token stop;
  std::chrono::seconds write_timeout;
  std::optional<std::chrono::steady_clock::time_point> drain_deadline;
};
rpc::ClientTransport SpawnWorker(const std::vector<std::string>&, std::shared_ptr<const SubprocessIO>);
class Connection {
  std::shared_ptr<SubprocessIO> io;
  std::chrono::seconds http_timeout;
  std::stop_token stop;
  rpc::CallOptions HttpCall() const;
  std::unique_ptr<rpc::RpcClient> raw;
  std::unique_ptr<rpc::HttpClient> http;

 public:
  explicit Connection(const Options&, std::stop_token = {});
  Batch Call(const std::string&, const Batch&, bool response = true);
  Stream Init(const Batch&, bool exchange = false);
  std::optional<rpc::AnnotatedBatch> Tick(Stream&);
  std::optional<rpc::AnnotatedBatch> Exchange(Stream&, const Batch&,
                                              std::shared_ptr<arrow::KeyValueMetadata>);
  void Close(Stream&);
  void Abandon(Stream&) noexcept;
};
quixote::Batch Import(const Batch&);
quixote::Schema ImportSchema(Schema);
}  // namespace vq
