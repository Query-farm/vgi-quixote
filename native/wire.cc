#include "wire.h"

#include <limits>

namespace vq {
Batch Row(Schema schema, const Fields& fields) {
  arrow::ArrayVector columns;
  for (auto& f : schema->fields()) {
    auto it = fields.find(f->name());
    auto a = it == fields.end() ? nullptr : it->second;
    if (!a && !f->nullable()) throw std::runtime_error("Missing VGI field " + f->name());
    columns.push_back(a ? a : Get(arrow::MakeArrayOfNull(f->type(), 1)));
  }
  auto b = arrow::RecordBatch::Make(schema, 1, columns);
  Check(b->ValidateFull());
  return b;
}
std::string Encode(Schema schema, const Batch& b) {
  auto sink = Get(arrow::io::BufferOutputStream::Create());
  auto writer = Get(arrow::ipc::MakeStreamWriter(sink, schema));
  if (b) Check(writer->WriteRecordBatch(*b));
  Check(writer->Close());
  return Get(sink->Finish())->ToString();
}
static auto Reader(const std::string& bytes) {
  return Get(arrow::ipc::RecordBatchStreamReader::Open(
      std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(bytes))));
}
Batch Decode(const std::string& bytes) {
  auto reader = Reader(bytes);
  auto batch = Get(reader->Next());
  if (!batch || Get(reader->Next())) throw std::runtime_error("Expected one IPC batch");
  Check(batch->ValidateFull());
  return batch;
}
Schema ReadSchema(const std::string& bytes) { return Reader(bytes)->schema(); }
static Array Column(const Batch& b, const std::string& name) {
  if (!b || b->num_rows() != 1) throw std::runtime_error("Invalid VGI response row count");
  auto a = b->GetColumnByName(name);
  if (!a) throw std::runtime_error("Missing response field " + name);
  return a;
}
static std::string Value(Array a, int64_t i) {
  if (a->IsNull(i)) throw std::runtime_error("Null VGI value");
  if (auto d = std::dynamic_pointer_cast<arrow::DictionaryArray>(a))
    return Value(d->dictionary(), d->GetValueIndex(i));
  auto s = Get(a->GetScalar(i));
  auto bin = std::dynamic_pointer_cast<arrow::BaseBinaryScalar>(s);
  if (!bin) throw std::runtime_error("Expected VGI bytes, received " + a->type()->ToString());
  return std::string(bin->view());
}
std::string Bytes(const Batch& b, const std::string& name) { return Value(Column(b, name), 0); }
std::vector<std::string> Items(const Batch& b, const std::string& name) {
  auto l = std::dynamic_pointer_cast<arrow::ListArray>(Column(b, name));
  if (!l) throw std::runtime_error("Expected list " + name);
  if (l->IsNull(0)) return {};
  auto a = l->value_slice(0);
  std::vector<std::string> out;
  for (int64_t i = 0; i < a->length(); ++i) out.push_back(Value(a, i));
  return out;
}
bool Flag(const Batch& b, const std::string& name) {
  auto a = std::dynamic_pointer_cast<arrow::BooleanArray>(Column(b, name));
  return a && a->IsValid(0) && a->Value(0);
}
rpc::CallOptions Connection::HttpCall() const {
  auto call = rpc::CallOptions::with_timeout(http_timeout);
  call.stop_token = stop;
  return call;
}
Connection::Connection(const Options& o, std::stop_token token)
    : http_timeout(o.http_timeout), stop(token) {
  if (stop.stop_requested()) throw std::runtime_error("VGI call cancelled");
  if (o.command.empty() == o.url.empty())
    throw std::invalid_argument("Specify one worker command or HTTP URL");
  if (o.url.empty()) {
    if (o.subprocess_write_timeout.count() <= 0 ||
        o.subprocess_write_timeout.count() > std::numeric_limits<int>::max())
      throw std::invalid_argument("VGI subprocess write timeout must be a positive int in seconds");
    io = std::make_shared<SubprocessIO>(SubprocessIO{stop, o.subprocess_write_timeout, {}});
    rpc::RpcClientOptions cfg;
    cfg.protocol = "vgi.v3";
    cfg.protocol_version = wire::kProtocolVersion;
    raw = std::make_unique<rpc::RpcClient>(SpawnWorker(o.command, io), cfg);
  } else {
    if (http_timeout.count() <= 0 || http_timeout.count() > std::numeric_limits<int>::max())
      throw std::invalid_argument("VGI HTTP timeout must be a positive int in seconds");
    rpc::HttpClientConfig cfg;
    auto seconds = static_cast<int>(http_timeout.count());
    cfg.connection_timeout_seconds = seconds;
    cfg.read_timeout_seconds = cfg.write_timeout_seconds = seconds;
    auto builder = rpc::HttpClient::builder(o.url);
    builder.config(cfg).protocol("vgi.v3").protocol_version(wire::kProtocolVersion);
    if (!o.bearer_token.empty()) builder.header("Authorization", "Bearer " + o.bearer_token);
    http = std::make_unique<rpc::HttpClient>(builder.build());
  }
}
Batch Connection::Call(const std::string& method, const Batch& b, bool response) {
  auto r = raw ? raw->call_unary(method, b)
               : http->call(method, rpc::AnnotatedBatch::data(b), nullptr, HttpCall());
  if (!response) return {};
  return Decode(Bytes(r.batch, "result"));
}
Stream Connection::Init(const Batch& b, bool exchange) {
  auto request = Wrap(b);
  if (raw)
    return exchange ? raw->open_exchange("init", request, true)
                    : raw->open_producer("init", request, true);
  auto input = rpc::AnnotatedBatch::data(request);
  return exchange ? http->open_stream_exchange("init", input, nullptr, nullptr, true, HttpCall())
                  : http->open_producer("init", input, nullptr, true, HttpCall());
}
std::optional<rpc::AnnotatedBatch> Connection::Tick(Stream& stream) {
  return raw ? std::get<rpc::ClientStream>(stream).tick()
             : std::get<rpc::HttpStreamSession>(stream).tick(HttpCall());
}
std::optional<rpc::AnnotatedBatch> Connection::Exchange(Stream& stream, const Batch& data,
                                                        std::shared_ptr<arrow::KeyValueMetadata> md) {
  if (raw) return std::get<rpc::ClientStream>(stream).exchange(data, md);
  return std::get<rpc::HttpStreamSession>(stream).exchange(rpc::AnnotatedBatch::with_metadata(data, md),
                                                           HttpCall());
}
void Connection::Close(Stream& stream) {
  std::visit([](auto& s) { s.close(); }, stream);
}
void Connection::Abandon(Stream& stream) noexcept {
  // The lane is finished and no other thread uses this connection. Give a
  // healthy subprocess a short chance to finish its IPC stream on LIMIT.
  // HTTP cancel() starts a new request without a per-call deadline.
  if (auto* local = std::get_if<rpc::ClientStream>(&stream)) {
    io->stop = {};
    io->drain_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    try {
      local->cancel();
    } catch (...) {
      // The transport is discarded even if the worker cannot drain.
    }
  }
}
Batch Export(const quixote::Batch& batch) {
  ArrowSchema schema{};
  ArrowArray array{};
  quixote::ExportArray(batch, &schema, &array);
  return Get(arrow::ImportRecordBatch(&array, &schema));
}
quixote::Batch Import(const Batch& batch) {
  ArrowSchema schema{};
  ArrowArray array{};
  Check(arrow::ExportRecordBatch(*batch, &array, &schema));
  try {
    return quixote::ImportArray(&schema, &array);
  } catch (...) {
    if (schema.release) schema.release(&schema);
    if (array.release) array.release(&array);
    throw;
  }
}
quixote::Schema ImportSchema(Schema schema) {
  return Import(Get(arrow::RecordBatch::MakeEmpty(schema))).schema();
}
}  // namespace vq
