#include "wire.h"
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
Connection::Connection(const Options& o) {
  if (o.command.empty() == o.url.empty())
    throw std::invalid_argument("Specify one worker command or HTTP URL");
  if (o.url.empty()) {
    rpc::RpcClientOptions cfg;
    cfg.protocol = "vgi.v3";
    cfg.protocol_version = wire::kProtocolVersion;
    raw = std::make_unique<rpc::RpcClient>(rpc::RpcClient::spawn(o.command, cfg));
  } else {
    auto builder = rpc::HttpClient::builder(o.url);
    builder.protocol("vgi.v3").protocol_version(wire::kProtocolVersion);
    if (!o.bearer_token.empty()) builder.header("Authorization", "Bearer " + o.bearer_token);
    http = std::make_unique<rpc::HttpClient>(builder.build());
  }
}
Batch Connection::Call(const std::string& method, const Batch& b, bool response) {
  auto r = raw ? raw->call_unary(method, b) : http->call(method, rpc::AnnotatedBatch::data(b));
  if (!response) return {};
  return Decode(Bytes(r.batch, "result"));
}
Stream Connection::Init(const Batch& b, bool exchange) {
  auto request = Wrap(b);
  if (raw)
    return exchange ? raw->open_exchange("init", request, true)
                    : raw->open_producer("init", request, true);
  auto input = rpc::AnnotatedBatch::data(request);
  return exchange ? http->open_stream_exchange("init", input, nullptr, nullptr, true)
                  : http->open_producer("init", input, nullptr, true);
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
