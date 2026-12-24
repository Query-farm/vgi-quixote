#include <arrow/compute/api.h>

#include <algorithm>
#include <mutex>
#include <nlohmann/json.hpp>
#include <random>
#include <unordered_map>

#include "scan.h"
#ifdef VGI_UPSTREAM
#include <quixote/error.h>
#include <quixote/sql.h>
#else
#include <quixote/table_provider.h>
#endif

namespace vq {
namespace {
#ifdef VGI_UPSTREAM
struct Predicate {
  size_t column;
  std::string op;
  std::variant<std::monostate, int64_t, std::string, std::vector<std::string>> literal;
};
#else
using quixote::providers::Predicate;
#endif
Array Arguments(const Args& args, Schema fields = {}) {
  arrow::FieldVector names;
  arrow::ArrayVector values;
  int positional = 0;
  for (size_t i = 0; i < args.size(); ++i) {
    auto f = fields ? fields->field(i) : nullptr;
    bool named = f && f->metadata() && f->metadata()->Get("vgi_arg").ValueOr("") == "named";
    auto value = f ? Get(args[i]->CastTo(f->type())) : args[i];
    names.push_back(arrow::field(
        named ? "named_" + f->name() : "positional_" + std::to_string(positional++), value->type));
    values.push_back(One(*value));
  }
  auto a = std::make_shared<arrow::StructArray>(arrow::struct_(names), 1, values);
  return Bin(Encode(Row(arrow::schema({arrow::field("args", a->type())}), {{"args", a}})));
}
Array Filters(Schema schema, const std::vector<Predicate>& predicates) {
  if (predicates.empty()) return {};
  using Json = nlohmann::json;
  Json doc = {{"encoding", "vgi.filters.v2"},
              {"semantics", "vgi.duckdb.standard.v1"},
              {"kind", "snapshot"},
              {"predicates", Json::array()}};
  arrow::FieldVector fields{arrow::field("filter_spec", arrow::utf8(), false)};
  arrow::ArrayVector values{nullptr};
  int index = 0;
  for (auto& f : predicates) {
    auto field = schema->field(f.column);
    Json col = {{"node", "column_ref"}, {"column_name", field->name()}, {"column_index", f.column}};
    Json expr;
    if (std::holds_alternative<std::monostate>(f.literal)) {
      expr = {{"node", "is_null"}, {"expression", col}, {"negated", f.op == "is_not_null"}};
#ifdef VGI_UPSTREAM
    } else if (auto set = std::get_if<std::vector<std::string>>(&f.literal)) {
      arrow::StringBuilder strings;
      Check(strings.AppendValues(*set));
      auto items = Get(strings.Finish());
      if (field->type()->id() == arrow::Type::LARGE_STRING)
        items = Get(arrow::compute::Cast(*items, field->type()));
      auto list = List(items);
      auto n = values.size() - 1;
      fields.push_back(arrow::field("value_" + std::to_string(n), list->type()));
      values.push_back(list);
      expr = {{"node", "in"},
              {"expression", col},
              {"negated", f.op == "not_in"},
              {"set", {{"kind", "literal"}, {"value_ref", n}}}};
#endif
    } else {
      int n = values.size() - 1;
      fields.push_back(arrow::field("value_" + std::to_string(n), field->type()));
      if (auto s = std::get_if<std::string>(&f.literal))
        values.push_back(One(*Get(arrow::StringScalar(*s).CastTo(field->type()))));
      else {
        auto value = std::get<int64_t>(f.literal);
        if (field->type()->id() == arrow::Type::DATE32)
          values.push_back(One(arrow::Date32Scalar(static_cast<int32_t>(value))));
        else if (field->type()->id() == arrow::Type::DATE64)
          values.push_back(One(arrow::Date64Scalar(value)));
        else
          values.push_back(One(*Get(arrow::Int64Scalar(value).CastTo(field->type()))));
      }
      expr = {{"node", "comparison"},
              {"left", col},
              {"op", f.op},
              {"right", {{"node", "literal"}, {"value_ref", n}}}};
    }
    doc["predicates"].push_back({{"id", "query:" + std::to_string(index++)},
                                 {"revision", 0},
                                 {"mode", "required"},
                                 {"source", "query"},
                                 {"expression", expr}});
  }
  values[0] = Text(doc.dump());
  auto meta =
      arrow::key_value_metadata({"vgi_filter_encoding", "vgi_filter_version", "vgi_evaluation_context"},
                                {"vgi.filters.v2", "2", "vgi.none.v1"});
  return One(arrow::LargeBinaryScalar(
      Encode(arrow::RecordBatch::Make(arrow::schema(fields, meta), 1, values))));
}
struct Binding {
  Batch request, result;
  Schema schema;
  Fields Init() const {
    return {{"bind_call", Bin(Encode(request))},
            {"output_schema", result->GetColumnByName("output_schema")},
            {"bind_opaque_data", result->GetColumnByName("opaque_data")}};
  }
};
Binding Bind(Connection& conn, const Options& o, Fields params) {
  params["settings"] = Optional(o.settings);
  params["secrets"] = Optional(o.secrets);
  params["resolved_secrets_provided"] = One(arrow::BooleanScalar(bool(o.secrets)));
  auto b = Row(wire::BindRequest(), params);
  auto result = conn.Call("bind", Wrap(b));
  return {b, result, ReadSchema(Bytes(result, "output_schema"))};
}
struct Producer {
  Options options;
  std::shared_ptr<void> attachment;
  std::shared_ptr<Cache> cache = std::make_shared<Cache>();
  Binding binding;
  quixote::Schema output;
  bool projection, filter, splits;
  std::optional<uint64_t> rows;
  std::shared_ptr<quixote::BatchSource> Open(const std::vector<size_t>& requested,
                                             const std::vector<Predicate>& predicates) const {
    quixote::Schema projected;
    projected.metadata = output.metadata;
    std::vector<int> columns;
    auto params = binding.Init();
    arrow::Int64Builder ids;
    for (auto i : requested) {
      projected.fields.push_back(output.fields.at(i));
      Check(ids.Append(i));
      if (!projection) columns.push_back(i);
    }
    // Some workers cannot carry row counts with no columns. Drop the carrier in Next().
    if (projection && requested.empty() && !output.fields.empty()) Check(ids.Append(0));
    if (projection) params["projection_ids"] = List(Get(ids.Finish()));
    if (filter) params["pushdown_filters"] = Filters(binding.schema, predicates);
    return Scan(options, std::move(params), std::move(projected), std::move(columns), splits, cache);
  }
};
#ifdef VGI_UPSTREAM
quixote::Query FromProducer(const quixote::Session& session, std::shared_ptr<Producer> p) {
  return session.FromSource(
      p->output,
      [p](const quixote::ScanRequest& request) {
        std::vector<Predicate> predicates;
        using Nulls = quixote::ScanRequest::Filter::Nulls;
        for (const auto& f : request.filters) {
          const auto column = f.column;
          const auto before = predicates.size();
          if (f.min)
            predicates.push_back({column, f.min->inclusive ? "ge" : "gt", f.min->value.as_int64()});
          if (f.max)
            predicates.push_back({column, f.max->inclusive ? "le" : "lt", f.max->value.as_int64()});
          const bool exclude = !f.none_of.empty();
          const auto& values = exclude ? f.none_of : f.one_of;
          if (values.size() == 1) {
            predicates.push_back(
                {column, exclude ? "ne" : "eq", std::string(values.front().as_string())});
          } else if (!values.empty()) {
            std::vector<std::string> strings;
            for (const auto& value : values) strings.emplace_back(value.as_string());
            predicates.push_back({column, exclude ? "not_in" : "in", std::move(strings)});
          }
          // A comparison already excludes NULL. Avoid sending a redundant null test.
          if (before == predicates.size() && f.nulls != Nulls::Any)
            predicates.push_back({column, f.nulls == Nulls::Only ? "is_null" : "is_not_null", {}});
        }
        return p->Open(request.columns, predicates);
      },
      {.estimated_rows = p->rows, .allow_join_bounds = p->options.allow_join_bounds});
}
#else
struct ForkProvider final : quixote::providers::TableProvider {
  std::shared_ptr<Producer> producer;
  const quixote::Schema& schema() const override { return producer->output; }
  bool AllowJoinBounds() const override { return producer->options.allow_join_bounds; }
  std::optional<uint64_t> EstimatedRows() const override { return producer->rows; }
  std::shared_ptr<quixote::BatchSource> Open(const quixote::providers::Request& request) const override {
    return producer->Open(request.columns, request.predicates);
  }
};
quixote::Query FromProducer(const quixote::Session& session, std::shared_ptr<Producer> p) {
  auto provider = std::make_shared<ForkProvider>();
  provider->producer = std::move(p);
  return quixote::providers::FromProvider(session, std::move(provider));
}
#endif
}  // namespace
struct Catalog::Impl : std::enable_shared_from_this<Catalog::Impl> {
  std::string default_schema;
  Options options;
  Connection client;
  Array token;
  std::mutex mutex;
  Impl(Options o, const std::string& name) : options(std::move(o)), client(options) {
    auto req = Row(wire::CatalogAttachRequest(),
                   {{"name", Text(name)}, {"options", Optional(options.options)}});
    auto attached = client.Call("catalog_attach", Wrap(req));
    if (auto a = attached->GetColumnByName("default_schema"); a && a->IsValid(0))
      default_schema = Bytes(attached, "default_schema");
    token = attached->GetColumnByName("attach_opaque_data");
    if (!token) throw std::runtime_error("Missing attachment");
  }
  ~Impl() {
    try {
      client.Call("catalog_detach", Row(wire::CatalogDetachParams(), {{"attach_opaque_data", token}}),
                  false);
    } catch (...) {
    }
  }
  std::vector<Batch> ListObjects(Connection& conn, std::string path, std::string kind) {
    Fields fields{{"attach_opaque_data", token}, {"path", Path(path)}};
    bool table = kind == "TABLE";
    if (!table) fields["type"] = Enum(kind);
    auto r = conn.Call(table ? "catalog_schema_contents_tables" : "catalog_schema_contents_functions",
                       Row(table ? wire::CatalogSchemaContentsTablesParams()
                                 : wire::CatalogSchemaContentsFunctionsParams(),
                           fields));
    std::vector<Batch> out;
    for (auto& bytes : Items(r, "items")) out.push_back(Decode(bytes));
    return out;
  }
  quixote::Query Make(Connection& conn, const quixote::Session& session, std::string path,
                      std::string name, const Args& args, Batch branch = {}) {
    auto p = std::make_shared<Producer>();
    p->options = options;
    p->attachment = shared_from_this();
    std::vector<Batch> matches;
    for (auto& item : ListObjects(conn, path, "TABLE_FUNCTION"))
      if (Bytes(item, "name") == name) matches.push_back(item);
    if (matches.empty() && branch && !default_schema.empty() && path != default_schema)
      return Make(conn, session, default_schema, name, args, branch);
    if (matches.empty()) throw std::runtime_error("Unknown VGI function: " + path + "." + name);
    auto all = [&](auto fn) { return std::all_of(matches.begin(), matches.end(), fn); };
    p->projection = all([](auto& f) { return Flag(f, "projection_pushdown"); });
    p->filter = all([](auto& f) {
      auto profiles = Items(f, "filter_semantic_profiles");
      return Flag(f, "filter_pushdown") &&
             std::find(profiles.begin(), profiles.end(), "vgi.duckdb.standard.v1") != profiles.end();
    });
    p->splits = all([](auto& f) { return Flag(f, "supports_splits"); });
    Array encoded;
    if (branch) {
      auto blob = Bytes(branch, "arguments");
      auto values = blob.empty() ? Row(arrow::schema(arrow::FieldVector{}), {}) : Decode(blob);
      arrow::FieldVector names;
      for (auto& f : values->schema()->fields()) {
        auto n = f->name();
        names.push_back(f->WithName(n.starts_with("arg_") ? "positional_" + n.substr(4) : "named_" + n));
      }
      if (names.empty())
        encoded = Arguments({});
      else {
        auto a = std::make_shared<arrow::StructArray>(arrow::struct_(names), 1, values->columns());
        encoded = Bin(Encode(Row(arrow::schema({arrow::field("args", a->type())}), {{"args", a}})));
      }
      auto rows = std::dynamic_pointer_cast<arrow::Int64Array>(branch->GetColumnByName("row_count"));
      if (rows && rows->IsValid(0) && rows->Value(0) >= 0) p->rows = rows->Value(0);
    } else {
      if (matches.size() != 1) throw std::runtime_error("Ambiguous VGI producer");
      auto fields = ReadSchema(Bytes(matches.front(), "arguments"));
      if (args.size() > size_t(fields->num_fields()))
        throw std::invalid_argument("Too many producer arguments");
      encoded = Arguments(args, fields);
    }
    p->binding = Bind(conn, options,
                      {{"function_name", Text(name)},
                       {"schema_path", Path(path)},
                       {"arguments", encoded},
                       {"function_type", Enum("TABLE")},
                       {"attach_opaque_data", token}});
    p->output = ImportSchema(p->binding.schema);
    return FromProducer(session, std::move(p));
  }
  std::optional<quixote::Query> Lookup(Connection& conn, const quixote::Session& session,
                                       const std::string& path, const std::string& name) {
    Batch plan;
    try {
      plan = conn.Call(
          "catalog_table_scan_branches_get",
          Row(wire::CatalogTableScanBranchesGetParams(),
              {{"attach_opaque_data", token}, {"schema_path", Path(path)}, {"name", Text(name)}}));
    } catch (const rpc::RemoteStatus& status) {
      if (status.error_code() == "NOT_FOUND") return {};
      throw;
    }
    auto branches = Items(plan, "branches");
    if (branches.size() != 1 || !Items(plan, "required_extensions").empty())
      throw std::runtime_error("Expected one VGI scan branch");
    auto b = Decode(branches.front());
    for (auto field : {"branch_filter", "source_table", "format_name"})
      if (auto a = b->GetColumnByName(field); a && a->IsValid(0))
        throw std::runtime_error(std::string("Unsupported branch: ") + field);
    auto parts = Items(b, "schema_path");
    if (parts.size() != 1) throw std::runtime_error("Expected a single VGI schema");
    return Make(conn, session, parts.front(), Bytes(b, "function_name"), {}, b);
  }
};
Catalog::Catalog(Options options, std::string name)
    : impl_(std::make_shared<Impl>(std::move(options), name)), name_(std::move(name)) {}
std::vector<std::string> Catalog::Schemas() const {
  std::lock_guard lock(impl_->mutex);
  std::vector<std::string> names;
  auto result = impl_->client.Call(
      "catalog_schemas", Row(wire::CatalogSchemasParams(), {{"attach_opaque_data", impl_->token}}));
  for (auto& s : Items(result, "items")) {
    auto parts = Items(Decode(s), "path");
    if (parts.size() == 1) names.push_back(parts[0]);
  }
  return names;
}
std::vector<std::string> Catalog::Objects(std::string path, std::string kind) const {
  std::lock_guard lock(impl_->mutex);
  std::vector<std::string> names;
  for (auto& b : impl_->ListObjects(impl_->client, path, kind)) names.push_back(Bytes(b, "name"));
  return names;
}
quixote::Query Catalog::Function(const quixote::Session& session, std::string path, std::string name,
                                 Args args) const {
  std::lock_guard lock(impl_->mutex);
  return impl_->Make(impl_->client, session, path, name, args);
}
quixote::Query Catalog::Table(const quixote::Session& session, std::string path,
                              std::string name) const {
  auto result = Lookup(session, path, name);
  if (!result) throw std::runtime_error("Unknown VGI table: " + path + "." + name);
  return std::move(*result);
}
std::optional<quixote::Query> Catalog::Lookup(const quixote::Session& session, const std::string& path,
                                              const std::string& name) const {
  std::lock_guard lock(impl_->mutex);
  return impl_->Lookup(impl_->client, session, path, name);
}
#ifdef VGI_UPSTREAM
void Catalog::Register(quixote::Session& session) const {
  session.RegisterCatalog(name_, [attachment = impl_](const quixote::BindContext& context,
                                                      std::string_view schema, std::string_view table) {
    // An interrupted IPC stream cannot be reused. Isolate the statement from
    // concurrent lookups and keep the attachment connection for detach.
    Interrupt interrupt(attachment->options);
    auto callback = context.cancel().OnCancel([&] { interrupt.Cancel(); });
    if (interrupt.cancelled)
      throw quixote::EngineError(quixote::ErrorCode::Cancelled, "VGI lookup cancelled");
    Connection connection(attachment->options, interrupt.Start());
    return attachment->Lookup(connection, context.session(), std::string(schema), std::string(table));
  });
}

namespace {
class ScalarEvaluator final : public quixote::FunctionEvaluator {
  std::shared_ptr<void> attachment;
  Options options;
  Fields params;
  Interrupt interrupt;
  std::optional<Connection> connection;
  std::optional<Stream> stream;

 public:
  ScalarEvaluator(std::shared_ptr<void> owner, const Options& o, Fields args)
      : attachment(std::move(owner)), options(o), params(std::move(args)), interrupt(o) {}
  ~ScalarEvaluator() override {
    if (stream) connection->Abandon(*stream);
  }
  void RequestCancel() noexcept override { interrupt.Cancel(); }
  quixote::Batch Evaluate(const quixote::Batch& arguments) override {
    try {
      if (!interrupt.cancelled) {
        auto batch = Export(arguments);
        if (!stream) {
          connection.emplace(options, interrupt.Start());
          params["input_schema"] = Bin(Encode(batch->schema()));
          auto bound = Bind(*connection, options, std::move(params));
          stream.emplace(connection->Init(Row(wire::InitRequest(), bound.Init()), true));
        }
        auto result = connection->Exchange(*stream, batch, nullptr);
        if (!result || !result->batch || result->batch->num_columns() != 1 ||
            result->batch->num_rows() != batch->num_rows())
          throw std::runtime_error("Expected one VGI scalar result per input row");
        if (options.observe) options.observe(*result->batch);
        return Import(result->batch);
      }
    } catch (...) {
      if (!interrupt.cancelled) throw;
    }
    throw quixote::EngineError(quixote::ErrorCode::Cancelled, "VGI scalar cancelled");
  }
};
}  // namespace

void Catalog::RegisterScalar(quixote::Session& session, std::string sql_name, std::string schema,
                             std::string function, std::vector<quixote::Type> arguments,
                             quixote::Type result) const {
  Fields params{{"attach_opaque_data", impl_->token},
                {"schema_path", Path(schema)},
                {"function_name", Text(function)},
                {"function_type", Enum("SCALAR")},
                {"arguments", Arguments({})}};
  session.RegisterFunction(std::move(sql_name), std::move(arguments), result,
                           [attachment = impl_, params = std::move(params)] {
                             return std::make_shared<ScalarEvaluator>(attachment, attachment->options,
                                                                      params);
                           });
}
#endif
}  // namespace vq

namespace vq {
namespace {
using ReaderPtr = std::shared_ptr<arrow::RecordBatchReader>;
using Key = std::vector<std::shared_ptr<arrow::Scalar>>;
struct Hash {
  size_t operator()(const Key& key) const {
    size_t h = 0;
    for (auto& k : key) h = h * 31 + k->hash();
    return h;
  }
};
struct Equal {
  bool operator()(const Key& l, const Key& r) const {
    return std::ranges::equal(l, r, [](auto& a, auto& b) { return a->Equals(*b); });
  }
};
Batch Aggregate(Connection& client, const Options& options, Fields base, ReaderPtr input,
                const std::vector<std::string>& groups) {
  auto schema = input->schema();
  std::vector<int> keys, values;
  for (auto& name : groups) {
    int i = schema->GetFieldIndex(name);
    if (i < 0 || std::find(keys.begin(), keys.end(), i) != keys.end())
      throw std::invalid_argument("Invalid aggregate group " + name);
    keys.push_back(i);
  }
  for (int i = 0; i < schema->num_fields(); ++i)
    if (std::find(keys.begin(), keys.end(), i) == keys.end()) values.push_back(i);
  auto in = Get(Get(arrow::RecordBatch::MakeEmpty(schema))->SelectColumns(values))->schema();
  auto bind = base;
  bind["input_schema"] = Bin(Encode(in));
  bind["arguments"] = Arguments({});
  bind["settings"] = Optional(options.settings);
  bind["secrets"] = Optional(options.secrets);
  auto result = client.Call("aggregate_bind", Wrap(Row(wire::AggregateBindRequest(), bind)));
  base["execution_id"] = result->GetColumnByName("execution_id");
  auto ids = [](int64_t n) {
    arrow::Int64Builder builder;
    for (int64_t i = 0; i < n; i++) Check(builder.Append(i));
    return Bin(
        Encode(arrow::RecordBatch::Make(arrow::schema({arrow::field("group_id", arrow::int64(), false)}),
                                        n, arrow::ArrayVector{Get(builder.Finish())})));
  };
  int64_t group_count = keys.empty() ? 1 : 0;
  auto cleanup = [&]() {
    try {
      auto fields = base;
      fields["group_ids_batch"] = ids(group_count);
      client.Call("aggregate_destructor", Wrap(Row(wire::AggregateDestructorRequest(), fields)), false);
    } catch (...) {
    }
  };
  try {
    std::unordered_map<Key, int64_t, Hash, Equal> lookup;
    std::vector<std::unique_ptr<arrow::ArrayBuilder>> distinct;
    for (int i : keys) distinct.push_back(Get(arrow::MakeBuilder(schema->field(i)->type())));
    while (auto batch = Get(input->Next())) {
      arrow::Int64Builder builder;
      for (int64_t j = 0; j < batch->num_rows(); j++) {
        Key key;
        for (int i : keys) key.push_back(Get(batch->column(i)->GetScalar(j)));
        auto [it, added] = lookup.emplace(key, lookup.size());
        group_count = lookup.size();
        if (added)
          for (size_t k = 0; k < key.size(); ++k) Check(distinct[k]->AppendScalar(*key[k]));
        Check(builder.Append(it->second));
      }
      auto data = Get(Get(batch->SelectColumns(values))
                          ->AddColumn(0, arrow::field("__vgi_group_id", arrow::int64(), false),
                                      Get(builder.Finish())));
      auto fields = base;
      fields["input_batch"] = Bin(Encode(data));
      client.Call("aggregate_update", Wrap(Row(wire::AggregateUpdateRequest(), fields)), false);
    }
    auto fields = base;
    fields["group_ids_batch"] = ids(group_count);
    fields["output_schema"] = result->GetColumnByName("output_schema");
    auto output = Decode(
        Bytes(client.Call("aggregate_finalize", Wrap(Row(wire::AggregateFinalizeRequest(), fields))),
              "result_batch"));
    for (size_t i = 0; i < keys.size(); ++i)
      output = Get(output->AddColumn(i, schema->field(keys[i]), Get(distinct[i]->Finish())));
    cleanup();
    return output;
  } catch (...) {
    cleanup();
    throw;
  }
}
}  // namespace
quixote::Query Catalog::Exchange(const quixote::Session& session, std::string kind, std::string path,
                                 std::string name, const quixote::Query& query,
                                 std::vector<std::string> groups) const {
  if (kind != "scalar" && kind != "in_out" && kind != "aggregate")
    throw std::invalid_argument("Unknown exchange kind");
  if (!groups.empty() && kind != "aggregate") throw std::invalid_argument("Only aggregates have groups");
  ArrowArrayStream stream{};
  quixote::ExportStream(query.Stream(), &stream);
  auto input = Get(arrow::ImportRecordBatchReader(&stream));
  std::lock_guard lock(impl_->mutex);
  auto& conn = impl_->client;
  Fields base{
      {"attach_opaque_data", impl_->token}, {"schema_path", Path(path)}, {"function_name", Text(name)}};
  if (kind == "aggregate") {
    auto batch = Import(Aggregate(conn, impl_->options, base, input, groups));
    return session.FromTable(quixote::Table::FromBatches(batch.schema(), {batch}));
  }
  bool scalar = kind == "scalar", finalize = false;
  // The input columns are supplied by input_schema. Only constants belong in arguments.
  if (!scalar)
    for (auto& item : impl_->ListObjects(conn, path, "TABLE_FUNCTION"))
      if (Bytes(item, "name") == name) finalize |= Flag(item, "has_finalize");
  base["arguments"] = Arguments({});
  base["function_type"] = Enum(scalar ? "SCALAR" : "TABLE");
  base["input_schema"] = Bin(Encode(input->schema()));
  auto bound = Bind(conn, impl_->options, base);
  auto params = bound.Init();
  if (!scalar) {
    params["phase"] = Enum("INPUT");
    std::random_device random;
    std::string id(16, 0);
    for (auto& ch : id) ch = static_cast<char>(random());
    params["substream_id"] = Bin(id);
  }
  auto exchange = conn.Init(Row(wire::InitRequest(), params), true);
  auto header = std::visit([](auto& s) { return s.header().value().batch; }, exchange);
  std::vector<quixote::Batch> out;
  auto batch = Get(input->Next());
  if (!batch) batch = Get(arrow::RecordBatch::MakeEmpty(input->schema()));
  do {
    bool more = false;
    do {
      auto data = more ? batch->Slice(0, 0) : batch;
      auto md = more ? arrow::key_value_metadata({"vgi.status"}, {"CONTINUE"}) : nullptr;
      auto response = conn.Exchange(exchange, data, md);
      if (!response) throw std::runtime_error("VGI exchange ended before reply");
      out.push_back(Import(response->batch));
      auto meta = response->custom_metadata;
      more = meta && meta->Get("vgi.status").ValueOr("") == "HAVE_MORE_OUTPUT";
    } while (more);
  } while ((batch = Get(input->Next())));
  conn.Close(exchange);
  if (finalize) {
    params["phase"] = Enum("FINALIZE");
    params["execution_id"] = header->GetColumnByName("execution_id");
    params["init_opaque_data"] = header->GetColumnByName("opaque_data");
    auto finish = conn.Init(Row(wire::InitRequest(), params));
    while (!std::visit([](auto& s) { return s.finished(); }, finish)) {
      auto data = conn.Tick(finish);
      if (!data) break;
      out.push_back(Import(data->batch));
    }
    conn.Close(finish);
  }
  return session.FromTable(quixote::Table::FromBatches(ImportSchema(bound.schema), std::move(out)));
}
}  // namespace vq
