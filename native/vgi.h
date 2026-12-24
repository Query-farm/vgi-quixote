#pragma once
#include <arrow/api.h>
#include <quixote/query.h>

#include <chrono>
#include <functional>

namespace vq {
using Batch = std::shared_ptr<arrow::RecordBatch>;
using Args = std::vector<std::shared_ptr<arrow::Scalar>>;
struct Options {
  std::vector<std::string> command;
  std::string url, bearer_token;
  Batch options, settings, secrets;
  size_t parallelism = 1;
  size_t cache_bytes = 0;
  std::function<void(const arrow::RecordBatch&)> observe;
  // Subprocess reads wait for data or cancellation, regardless of these limits.
  std::chrono::seconds subprocess_write_timeout{60};
  std::chrono::seconds http_timeout{300};
  // May disclose keys from another table to this worker.
  bool allow_join_bounds = false;
};

class Catalog {
 public:
  Catalog(Options, std::string name);
  std::vector<std::string> Schemas() const;
  std::vector<std::string> Objects(std::string schema, std::string kind = "TABLE") const;
  quixote::Query Table(const quixote::Session&, std::string schema, std::string name) const;
  quixote::Query Function(const quixote::Session&, std::string schema, std::string name,
                          Args args = {}) const;
  quixote::Query Exchange(const quixote::Session&, std::string kind, std::string schema,
                          std::string name, const quixote::Query&,
                          std::vector<std::string> groups = {}) const;
#ifdef VGI_UPSTREAM
  void Register(quixote::Session&) const;
  void RegisterScalar(quixote::Session&, std::string sql_name, std::string schema, std::string function,
                      std::vector<quixote::Type> arguments, quixote::Type result) const;
#else
  quixote::Query Sql(const quixote::Session&, std::string_view sql) const;
#endif

 private:
  struct Impl;
  std::optional<quixote::Query> Lookup(const quixote::Session&, const std::string& schema,
                                       const std::string& name) const;
  std::shared_ptr<Impl> impl_;
  std::string name_;
};
Batch Export(const quixote::Batch&);
}  // namespace vq
