#include <quixote/error.h>

#include <algorithm>
#include <future>
#include <iostream>
#include <mutex>
#include <numeric>

#include "wire.h"

using namespace vq;
using Values = std::vector<std::string>;
bool Contains(const Values& values, std::string_view s) {
  return std::ranges::find(values, s) != values.end();
}
void Require(bool condition, std::string message) {
  if (!condition) throw std::runtime_error(message);
}
Values Read(const quixote::Query& query, int column = 0) {
  auto stream = query.Stream();
  Values result;
  while (auto batch = stream.Next()) {
    auto array = Export(*batch)->column(column);
    for (int64_t i = 0; i < array->length(); ++i) result.push_back(Get(array->GetScalar(i))->ToString());
  }
  return result;
}
#ifdef VGI_UPSTREAM
void TestCancellation(Options options) {
  // Hold the I/O thread inside the first Next() until Cancel() has returned.
  std::promise<void> entered, resume;
  auto gate = resume.get_future().share();
  options.observe = [&](const auto&) {
    entered.set_value();
    gate.wait();
  };
  quixote::Session session(quixote::Runtime::Make());
  Catalog(options, "cancel_test").Register(session);
  auto stream = session.Sql("select sum(n) from cancel_test.data.filter_echo_table").Stream();
  auto ready = entered.get_future().wait_for(std::chrono::seconds(10));
  session.Cancel();
  resume.set_value();
  Require(ready == std::future_status::ready, "read did not start");
  try {
    stream.Next();
  } catch (const quixote::EngineError& error) {
    if (error.code() == quixote::ErrorCode::Cancelled) return;
    throw;
  }
  throw std::runtime_error("expected cancellation");
}
#endif
int main(int argc, char** argv) try {
  Require(argc == 2, "expected worker or URL");
  Options options;
  std::string target = argv[1];
  if (target.starts_with("http"))
    options.url = target;
  else
    options.command = {target};
  options.parallelism = 2;
  options.cache_bytes = 4096;
  std::vector<std::pair<int64_t, int>> transfers;
  std::mutex mutex;
  options.observe = [&](auto& b) {
    std::lock_guard lock(mutex);
    transfers.emplace_back(b.num_rows(), b.num_columns());
  };
  quixote::Session session(quixote::Runtime::Make());
  Catalog catalog(options, "example");
#ifdef VGI_UPSTREAM
  catalog.Register(session);
  auto sql = [&](std::string_view statement) { return session.Sql(statement); };
  constexpr int string_rows = 100, join_rows = 100;
#else
  auto sql = [&](std::string_view statement) { return catalog.Sql(session, statement); };
  constexpr int string_rows = 1, join_rows = 7;
#endif
  auto expect = [&](std::string_view statement, Values values) {
    auto actual = Read(sql(statement));
    Require(actual == values, "Unexpected result for " + std::string(statement));
  };
  auto transferred = [&] {
    return std::accumulate(transfers.begin(), transfers.end(), int64_t{0},
                           [](int64_t rows, const auto& batch) { return rows + batch.first; });
  };
  Require(Contains(catalog.Schemas(), "data"), "schema discovery");
  Require(Contains(catalog.Objects("data"), "filter_echo_table"), "table discovery");
  session.RegisterQuery("events", catalog.Table(session, "data", "filter_echo_table"));
  auto sum = session.Sql("select sum(n) from events where n>=95");
  sum.Explain();
  Require(transfers.empty(), "eager scan");
  for (int i = 0; i < 2; ++i) Require(Read(sum) == Values{"485"}, "sum");
  Require(transfers == decltype(transfers){{5, 1}, {5, 1}}, "predicate/projection pushdown");
  transfers.clear();
  expect("select n from example.data.filter_echo_table limit 0", {});
  Require(transfers.empty(), "LIMIT 0 read a batch");
  expect("select count(*) from example.data.filter_echo_table", {"100"});
  Require(transfers == decltype(transfers){{100, 1}}, "row count carrier");
#ifdef VGI_UPSTREAM
  transfers.clear();
  expect(
      "select sum(a.n) from example.data.filter_echo_table a "
      "join example.data.filter_echo_table b on a.n=b.n where a.n>=95",
      {"485"});
  Require(transfers == decltype(transfers){{100, 1}}, "self join must reuse the scan");
  try {
    sql("select * from example.data.missing");
    throw std::runtime_error("unexpected table");
  } catch (const quixote::EngineError& e) {
    Require(std::string_view(e.what()).find("unknown table or view") != std::string_view::npos,
            e.what());
  }
  Catalog(options, "temporary").Register(session);
  auto retained = sql("select sum(n) from temporary.data.filter_echo_table where n>=95");
  Require(session.UnregisterCatalog("temporary"), "unregister");
  Require(Read(retained) == Values{"485"}, "attachment after unregister");
  TestCancellation(options);
#endif
  transfers.clear();
  expect("select median(n) from example.data.filter_echo_table where n>=95", {"97"});
  Require(transfers == decltype(transfers){{5, 1}}, "median scan pushdown");
  transfers.clear();
  expect("select sum(n) from example.data.filter_echo_table where n between 4 and 6", {"15"});
  Require(transferred() == 3, "two-sided range pushdown");
  expect("select count(*) from example.data.filter_echo_table natural join (values (1),(2)) as keys(n)",
         {"2"});
  expect("select pushed_filters from example.data.filter_echo_table where n>=95", Values(5, "n >= 95"));
  expect(
      "with filtered as (select s from example.data.filter_echo_table where n>=95 and s like '%8') "
      "select * from filtered",
      {"row_98"});
  expect("select n from example.data.filter_echo_table where n<2 or n>98 order by n", {"0", "1", "99"});
  transfers.clear();
  expect("select s from example.data.filter_echo_table where s='row_7'", {"row_7"});
  Require(transferred() == string_rows, "string predicate transfer");
  std::cout << "string equality transferred " << transferred() << " rows\n";
  expect("select s from example.data.filter_echo_table where s='row_7' and n>1", {"row_7"});
  expect("select count(*) from example.data.filter_echo_table where n>500", {"0"});
  transfers.clear();
  expect(
      "select n from example.data.filter_echo_table join (values (2),(5),(8)) as keys(k) on n=k order "
      "by n",
      {"2", "5", "8"});
  Require(transferred() == join_rows, "runtime range");
  std::cout << "sparse join transferred " << transferred() << " rows\n";
  expect(
      "select sum(n) from example.data.filter_echo_table join (values (2),(5),(8)) as keys(k) on n=k "
      "where n>=4",
      {"13"});
  std::cout << "catalog, filters, projection and joins passed" << std::endl;
  auto producer = [&](std::string_view query, std::string name, std::initializer_list<int64_t> args) {
    Args values;
    for (auto arg : args) values.push_back(arrow::MakeScalar(arg));
    return session.Sql(query, {{"src", catalog.Function(session, "main", name, values)}});
  };
  auto rows = Read(producer("select n from src order by n", "split_paginated", {10011, 9}));
  Require(rows.size() == 10011, "split cardinality");
  for (size_t i = 0; i < rows.size(); ++i)
    Require(rows[i] == std::to_string(i), "missing or duplicate split row");
  Require(Read(producer("select count(*) from src", "split_zero", {5})) == Values{"0"}, "zero splits");
  Require(Read(producer("select sum(n) from src where n>=100000", "sequence", {150000})) ==
              Values{"6249975000"},
          "sequence");
  auto limit = producer("select n from src limit 3", "sequence", {150000});
  for (int i = 0; i < 2; ++i) Require(Read(limit) == Values{"0", "1", "2"}, "early close");
  Require(Read(producer("select count(*) from (select n from src limit 3) as q", "split_sequence",
                        {100011, 10})) == Values{"3"},
          "split limit");
  std::cout << "paged splits, cancellation and repeat execution passed" << std::endl;
  auto input = sql("select n from example.data.filter_echo_table where n between 4 and 6");
  Require(Read(catalog.Exchange(session, "scalar", "main", "double", input)) == Values{"8", "10", "12"},
          "scalar");
  Require(Read(catalog.Exchange(session, "in_out", "main", "echo", input)) == Values{"4", "5", "6"},
          "in-out");
  Require(Read(catalog.Exchange(session, "aggregate", "main", "vgi_sum", input)) == Values{"15"},
          "aggregate");
  auto empty = sql("select n from example.data.filter_echo_table where n>500");
  Require(Read(catalog.Exchange(session, "scalar", "main", "double", empty)).empty(), "empty scalar");
#ifndef VGI_UPSTREAM
  expect("select sum(n) from vgi_table('main','sequence',10)", {"45"});
  expect(
      "select * from vgi_scalar('main','double',(select n from example.data.filter_echo_table where n "
      "between 4 and 6))",
      {"8", "10", "12"});
  expect(
      "select * from vgi_in_out('main','echo',(select n from example.data.filter_echo_table where n "
      "between 4 and 6))",
      {"4", "5", "6"});
  expect(
      "select * from vgi_aggregate('main','vgi_sum',(select n from example.data.filter_echo_table where "
      "n between 4 and 6))",
      {"15"});
#endif
  auto grouped =
      catalog.Exchange(session, "aggregate", "main", "vgi_sum",
                       session.Sql("select * from (values ('a',1),('b',10),('a',5)) as t(k,x)"), {"k"});
  Require(Read(grouped) == Values{"a", "b"} && Read(grouped, 1) == Values{"6", "10"},
          "grouped aggregate");
  std::cout << "exchanges and grouping passed" << std::endl;
  auto cached = catalog.Function(session, "main", "cache_nonce");
  transfers.clear();
  Require(Read(cached) == Read(cached) && transfers.size() == 1, "worker TTL");
  auto bypass = catalog.Function(session, "main", "cache_no_store", {arrow::MakeScalar(int64_t(5))});
  Require(Read(bypass) == Read(bypass) && transfers.size() == 3, "no store");
  options.settings = Row(arrow::schema({arrow::field("multiplier", arrow::int64())}),
                         {{"multiplier", One(arrow::Int64Scalar(3))}});
  auto secret =
      Get(arrow::StructArray::Make({Text("fixture")}, std::vector<std::string>{"secret_string"}));
  options.secrets =
      Row(arrow::schema({arrow::field("vgi_example", secret->type())}), {{"vgi_example", secret}});
  auto bound = [&] {
    Catalog configured(options, "example");
    Require(Read(configured.Exchange(session, "scalar", "main", "multiply_by_setting",
                                     session.Sql("select cast(7 as bigint) as x"))) == Values{"21"},
            "settings");
    auto secrets = configured.Function(session, "main", "secret_demo");
    Require(Read(session.Sql("select value from src", {{"src", secrets}})) == Values{"fixture"},
            "resolved secrets");
    return configured.Function(session, "main", "cache_nonce");
  }();
  transfers.clear();
  Read(bound);
  Read(bound);
  Require(transfers.size() == 2, "secret bypass and attachment lifetime");
  std::cout << "cache, settings and secrets passed" << std::endl;
} catch (const std::exception& e) {
  std::cerr << e.what() << "\n";
  return 1;
}
