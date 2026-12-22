#include "scan.h"

#include <arrow/util/byte_size.h>

#include <atomic>
#include <charconv>
#include <condition_variable>
#include <deque>
#include <thread>

namespace vq {
namespace {
using Item = std::optional<rpc::AnnotatedBatch>;
using Clock = std::chrono::steady_clock;

// A lane owns its connection. Only that lane reads, closes or cancels the stream.
struct Cursor {
  const std::atomic<bool>& cancelled;
  Connection connection;
  std::optional<Stream> stream;
  std::deque<Batch> requests;
  Cursor(const Options& options, const std::atomic<bool>& stop, std::stop_token token)
      : cancelled(stop), connection(options, token) {}
  ~Cursor() {
    if (stream) connection.Abandon(*stream);
  }
  Item Next() {
    for (;;) {
      if (cancelled) return {};
      if (!stream) {
        if (requests.empty()) return {};
        stream.emplace(connection.Init(requests.front()));
        requests.pop_front();
        if (cancelled) return {};
      }
      auto batch =
          std::visit([](auto& s) { return s.finished(); }, *stream) ? Item{} : connection.Tick(*stream);
      if (batch) return batch;
      connection.Close(*stream);
      stream.reset();
    }
  }
};

// One page at a time, with at most one queued batch per reader on average.
struct Page {
  std::mutex mutex;
  std::condition_variable_any changed;
  std::deque<rpc::AnnotatedBatch> ready;
  std::exception_ptr failure;
  size_t active = 0;
  std::vector<std::unique_ptr<Cursor>> lanes;
  std::vector<std::jthread> threads;
  ~Page() {
    for (auto& t : threads) t.request_stop();
  }
  void Start() {
    active = lanes.size();
    if (active <= 1) return;
    for (auto& lane : lanes)
      threads.emplace_back([this, c = lane.get()](std::stop_token stop) {
        try {
          while (!stop.stop_requested()) {
            auto batch = c->Next();
            if (!batch) break;
            std::unique_lock lock(mutex);
            if (!changed.wait(lock, stop, [&] { return ready.size() < lanes.size(); })) break;
            ready.push_back(std::move(*batch));
            changed.notify_all();
          }
        } catch (...) {
          std::lock_guard lock(mutex);
          failure = std::current_exception();
        }
        std::lock_guard lock(mutex);
        --active;
        changed.notify_all();
      });
  }
  Item Next() {
    if (lanes.size() == 1) return lanes[0]->Next();
    std::unique_lock lock(mutex);
    changed.wait(lock, [&] { return !active || failure || !ready.empty(); });
    if (failure) std::rethrow_exception(failure);
    if (ready.empty()) return {};
    auto item = std::move(ready.front());
    ready.pop_front();
    changed.notify_all();
    return item;
  }
};

struct Source final : quixote::BatchSource {
  std::atomic<bool> cancelled{false};
  std::stop_source stop;
  std::jthread interrupt;
  Options options;
  Fields params;
  quixote::Schema output;
  std::vector<int> columns;
  Batch request;
  std::unique_ptr<Connection> planner;
  std::deque<Array> cursors;
  std::unique_ptr<Page> page;
  std::shared_ptr<Cache> cache;
  std::string key;
  size_t remaining = 0;
  std::chrono::seconds ttl{};
  std::vector<Batch> saved;
  size_t replay = 0;
  bool cached = false;
  const quixote::Schema& schema() const override { return output; }
  void Plan() {
    if (!planner) planner = std::make_unique<Connection>(options, stop.get_token());
    if (cancelled) return;
    auto fields = params;
    fields["filters_complete"] = One(arrow::BooleanScalar(false));
    fields["cursor"] = cursors.front();
    cursors.pop_front();
    auto plan =
        planner->Call("table_function_plan", Wrap(Row(wire::TableFunctionPlanRequest(), fields)));
    for (auto& next : Items(plan, "next_cursors")) cursors.push_back(Bin(next));
    auto splits = Items(plan, "splits");
    auto width = std::min(splits.size(), options.parallelism);
    if (auto cap = plan->GetColumnByName("max_workers"); cap && cap->IsValid(0)) {
      auto count = Get(Get(cap->GetScalar(0))->CastTo(arrow::int64()));
      auto limit = static_cast<arrow::Int64Scalar&>(*count).value;
      if (limit > 0) width = std::min(width, size_t(limit));
    }
    page = std::make_unique<Page>();
    for (size_t i = 0; i < width; ++i) {
      if (cancelled) return;
      page->lanes.push_back(std::make_unique<Cursor>(options, cancelled, stop.get_token()));
    }
    fields["execution_id"] = plan->GetColumnByName("execution_id");
    fields["init_opaque_data"] = plan->GetColumnByName("init_opaque_data");
    for (size_t i = 0; i < splits.size(); ++i) {
      if (cancelled) return;
      fields["split_tokens"] = List(One(arrow::LargeBinaryScalar(Bytes(Decode(splits[i]), "token"))));
      page->lanes[i % width]->requests.push_back(Row(wire::InitRequest(), fields));
    }
    page->Start();
  }
  void Capture(const rpc::AnnotatedBatch& item) {
    if (!cache) return;
    auto md = item.custom_metadata;
    if (md && md->Contains("vgi.cache.no_store")) {
      cache.reset();
      saved.clear();
      return;
    }
    if (saved.empty() && md && md->Get("vgi.cache.scope").ValueOr("catalog") == "catalog") {
      auto text = md->Get("vgi.cache.ttl").ValueOr("");
      uint32_t seconds = 0;
      auto [end, err] = std::from_chars(text.data(), text.data() + text.size(), seconds);
      if (err == std::errc{} && end == text.data() + text.size()) ttl = std::chrono::seconds(seconds);
    }
    auto size = size_t(arrow::util::TotalBufferSize(*item.batch)) + 128;
    if (!ttl.count() || size > remaining) {
      cache.reset();
      saved.clear();
      return;
    }
    remaining -= size;
    saved.push_back(item.batch);
  }
  std::optional<quixote::Batch> Next() override {
    try {
      return Read();
    } catch (...) {
      if (cancelled) return {};
      throw;
    }
  }
  std::optional<quixote::Batch> Read() {
    if (cancelled) return {};
    if (!cached && !options.url.empty() && !interrupt.joinable()) {
      // HTTP stop callbacks can take a socket lock. Dispatch them off the
      // cancelling thread, sharing one signal across the planner and all lanes.
      interrupt = std::jthread([this] {
        cancelled.wait(false);
        stop.request_stop();
      });
    }
    if (request) {
      page = std::make_unique<Page>();
      page->lanes.push_back(std::make_unique<Cursor>(options, cancelled, stop.get_token()));
      page->lanes.front()->requests.push_back(std::move(request));
    }
    Batch b;
    if (cached) {
      if (replay == saved.size()) return {};
      b = saved[replay++];
    } else
      for (;;) {
        if (cancelled) return {};
        if (!page) {
          if (cursors.empty()) {
            // Only reaching EOF commits a cache entry. Errors and LIMIT discard partial data.
            if (cache && !saved.empty()) {
              std::lock_guard lock(cache->mutex);
              cache->key = std::move(key);
              cache->expiry = Clock::now() + ttl;
              cache->batches = std::move(saved);
            }
            return {};
          }
          Plan();
          if (cancelled) return {};
        }
        auto item = page->Next();
        if (cancelled) return {};
        if (!item) {
          page.reset();
          continue;
        }
        b = item->batch;
        if (options.observe) options.observe(*b);
        Capture(*item);
        break;
      }
    if (cancelled) return {};
    if (output.fields.empty()) return Import(Get(b->SelectColumns({})));
    return Import(columns.empty() ? b : Get(b->SelectColumns(columns)));
  }
  // Quixote can call this concurrently with Next(). Only the reader owns the RPC state.
  void RequestCancel() noexcept override {
    cancelled = true;
    if (options.url.empty())
      stop.request_stop();  // Local streams only poll the token.
    else
      cancelled.notify_all();
  }
  ~Source() override { RequestCancel(); }
};
}  // namespace
std::shared_ptr<quixote::BatchSource> Scan(const Options& options, Fields params, quixote::Schema output,
                                           std::vector<int> columns, bool splits,
                                           std::shared_ptr<Cache> cache) {
  auto s = std::make_shared<Source>();
  s->options = options;
  s->output = std::move(output);
  s->columns = std::move(columns);
  if (splits) {
    if (!options.parallelism) throw std::invalid_argument("parallelism must be positive");
    s->params = std::move(params);
    s->cursors.push_back(nullptr);
    return s;
  }
  auto request = Row(wire::InitRequest(), params);
  if (options.cache_bytes && !options.secrets) {
    // Bind values and identity are fixed by the producer. Key only variable fields.
    s->key = Encode(Get(request->SelectColumns({request->schema()->GetFieldIndex("projection_ids"),
                                                request->schema()->GetFieldIndex("pushdown_filters")})));
    if (s->key.size() < options.cache_bytes) {
      std::lock_guard lock(cache->mutex);
      if (cache->key == s->key && Clock::now() < cache->expiry) {
        s->cached = true;
        s->saved = cache->batches;
        return s;
      }
      s->cache = cache;
      s->remaining = options.cache_bytes - s->key.size();
    }
  }
  s->request = std::move(request);
  return s;
}
}  // namespace vq
