#pragma once
#include <chrono>
#include <mutex>

#include "wire.h"

namespace vq {
struct Cache {
  std::mutex mutex;
  std::string key;
  std::chrono::steady_clock::time_point expiry{};
  std::vector<Batch> batches;
};
std::shared_ptr<quixote::BatchSource> Scan(const Options&, Fields, quixote::Schema, std::vector<int>,
                                           bool splits, std::shared_ptr<Cache>);
}  // namespace vq
