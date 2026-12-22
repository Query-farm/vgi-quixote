#include <charconv>
#include <iostream>

#include "vgi.h"
int main(int argc, char** argv) try {
  if (argc != 4) {
    std::cerr << "Usage: vgi-sql WORKER_OR_URL CATALOG SQL\n";
    return 2;
  }
  vq::Options o;
  std::string worker = argv[1];
  if (worker.starts_with("http://") || worker.starts_with("https://"))
    o.url = worker;
  else
    o.command = {worker};
  if (auto token = std::getenv("VGI_BEARER_TOKEN")) o.bearer_token = token;
  if (auto value = std::getenv("VGI_RPC_TIMEOUT_MS")) {
    int timeout;
    auto end = value + std::char_traits<char>::length(value);
    auto [ptr, ec] = std::from_chars(value, end, timeout);
    if (ec != std::errc{} || ptr != end || timeout <= 0 || timeout > 86400000)
      throw std::invalid_argument("VGI_RPC_TIMEOUT_MS must be an integer from 1 through 86400000");
    o.rpc_timeout = std::chrono::milliseconds(timeout);
  }
  if (std::getenv("VGI_QUIXOTE_TRACE"))
    o.observe = [](auto& b) {
      std::cerr << "VGI received " << b.num_rows() << " rows, " << b.num_columns()
                << (b.num_columns() == 1 ? " column\n" : " columns\n");
    };
  quixote::Session s(quixote::Runtime::Make());
  vq::Catalog c(std::move(o), argv[2]);
#ifdef VGI_UPSTREAM
  c.Register(s);
  auto result = s.Sql(argv[3]).Stream();
#else
  auto result = c.Sql(s, argv[3]).Stream();
#endif
  auto cell = [](std::string value) {
    if (value.find_first_of(",\"\r\n") == std::string::npos) {
      std::cout << value;
      return;
    }
    std::cout << char(34);
    for (auto ch : value) {
      if (ch == 34) std::cout << ch;
      std::cout << ch;
    }
    std::cout << char(34);
  };
  for (size_t i = 0; i < result.schema().fields.size(); i++) {
    if (i) std::cout << ",";
    cell(result.schema().fields[i].name);
  }
  std::cout << "\n";
  while (auto b = result.Next()) {
    auto batch = vq::Export(*b);
    for (int64_t row = 0; row < batch->num_rows(); ++row) {
      for (int i = 0; i < batch->num_columns(); ++i) {
        if (i) std::cout << ",";
        auto value = batch->column(i)->GetScalar(row);
        if (!value.ok()) throw std::runtime_error(value.status().ToString());
        if ((*value)->is_valid) cell((*value)->ToString());
      }
      std::cout << "\n";
    }
  }
} catch (const std::exception& e) {
  std::cerr << e.what() << "\n";
  return 1;
}
