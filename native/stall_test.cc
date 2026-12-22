#include <arpa/inet.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <future>
#include <iostream>

#include "scan.h"

using namespace std::chrono_literals;
namespace {
using Clock = std::chrono::steady_clock;

void Require(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

struct Descriptor {
  int fd = -1;
  ~Descriptor() {
    if (fd >= 0) close(fd);
  }
};

void WaitReadable(int fd) {
  pollfd p{fd, POLLIN, 0};
  Require(poll(&p, 1, 5000) == 1 && (p.revents & POLLIN), "no request arrived");
}

void Stall(const char* executable, bool http, bool cancel, bool large = false) {
  // The subprocess signals via a pipe after receiving one byte. For HTTP
  // the test itself accepts the connection and deliberately never responds.
  Descriptor listener, peer, marker;
  vq::Options options;
  const bool local_read = !http && !large;
  // Keep timeouts longer than the cancellation assertion for HTTP and writes.
  if (!cancel || local_read) options.http_timeout = options.subprocess_write_timeout = 1s;
  if (http) {
    listener.fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(addr);
    Require(bind(listener.fd, reinterpret_cast<sockaddr*>(&addr), length) == 0 &&
                listen(listener.fd, 1) == 0 &&
                getsockname(listener.fd, reinterpret_cast<sockaddr*>(&addr), &length) == 0,
            "listen");
    options.url = "http://127.0.0.1:" + std::to_string(ntohs(addr.sin_port));
  } else {
    int fds[2];
    Require(pipe(fds) == 0, "pipe");
    peer.fd = fds[0];
    marker.fd = fds[1];
    options.command = {executable, "--stall", std::to_string(marker.fd)};
  }
  auto source = vq::Scan(
      options,
      {{"bind_call", vq::Bin(large ? std::string(8 << 20, 'x') : "")}, {"output_schema", vq::Bin("")}},
      {}, {}, false, {});
  auto start = Clock::now();
  auto read = std::async(std::launch::async, [&] { return source->Next(); });
  if (http) {
    WaitReadable(listener.fd);
    peer.fd = accept(listener.fd, nullptr, nullptr);
  }
  WaitReadable(peer.fd);
  char byte;
  Require(::read(peer.fd, &byte, 1) == 1, "peer disconnected before sending");
  if (local_read) {
    Require(read.wait_for(1250ms) == std::future_status::timeout,
            "subprocess read ended at the HTTP or write timeout");
  }
  if (cancel) {
    start = Clock::now();
    source->RequestCancel();
    Require(Clock::now() - start < 250ms, "blocking RequestCancel");
    Require(read.wait_for(2s) == std::future_status::ready, "cancel did not interrupt stalled RPC");
    Require(!read.get(), "cancel returned data");
  } else {
    bool timed_out = false;
    try {
      (void)read.get();
    } catch (const vq::rpc::HttpClientError& e) {
      timed_out = http && e.kind() == vq::rpc::HttpClientErrorKind::TIMEOUT;
      if (!timed_out) throw;
    } catch (const std::exception& e) {
      timed_out =
          !http && large &&
          std::string_view(e.what()).find("subprocess write timed out") != std::string_view::npos;
      if (!timed_out) throw;
    }
    Require(timed_out && Clock::now() - start >= 900ms, "expected a transport timeout");
  }
  source.reset();
  auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start);
  Require(elapsed < 3s, "stalled worker cleanup took too long");
  if (!http) Require(waitpid(-1, nullptr, WNOHANG) == -1 && errno == ECHILD, "child not reaped");
  std::cout << (http ? "HTTP" : "subprocess") << (large ? " write" : " read")
            << (cancel ? " cancellation " : " timeout ") << elapsed.count() << " ms\n";
}
}  // namespace

int main(int argc, char** argv) try {
  if (argc == 3 && std::string_view(argv[1]) == "--stall") {
    signal(SIGTERM, SIG_IGN);
    char byte;
    if (read(STDIN_FILENO, &byte, 1) != 1 || write(std::stoi(argv[2]), &byte, 1) != 1) return 1;
    sleep(20);
    return 1;
  }
  const vq::Options defaults;
  Require(defaults.subprocess_write_timeout == 60s && defaults.http_timeout == 300s,
          "unexpected transport timeout defaults");
  Stall(argv[0], false, true);
  for (bool cancel : {true, false}) {
    Stall(argv[0], false, cancel, true);
    Stall(argv[0], true, cancel);
  }
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
