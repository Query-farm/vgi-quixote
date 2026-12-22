// The RPC SDK's spawn options bound process shutdown only. Use its public stream
// transport with interruptible I/O for both directions of the worker's stdio.
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <system_error>
#include <thread>

#include "wire.h"

extern char** environ;

namespace vq {
namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

void CheckSystem(int error) {
  if (error) throw std::system_error(error, std::generic_category(), "VGI subprocess");
}

struct Worker {
  int sockets[2]{-1, -1};
  pid_t pid = -1;
  std::shared_ptr<const SubprocessIO> io;
  bool failed = false;

  bool Reaped() const {
    auto end = Clock::now() + 100ms;
    do {
      auto rc = waitpid(pid, nullptr, WNOHANG);
      if (rc == pid || (rc < 0 && errno == ECHILD)) return true;
      std::this_thread::sleep_for(2ms);
    } while (Clock::now() < end);
    return false;
  }

  ~Worker() {
    for (int fd : sockets)
      if (fd >= 0) close(fd);
    if (pid <= 0 || Reaped()) return;
    kill(pid, SIGTERM);
    if (Reaped()) return;
    kill(pid, SIGKILL);
    while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {
    }
  }

  void Start(const std::vector<std::string>& command) {
    if (command.empty() || command.front().empty()) throw std::invalid_argument("Missing worker");
    std::vector<char*> args;
    for (auto& arg : command) {
      if (arg.find('\0') != std::string::npos) throw std::invalid_argument("NUL in worker argument");
      args.push_back(const_cast<char*>(arg.c_str()));
    }
    args.push_back(nullptr);
    int type = SOCK_STREAM;
#ifdef SOCK_CLOEXEC
    type |= SOCK_CLOEXEC;
#endif
    if (socketpair(AF_UNIX, type, 0, sockets)) CheckSystem(errno);
    for (int& fd : sockets) {
      // Keep both descriptors clear of stdin/stdout even in a headless host.
      if (fd < 3) {
        int copy = fcntl(fd, F_DUPFD_CLOEXEC, 3);
        if (copy < 0) CheckSystem(errno);
        close(fd);
        fd = copy;
      }
      if (fcntl(fd, F_SETFD, FD_CLOEXEC)) CheckSystem(errno);
    }
    // Darwin can block on a large send even with MSG_DONTWAIT. Keep only
    // the parent endpoint nonblocking so the worker still sees normal stdio.
    int flags = fcntl(sockets[0], F_GETFL);
    if (flags < 0 || fcntl(sockets[0], F_SETFL, flags | O_NONBLOCK) < 0) CheckSystem(errno);
#ifdef SO_NOSIGPIPE
    int on = 1;
    if (setsockopt(sockets[0], SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on))) CheckSystem(errno);
#endif
    posix_spawn_file_actions_t actions;
    CheckSystem(posix_spawn_file_actions_init(&actions));
    int rc = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDIN_FILENO);
    if (!rc) rc = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDOUT_FILENO);
    pid_t child;
    if (!rc) rc = posix_spawnp(&child, args[0], &actions, nullptr, args.data(), environ);
    posix_spawn_file_actions_destroy(&actions);
    CheckSystem(rc);
    pid = child;
    close(sockets[1]);
    sockets[1] = -1;
  }

  // Bound each write across partial sends. A healthy worker may take arbitrarily
  // long to produce its next batch. Only an abandoned stream has a read deadline.
  arrow::Result<int64_t> Transfer(void* data, int64_t size, bool write) {
    if (failed) return arrow::Status::IOError("VGI subprocess connection closed");
    failed = true;  // Never reuse a partially read or written stream after an error.
    auto deadline = io->drain_deadline;
    if (write && !deadline) deadline = Clock::now() + io->write_timeout;
    int64_t pos = 0;
    while (pos < size) {
      if (io->stop.stop_requested()) return arrow::Status::Cancelled("VGI call cancelled");
      auto wait = 25ms;
      if (deadline) {
        auto left = std::chrono::ceil<std::chrono::milliseconds>(*deadline - Clock::now());
        if (left <= 0ms)
          return arrow::Status::IOError(io->drain_deadline ? "VGI subprocess drain timed out"
                                                           : "VGI subprocess write timed out");
        wait = std::min(wait, left);
      }
      auto p = static_cast<char*>(data) + pos;
      size_t len = std::min<int64_t>(size - pos, 1 << 20);
      int flags = MSG_DONTWAIT;
#ifdef MSG_NOSIGNAL
      flags |= MSG_NOSIGNAL;
#endif
      auto n = write ? send(sockets[0], p, len, flags) : recv(sockets[0], p, len, MSG_DONTWAIT);
      if (n > 0) {
        pos += n;
        continue;
      }
      if (n == 0) {
        if (write) return arrow::Status::IOError("VGI worker stopped reading");
        break;
      }
      if (errno == EINTR) continue;
      if (errno != EAGAIN && errno != EWOULDBLOCK)
        return arrow::Status::IOError("VGI worker I/O: ", std::generic_category().message(errno));
      pollfd fd{sockets[0], static_cast<short>(write ? POLLOUT : POLLIN), 0};
      if (poll(&fd, 1, static_cast<int>(wait.count())) < 0 && errno != EINTR)
        return arrow::Status::IOError("VGI worker poll: ", std::generic_category().message(errno));
    }
    failed = false;
    return pos;
  }
};

template <class Base>
struct Endpoint : Base {
  std::shared_ptr<Worker> worker;
  int64_t position = 0;
  explicit Endpoint(std::shared_ptr<Worker> w) : worker(std::move(w)) {}
  bool closed() const override { return !worker; }
  arrow::Status Close() override {
    worker.reset();
    return arrow::Status::OK();
  }
  arrow::Result<int64_t> Tell() const override { return position; }
};

struct Input final : Endpoint<arrow::io::InputStream> {
  using Endpoint::Endpoint;
  arrow::Result<int64_t> Read(int64_t size, void* data) override {
    if (!worker) return arrow::Status::IOError("Closed worker input");
    ARROW_ASSIGN_OR_RAISE(auto n, worker->Transfer(data, size, false));
    position += n;
    return n;
  }
  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t size) override {
    ARROW_ASSIGN_OR_RAISE(auto data, arrow::AllocateResizableBuffer(size));
    ARROW_ASSIGN_OR_RAISE(auto n, Read(size, data->mutable_data()));
    if (n != size) ARROW_RETURN_NOT_OK(data->Resize(n));
    return std::shared_ptr<arrow::Buffer>(std::move(data));
  }
};
struct Output final : Endpoint<arrow::io::OutputStream> {
  using Endpoint::Endpoint;
  arrow::Status Write(const void* data, int64_t size) override {
    if (!worker) return arrow::Status::IOError("Closed worker output");
    ARROW_ASSIGN_OR_RAISE(auto n, worker->Transfer(const_cast<void*>(data), size, true));
    position += n;
    return arrow::Status::OK();
  }
};
}  // namespace

rpc::ClientTransport SpawnWorker(const std::vector<std::string>& args,
                                 std::shared_ptr<const SubprocessIO> io) {
  auto worker = std::make_shared<Worker>();
  worker->io = std::move(io);
  worker->Start(args);
  return rpc::ClientTransport::from_streams(std::make_shared<Input>(worker),
                                            std::make_shared<Output>(worker));
}
}  // namespace vq
