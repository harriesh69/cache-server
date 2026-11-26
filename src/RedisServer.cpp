#include "../include/RedisServer.h"
#include "../include/RedisCommandHandler.h"
#include "../include/Runtime.h"

#include <array>
#include <cerrno>
#include <cstring>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace std;

namespace {

// Stop reading from a client once this many reply bytes are queued for it.
// Without this, a client that pipelines commands but never reads replies
// could make the server buffer unbounded memory.
constexpr size_t kOutputHighWater = 4 * 1024 * 1024;
constexpr int kMaxEvents = 256;
constexpr int kPollTimeoutMs = 100;  // how quickly workers notice stop()

struct Connection {
    RedisCommandHandler handler;
    string output;          // replies not yet accepted by the kernel
    size_t outputSent = 0;  // bytes of `output` already sent
    bool readingPaused = false;
};

void closeConnection(int epollFd, int fd, unordered_map<int, Connection>& connections) {
    epoll_ctl(epollFd, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    connections.erase(fd);
    --RuntimeMetrics::instance().connectedClients;
}

// Send as much queued output as the socket accepts. Returns false on a fatal
// socket error.
bool flushOutput(int fd, Connection& conn) {
    while (conn.outputSent < conn.output.size()) {
        const ssize_t n = ::send(fd, conn.output.data() + conn.outputSent,
                                 conn.output.size() - conn.outputSent, MSG_NOSIGNAL);
        if (n > 0) {
            conn.outputSent += static_cast<size_t>(n);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return true;  // kernel buffer full; wait for EPOLLOUT
        } else {
            return false;
        }
    }
    conn.output.clear();
    conn.outputSent = 0;
    return true;
}

// Choose epoll interest from the connection state: always watch for writes
// while output is pending, and stop watching reads while over the high-water
// mark (backpressure).
void updateInterest(int epollFd, int fd, Connection& conn) {
    const size_t pending = conn.output.size() - conn.outputSent;
    conn.readingPaused = pending > kOutputHighWater;
    epoll_event ev{};
    ev.data.fd = fd;
    ev.events = EPOLLRDHUP;
    if (!conn.readingPaused) ev.events |= EPOLLIN;
    if (pending > 0) ev.events |= EPOLLOUT;
    epoll_ctl(epollFd, EPOLL_CTL_MOD, fd, &ev);
}

}  // namespace

RedisServer::RedisServer(int port, size_t workerCount)
    : port(port), workerCount(workerCount == 0 ? 1 : workerCount) {}

int RedisServer::openListener() const {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;
    const int on = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
    // Every worker binds the same port; the kernel load-balances accepts.
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &on, sizeof(on)) < 0) {
        ::close(fd);
        return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0 ||
        ::listen(fd, SOMAXCONN) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

void RedisServer::workerLoop(size_t id) {
    auto& logger = Logger::instance();
    auto& metrics = RuntimeMetrics::instance();
    const int listenFd = openListener();
    if (listenFd < 0) {
        logger.error("listen_failed", "worker=" + to_string(id) + " port=" +
                                          to_string(port) + " err=" + strerror(errno));
        return;
    }
    const int epollFd = epoll_create1(EPOLL_CLOEXEC);
    epoll_event listenEv{};
    listenEv.events = EPOLLIN;
    listenEv.data.fd = listenFd;
    epoll_ctl(epollFd, EPOLL_CTL_ADD, listenFd, &listenEv);
    ++listenersReady;

    unordered_map<int, Connection> connections;
    array<epoll_event, kMaxEvents> events{};
    array<char, 64 * 1024> buffer{};

    while (running.load(memory_order_relaxed)) {
        const int ready = epoll_wait(epollFd, events.data(), kMaxEvents, kPollTimeoutMs);
        if (ready < 0) {
            if (errno == EINTR) continue;
            logger.error("epoll_wait", strerror(errno));
            break;
        }
        for (int i = 0; i < ready; ++i) {
            const int fd = events[i].data.fd;
            const uint32_t flags = events[i].events;

            if (fd == listenFd) {
                // Accept everything queued; listener is non-blocking.
                for (;;) {
                    const int client = ::accept4(listenFd, nullptr, nullptr,
                                                 SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (client < 0) break;  // EAGAIN, or transient error
                    const int on = 1;
                    setsockopt(client, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
                    epoll_event ev{};
                    ev.events = EPOLLIN | EPOLLRDHUP;
                    ev.data.fd = client;
                    if (epoll_ctl(epollFd, EPOLL_CTL_ADD, client, &ev) < 0) {
                        ::close(client);
                        continue;
                    }
                    connections.try_emplace(client);
                    ++metrics.connectedClients;
                    ++metrics.totalConnections;
                }
                continue;
            }

            auto found = connections.find(fd);
            if (found == connections.end()) continue;
            Connection& conn = found->second;
            bool closeIt = (flags & EPOLLERR) != 0;

            if (!closeIt && (flags & EPOLLIN) && !conn.readingPaused) {
                // Drain the socket, then answer every complete command in it.
                for (;;) {
                    const ssize_t n = ::recv(fd, buffer.data(), buffer.size(), 0);
                    if (n > 0) {
                        conn.output += conn.handler.processInput(
                            string_view(buffer.data(), static_cast<size_t>(n)));
                        if (conn.output.size() - conn.outputSent > kOutputHighWater) break;
                    } else if (n == 0) {
                        closeIt = true;  // peer closed
                        break;
                    } else if (errno == EINTR) {
                        continue;
                    } else {
                        if (errno != EAGAIN && errno != EWOULDBLOCK) closeIt = true;
                        break;
                    }
                }
            }
            if (!closeIt && (flags & (EPOLLHUP | EPOLLRDHUP)) && conn.output.empty())
                closeIt = true;
            // Try to send replies immediately: usually the kernel accepts them
            // and we never need to wait for EPOLLOUT.
            if (!closeIt && !flushOutput(fd, conn)) closeIt = true;

            if (closeIt) closeConnection(epollFd, fd, connections);
            else updateInterest(epollFd, fd, conn);
        }
    }

    for (auto& item : connections) {
        ::close(item.first);
        --metrics.connectedClients;
    }
    ::close(epollFd);
    ::close(listenFd);
}

bool RedisServer::run() {
    vector<thread> workers;
    workers.reserve(workerCount);
    for (size_t i = 0; i < workerCount; ++i)
        workers.emplace_back(&RedisServer::workerLoop, this, i);

    // Wait briefly for listeners so startup failures are reported clearly.
    for (int i = 0; i < 50 && listenersReady.load() < workerCount; ++i)
        this_thread::sleep_for(chrono::milliseconds(10));
    if (listenersReady.load() == 0) {
        stop();
        for (auto& worker : workers) worker.join();
        return false;
    }
    Logger::instance().info("server_started", "port=" + to_string(port) +
                                                  " workers=" + to_string(listenersReady.load()));
    for (auto& worker : workers) worker.join();
    Logger::instance().info("server_stopped");
    return true;
}
