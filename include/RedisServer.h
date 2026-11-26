#ifndef REDIS_SERVER_H
#define REDIS_SERVER_H

#include <atomic>
#include <cstddef>

// Multi-reactor TCP server.
//
// Each worker thread owns its own listening socket (SO_REUSEPORT, so the
// kernel spreads new connections across workers) and its own epoll instance.
// A worker serves every connection it accepts with non-blocking I/O, so one
// thread handles thousands of clients and an idle client costs no thread.
class RedisServer {
public:
    RedisServer(int port, std::size_t workerCount);
    // Blocks until stop() is called. Returns false if no worker could bind.
    bool run();
    // Safe to call from a signal handler: only stores to a lock-free atomic.
    void stop() { running.store(false, std::memory_order_relaxed); }

private:
    void workerLoop(std::size_t id);
    int openListener() const;

    int port;
    std::size_t workerCount;
    std::atomic<bool> running{true};
    std::atomic<std::size_t> listenersReady{0};
};

#endif
