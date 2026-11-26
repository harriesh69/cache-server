#ifndef RUNTIME_H
#define RUNTIME_H

#include <atomic>
#include <chrono>
#include <cstddef>
#include <fstream>
#include <mutex>
#include <string>

class RuntimeMetrics {
public:
    static RuntimeMetrics& instance();
    std::atomic<std::size_t> connectedClients{0};
    std::atomic<std::size_t> totalConnections{0};
    std::atomic<std::size_t> totalCommands{0};
    long long uptimeSeconds() const;
private:
    RuntimeMetrics();
    std::chrono::steady_clock::time_point startedAt;
};

// Structured line logger. Per-command logging is off by default because
// writing a log line for every command dominated request latency; enable it
// with --log-commands when debugging.
class Logger {
public:
    static Logger& instance();
    void info(const std::string& event, const std::string& detail = "");
    void error(const std::string& event, const std::string& detail = "");
    void setCommandLogging(bool enabled) { commandLogging.store(enabled, std::memory_order_relaxed); }
    bool commandLoggingEnabled() const { return commandLogging.load(std::memory_order_relaxed); }
private:
    enum class Level { Info, Error };
    Logger();
    void write(Level level, const std::string& event, const std::string& detail);
    std::mutex logMutex;
    std::ofstream file;
    std::atomic<bool> commandLogging{false};
};

#endif
