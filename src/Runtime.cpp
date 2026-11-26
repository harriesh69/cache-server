#include "../include/Runtime.h"
#include <ctime>
#include <iomanip>
#include <iostream>
#include <sstream>

using namespace std;
RuntimeMetrics& RuntimeMetrics::instance() { static RuntimeMetrics value; return value; }
RuntimeMetrics::RuntimeMetrics() : startedAt(chrono::steady_clock::now()) {}
long long RuntimeMetrics::uptimeSeconds() const {
    return chrono::duration_cast<chrono::seconds>(
        chrono::steady_clock::now() - startedAt).count();
}
Logger& Logger::instance() { static Logger value; return value; }
Logger::Logger() : file("redis_server.log", ios::app) {}
void Logger::info(const string& event, const string& detail) { write(Level::Info, event, detail); }
void Logger::error(const string& event, const string& detail) { write(Level::Error, event, detail); }
void Logger::write(Level level, const string& event, const string& detail) {
    lock_guard<mutex> lock(logMutex);
    const auto now = time(nullptr); tm timestamp{}; localtime_r(&now, &timestamp);
    ostringstream line;
    const string_view levelName = level == Level::Error ? "ERROR" : "INFO";
    line << put_time(&timestamp, "%Y-%m-%dT%H:%M:%S") << " level=" << levelName
         << " event=" << event;
    if (!detail.empty()) line << " detail=\"" << detail << '"';
    line << '\n';
    if (file) {
        file << line.str();
        if (level == Level::Error) file.flush();  // info lines are buffered
    }
    if (level == Level::Error) cerr << line.str();
}
