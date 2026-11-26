#include "../include/RedisDatabase.h"
#include "../include/RedisServer.h"
#include "../include/Runtime.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace std;

namespace {

struct Options {
    int port = 6379;
    size_t capacity = 100000;
    string policy = "lru";
    size_t workers = max(1u, thread::hardware_concurrency());
    string dumpFile = "dump.my_rdb";
    int saveIntervalSeconds = 300;
    bool logCommands = false;
};

void usage(const char* program) {
    cerr << "Usage: " << program << " [options]\n"
         << "  --port N             TCP port (default 6379)\n"
         << "  --capacity N         max keys before eviction (default 100000)\n"
         << "  --policy lru|lfu     eviction policy (default lru)\n"
         << "  --workers N          event-loop threads (default: CPU count)\n"
         << "  --dump FILE          snapshot path (default dump.my_rdb)\n"
         << "  --save-interval S    seconds between snapshots, 0 = off (default 300)\n"
         << "  --log-commands       log every command (slow; for debugging)\n"
         << "Legacy form also accepted: " << program << " [port] [capacity] [lru|lfu] [workers]\n";
}

Options parseOptions(int argc, char* argv[]) {
    Options opt;
    vector<string> args(argv + 1, argv + argc);
    vector<string> positional;
    for (size_t i = 0; i < args.size(); ++i) {
        const string& a = args[i];
        auto next = [&]() -> string {
            if (i + 1 >= args.size()) throw invalid_argument(a + " needs a value");
            return args[++i];
        };
        if (a == "--port") opt.port = stoi(next());
        else if (a == "--capacity") opt.capacity = stoull(next());
        else if (a == "--policy") opt.policy = next();
        else if (a == "--workers") opt.workers = stoull(next());
        else if (a == "--dump") opt.dumpFile = next();
        else if (a == "--save-interval") opt.saveIntervalSeconds = stoi(next());
        else if (a == "--log-commands") opt.logCommands = true;
        else if (a == "-h" || a == "--help") throw invalid_argument("help");
        else if (!a.empty() && a[0] == '-') throw invalid_argument("unknown option " + a);
        else positional.push_back(a);
    }
    if (positional.size() >= 1) opt.port = stoi(positional[0]);
    if (positional.size() >= 2) opt.capacity = stoull(positional[1]);
    if (positional.size() >= 3) opt.policy = positional[2];
    if (positional.size() >= 4) opt.workers = stoull(positional[3]);
    if (opt.port <= 0 || opt.port > 65535 || opt.capacity == 0 || opt.workers == 0 ||
        opt.saveIntervalSeconds < 0 || (opt.policy != "lru" && opt.policy != "lfu"))
        throw invalid_argument("value out of range");
    return opt;
}

RedisServer* activeServer = nullptr;
static_assert(atomic<bool>::is_always_lock_free, "stop flag must be signal-safe");

extern "C" void onSignal(int) {
    if (activeServer) activeServer->stop();
}

}  // namespace

int main(int argc, char* argv[]) {
    Options opt;
    try {
        opt = parseOptions(argc, argv);
    } catch (const exception& e) {
        if (string(e.what()) != "help") cerr << "Error: " << e.what() << "\n";
        usage(argv[0]);
        return 1;
    }

    Logger::instance().setCommandLogging(opt.logCommands);
    auto& db = RedisDatabase::getInstance();
    db.setCapacity(opt.capacity);
    db.setEvictionPolicy(opt.policy == "lfu" ? RedisDatabase::EvictionPolicy::LFU
                                             : RedisDatabase::EvictionPolicy::LRU);
    if (db.load(opt.dumpFile))
        cout << "Loaded snapshot " << opt.dumpFile << " (" << db.size() << " keys)\n";
    else
        cout << "No valid snapshot at " << opt.dumpFile << "; starting empty\n";

    RedisServer server(opt.port, opt.workers);
    activeServer = &server;
    struct sigaction action {};
    action.sa_handler = onSignal;
    sigemptyset(&action.sa_mask);
    sigaction(SIGINT, &action, nullptr);
    sigaction(SIGTERM, &action, nullptr);  // docker stop sends SIGTERM
    signal(SIGPIPE, SIG_IGN);

    // Background snapshots. A condition variable (not sleep) lets shutdown
    // wake this thread immediately instead of waiting out the interval.
    mutex saverMutex;
    condition_variable saverWake;
    bool saverStop = false;
    thread saver([&] {
        if (opt.saveIntervalSeconds == 0) return;
        unique_lock<mutex> lock(saverMutex);
        while (!saverWake.wait_for(lock, chrono::seconds(opt.saveIntervalSeconds),
                                   [&] { return saverStop; })) {
            if (!db.dump(opt.dumpFile)) Logger::instance().error("snapshot_failed", opt.dumpFile);
        }
    });

    cout << "Cache server on port " << opt.port << " | policy=" << opt.policy
         << " capacity=" << opt.capacity << " workers=" << opt.workers << endl;
    const bool ok = server.run();

    {
        lock_guard<mutex> lock(saverMutex);
        saverStop = true;
    }
    saverWake.notify_all();
    saver.join();
    if (!ok) {
        cerr << "Could not listen on port " << opt.port << "\n";
        return 1;
    }
    const bool saved = db.dump(opt.dumpFile);
    cout << (saved ? "Snapshot saved to " : "Snapshot FAILED for ") << opt.dumpFile << endl;
    return saved ? 0 : 1;
}
