#include "../include/RedisCommandHandler.h"
#include "../include/RedisDatabase.h"
#include "../include/Runtime.h"

#include <algorithm>
#include <cctype>
#include <functional>
#include <sstream>
#include <stdexcept>
#include <unordered_map>
#include <utility>

using namespace std;

namespace {
enum class FrameStatus { Complete, Incomplete, Malformed };

pair<FrameStatus, size_t> respFrameLength(const string& input) {
    if (input.empty()) return {FrameStatus::Incomplete, 0};
    if (input.front() != '*') {
        const auto end = input.find('\n');
        return end == string::npos ? make_pair(FrameStatus::Incomplete, 0UL)
                                   : make_pair(FrameStatus::Complete, end + 1);
    }
    auto lineEnd = input.find("\r\n", 1);
    if (lineEnd == string::npos) return {FrameStatus::Incomplete, 0};
    int elements;
    try { elements = stoi(input.substr(1, lineEnd - 1)); }
    catch (...) { return {FrameStatus::Malformed, lineEnd + 2}; }
    if (elements < 0 || elements > 1024) return {FrameStatus::Malformed, lineEnd + 2};
    size_t position = lineEnd + 2;
    for (int i = 0; i < elements; ++i) {
        if (position >= input.size()) return {FrameStatus::Incomplete, 0};
        if (input[position] != '$') return {FrameStatus::Malformed, position + 1};
        lineEnd = input.find("\r\n", position + 1);
        if (lineEnd == string::npos) return {FrameStatus::Incomplete, 0};
        long long length;
        try { length = stoll(input.substr(position + 1, lineEnd - position - 1)); }
        catch (...) { return {FrameStatus::Malformed, lineEnd + 2}; }
        if (length < 0 || length > 16 * 1024 * 1024)
            return {FrameStatus::Malformed, lineEnd + 2};
        position = lineEnd + 2;
        if (static_cast<size_t>(length) > input.size() - position)
            return {FrameStatus::Incomplete, 0};
        position += static_cast<size_t>(length);
        if (input.size() - position < 2) return {FrameStatus::Incomplete, 0};
        if (input.compare(position, 2, "\r\n") != 0)
            return {FrameStatus::Malformed, position + 2};
        position += 2;
    }
    return {FrameStatus::Complete, position};
}
}
// RESP parser:
// *2\r\n$4\r\n\PING\r\n$4\r\nTEST\r\n
// *2 -> array has 2 elements
// $4 -> next string has 4 characters
// PING
// TEST

vector<string> parseRespCommand(const string &input) { // no changes be made to input!
    vector<string> tokens;
    if (input.empty()) return tokens;

    // doesn't start with ' * ' then it is simply normal commands
    if (input[0] != '*') {
        istringstream iss(input);
        string token;
        while (iss >> token)
            tokens.push_back(token);
        return tokens;
    }

    size_t pos = 0;
    if (input[pos] != '*') return tokens; // we got it already!
    pos++;

    // crlf = Carriage Return (\r), Line Feed (\n)
    size_t crlf = input.find("\r\n", pos); // find the ' /r/n ' substring can made better using string matches!!
    if (crlf == string::npos) return tokens;

    int numElements = stoi(input.substr(pos, crlf - pos)); // no of elements
    pos = crlf + 2; // note /r is one character !

    for (int i = 0; i < numElements; i++) {
        if (pos >= input.size() || input[pos] != '$') break; // format error
        pos++; // skip '$'

        crlf = input.find("\r\n", pos); // find next occ of this after ind!
        if (crlf == string::npos) break;
        int len = stoi(input.substr(pos, crlf - pos)); // len of commands
        pos = crlf + 2;

        if (pos + len > input.size()) break;
        string token = input.substr(pos, len);
        tokens.push_back(token);
        pos += len + 2; // skip token and CRLF
    }
    return tokens;
} // simple find no of commands -> no of chars in the commands -> extract the command!

//----------------------
// Common Commands
//----------------------
static string handlePing(const vector<string>& /*tokens*/, RedisDatabase& /*db*/) {
    return "+PONG\r\n";
}

static string handleEcho(const vector<string>& tokens, RedisDatabase& /*db*/) {
    if (tokens.size() < 2)
        return "-Error: ECHO requires a message\r\n";
    return "$" + to_string(tokens[1].size()) + "\r\n" + tokens[1] + "\r\n";
}

static string handleFlushAll(const vector<string>& /*tokens*/, RedisDatabase& db) {
    db.flushAll();
    return "+OK\r\n";
}

static string handleInfo(const vector<string>&, RedisDatabase& db) {
    const auto stats = db.getStatistics();
    const auto& runtime = RuntimeMetrics::instance();
    const auto requests = stats.hits + stats.misses;
    const double hitRate = requests == 0 ? 0.0 :
        (100.0 * static_cast<double>(stats.hits) / static_cast<double>(requests));
    ostringstream info;
    info << "# Server\r\n"
         << "uptime_in_seconds:" << runtime.uptimeSeconds() << "\r\n"
         << "connected_clients:" << runtime.connectedClients.load() << "\r\n"
         << "total_connections_received:" << runtime.totalConnections.load() << "\r\n"
         << "total_commands_processed:" << runtime.totalCommands.load() << "\r\n"
         << "# Cache\r\n"
         << "eviction_policy:"
         << (stats.policy == RedisDatabase::EvictionPolicy::LFU ? "lfu" : "lru") << "\r\n"
         << "cache_capacity:" << stats.capacity << "\r\n"
         << "stored_keys:" << stats.keys << "\r\n"
         << "cache_hits:" << stats.hits << "\r\n"
         << "cache_misses:" << stats.misses << "\r\n"
         << "cache_hit_rate:" << hitRate << "\r\n"
         << "evicted_keys:" << stats.evictions << "\r\n"
         << "expired_keys:" << stats.expirations << "\r\n";
    const auto body = info.str();
    return "$" + to_string(body.size()) + "\r\n" + body + "\r\n";
}

//----------------------
// Key/Value Operations
//----------------------
static string handleSet(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 3)
        return "-Error: SET requires key and value\r\n";
    db.set(tokens[1], tokens[2]); // maps ( 1 ) -> ( 2 )
    return "+OK\r\n";
}

static string handleGet(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-Error: GET requires key\r\n";
    string value;
    if (db.get(tokens[1], value)) // return bool and filles in the value!
        return "$" + to_string(value.size()) + "\r\n" + value + "\r\n"; // resp formated value
    return "$-1\r\n";
}

static string handleKeys(const vector<string>& /*tokens*/, RedisDatabase& db) {
    auto allKeys = db.keys();
    ostringstream oss;
    oss << "*" << allKeys.size() << "\r\n"; // top all key size!
    for (const auto& key : allKeys) // each key with their sizes
        oss << "$" << key.size() << "\r\n" << key << "\r\n";
    return oss.str();
}

static string handleType(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-Error: TYPE requires key\r\n";
    return "+" + db.type(tokens[1]) + "\r\n"; // finding type of the key
}

static string handleDel(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-Error: DEL requires key\r\n";
    long long removed = 0;
    for (size_t i = 1; i < tokens.size(); ++i) removed += db.del(tokens[i]) ? 1 : 0;
    return ":" + to_string(removed) + "\r\n";
}

static string handleExpire(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 3)
        return "-ERR wrong number of arguments for 'expire' command\r\n";
    try {
        return db.expire(tokens[1], stoll(tokens[2])) ? ":1\r\n" : ":0\r\n";
    } catch (const exception&) {
        return "-ERR value is not an integer or out of range\r\n";
    }
}

static string handlePexpire(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 3)
        return "-ERR wrong number of arguments for 'pexpire' command\r\n";
    try {
        return db.pexpire(tokens[1], stoll(tokens[2])) ? ":1\r\n" : ":0\r\n";
    } catch (const exception&) {
        return "-ERR value is not an integer or out of range\r\n";
    }
}

static string handleTtl(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-ERR wrong number of arguments for 'ttl' command\r\n";
    const long long ms = db.pttl(tokens[1]);
    // Round up like Redis, so a key with 1500 ms left reports 2 seconds.
    const long long seconds = ms < 0 ? ms : (ms + 999) / 1000;
    return ":" + to_string(seconds) + "\r\n";
}

static string handlePttl(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-ERR wrong number of arguments for 'pttl' command\r\n";
    return ":" + to_string(db.pttl(tokens[1])) + "\r\n";
}

static string handlePersist(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-ERR wrong number of arguments for 'persist' command\r\n";
    return db.persist(tokens[1]) ? ":1\r\n" : ":0\r\n";
}

static string handleExists(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-ERR wrong number of arguments for 'exists' command\r\n";
    long long found = 0;
    for (size_t i = 1; i < tokens.size(); ++i) found += db.exists(tokens[i]) ? 1 : 0;
    return ":" + to_string(found) + "\r\n";
}

static string handleDbsize(const vector<string>&, RedisDatabase& db) {
    return ":" + to_string(db.size()) + "\r\n";
}

static string handleCommand(const vector<string>&, RedisDatabase&) {
    // redis-cli and redis-benchmark send COMMAND/CONFIG on connect.
    return "*0\r\n";
}

static string handleRename(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 3)
        return "-Error: RENAME requires old key and new key\r\n";
    if (db.rename(tokens[1], tokens[2])) // renaming the key
        return "+OK\r\n";
    return "-Error: Key not found or rename failed\r\n";
}

// List Opreations
static string handleLget(const vector<string>& tokens, RedisDatabase& db) { // one key many values!
    if (tokens.size() < 2)
        return "-Error: LGET requires a key\r\n";

    auto elems = db.lget(tokens[1]);
    ostringstream oss;
    oss << "*" << elems.size() << "\r\n";
    for (const auto& e : elems) {
        oss << "$" << e.size() << "\r\n"
            << e << "\r\n";
    }
    return oss.str();
}

static string handleLlen(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 2)
        return "-Error: LLEN requires key\r\n";
    ssize_t len = db.llen(tokens[1]);
    return ":" + to_string(len) + "\r\n"; // length of List with key
}

static string handleLpush(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 3)
        return "-Error: LPUSH requires key and value\r\n";
    for (size_t i = 2; i < tokens.size(); ++i) {
        db.lpush(tokens[1], tokens[i]); // with same 'key' -> val1 , val2 , val3  pushed to the front!
    }
    ssize_t len = db.llen(tokens[1]);
    return ":" + to_string(len) + "\r\n";  // new len of list
}

static string handleRpush(const vector<string>& tokens, RedisDatabase& db) { // same push to the back
    if (tokens.size() < 3)
        return "-Error: RPUSH requires key and value\r\n";
    for (size_t i = 2; i < tokens.size(); ++i) {
        db.rpush(tokens[1], tokens[i]);
    }
    ssize_t len = db.llen(tokens[1]);
    return ":" + to_string(len) + "\r\n";
}

static string handleLpop(const vector<string>& tokens, RedisDatabase& db) { // pop_front()
    if (tokens.size() < 2)
        return "-Error: LPOP requires key\r\n";
    string val;
    if (db.lpop(tokens[1], val))
        return "$" + to_string(val.size()) + "\r\n" + val + "\r\n"; // returns what is popped !
    return "$-1\r\n";
}

static string handleRpop(const vector<string>& tokens, RedisDatabase& db) { // pop_back()
    if (tokens.size() < 2)
        return "-Error: RPOP requires key\r\n";
    string val;
    if (db.rpop(tokens[1], val))
        return "$" + to_string(val.size()) + "\r\n" + val + "\r\n"; // return what is popped!
    return "$-1\r\n";
}

static string handleLrem(const vector<string>& tokens, RedisDatabase& db) { // from front remove 'value'  occ's of 'key'
    if (tokens.size() < 4)
        return "-Error: LREM requires key, count and value\r\n";
    try {
        int count = stoi(tokens[2]);
        int removed = db.lrem(tokens[1], count, tokens[3]);
        return ":" +to_string(removed) + "\r\n";
    } catch (const exception&) {
        return "-Error: Invalid count\r\n";
    }
}

static string handleLindex(const vector<string>& tokens, RedisDatabase& db) { // return the value at index of h[key]
    if (tokens.size() < 3)
        return "-Error: LINDEX requires key and index\r\n";
    try {
        int index = stoi(tokens[2]);
        string value;
        if (db.lindex(tokens[1], index, value))
            return "$" + to_string(value.size()) + "\r\n" + value + "\r\n";
        else
            return "$-1\r\n";
    } catch (const exception&) {
        return "-Error: Invalid index\r\n";
    }
}

static string handleLset(const vector<string>& tokens, RedisDatabase& db) { // updates a specific value in h[key][idx]
    if (tokens.size() < 4)
        return "-Error: LSET requires key, index and value\r\n";
    try {
        int index = stoi(tokens[2]);
        if (db.lset(tokens[1], index, tokens[3]))
            return "+OK\r\n";
        else
            return "-Error: Index out of range\r\n";
    } catch (const exception&) {
        return "-Error: Invalid index\r\n";
    }
}

// Hash Operations
static string handleHset(const vector<string>& tokens, RedisDatabase& db) {
    if (tokens.size() < 4)
        return "-Error: HSET requires key, field and value\r\n";
    db.hset(tokens[1], tokens[2], tokens[3]); // added a field h[key] : {key : value} or updates the value
    return ":1\r\n";
}

static string handleHget(const vector<string>& tokens, RedisDatabase& db) { // return value
    if (tokens.size() < 3)
        return "-Error: HGET requires key and field\r\n";
    string value;
    if (db.hget(tokens[1], tokens[2], value))
        return "$" + to_string(value.size()) + "\r\n" + value + "\r\n";
    return "$-1\r\n";
}

static string handleHexists(const vector<string>& tokens, RedisDatabase& db) { // check if field {key : value } exists in hash
    if (tokens.size() < 3)
        return "-Error: HEXISTS requires key and field\r\n";
    bool exists = db.hexists(tokens[1], tokens[2]);
    return ":" + to_string(exists ? 1 : 0) + "\r\n";
}

static string handleHdel(const vector<string>& tokens, RedisDatabase& db) { // delete field {key : value } from hash
    if (tokens.size() < 3)
        return "-Error: HDEL requires key and field\r\n";
    bool res = db.hdel(tokens[1], tokens[2]);
    return ":" + to_string(res ? 1 : 0) + "\r\n";
}

static string handleHgetall (const vector<string>& tokens, RedisDatabase& db) { // gets all fields with user : { keys, values }
    if (tokens.size() < 2)
        return "-Error: HGETALL requires key\r\n";
    auto hash = db.hgetall(tokens[1]);
    ostringstream oss;
    oss << "*" << hash.size() * 2 << "\r\n";
    for (const auto& pair: hash) {
        oss << "$" << pair.first.size() << "\r\n" << pair.first << "\r\n";
        oss << "$" << pair.second.size() << "\r\n" << pair.second << "\r\n";
    }
    return oss.str();
}

static string handleHkeys(const vector<string>& tokens, RedisDatabase& db) { // return only all keys within user
    if (tokens.size() < 2)
        return "-Error: HKEYS requires key\r\n";
    auto keys = db.hkeys(tokens[1]);
    ostringstream oss;
    oss << "*" << keys.size() << "\r\n";
    for (const auto& key: keys) {
        oss << "$" << key.size() << "\r\n" << key << "\r\n";
    }
    return oss.str();
}

static string handleHvals(const vector<string>& tokens, RedisDatabase& db) { // all values here
    if (tokens.size() < 2)
        return "-Error: HVALS requires key\r\n";
    auto values = db.hvals(tokens[1]);
    ostringstream oss;
    oss << "*" << values.size() << "\r\n";
    for (const auto& val: values) {
        oss << "$" << val.size() << "\r\n" << val << "\r\n";
    }
    return oss.str();
}

static string handleHlen(const vector<string>& tokens, RedisDatabase& db) { // return length of user , like no of fields
    if (tokens.size() < 2)
        return "-Error: HLEN requires key\r\n";
    ssize_t len = db.hlen(tokens[1]);
    return ":" + to_string(len) + "\r\n";
}

static string handleHmset(const vector<string>& tokens, RedisDatabase& db) { // addeds multiples fields to a hash {think like json}
    if (tokens.size() < 4 || (tokens.size() % 2) == 1)
        return "-Error: HMSET requires key followed by field value pairs\r\n";
    vector<pair<string, string>> fieldValues;
    for (size_t i = 2; i < tokens.size(); i += 2) {
        fieldValues.emplace_back(tokens[i], tokens[i+1]);
    }
    db.hmset(tokens[1], fieldValues);
    return "+OK\r\n";
}

string RedisCommandHandler::processInput(string_view bytes) {
    pendingInput.append(bytes.data(), bytes.size());
    if (pendingInput.size() > 16 * 1024 * 1024) {
        pendingInput.clear();
        return "-ERR request too large\r\n";
    }
    string responses;
    while (!pendingInput.empty()) {
        const auto [status, length] = respFrameLength(pendingInput);
        if (status == FrameStatus::Incomplete) break;
        if (status == FrameStatus::Malformed) {
            pendingInput.erase(0, min(length, pendingInput.size()));
            responses += "-ERR malformed RESP frame\r\n";
            continue;
        }
        string command = pendingInput.substr(0, length);
        pendingInput.erase(0, length);
        responses += processCommand(command);
    }
    return responses;
}

string RedisCommandHandler::processCommand(const string& commandLine) {
    // Use RESP parser
    auto tokens = parseRespCommand(commandLine); // parses the common into tokens
    if (tokens.empty()) return "-Error: Empty command\r\n";

    string cmd = tokens[0]; // assigns to command handler accordingly!
    transform(cmd.begin(), cmd.end(), cmd.begin(), ::toupper);
    ++RuntimeMetrics::instance().totalCommands;
    if (Logger::instance().commandLoggingEnabled())
        Logger::instance().info("command", cmd);

    using Handler = string (*)(const vector<string>&, RedisDatabase&);
    // Hash-table dispatch: O(1) lookup instead of a chain of string compares.
    static const unordered_map<string, Handler> handlers = {
        {"PING", handlePing},       {"ECHO", handleEcho},
        {"FLUSHALL", handleFlushAll}, {"INFO", handleInfo},
        {"COMMAND", handleCommand}, {"CONFIG", handleCommand},
        {"SET", handleSet},         {"GET", handleGet},
        {"KEYS", handleKeys},       {"TYPE", handleType},
        {"DEL", handleDel},         {"UNLINK", handleDel},
        {"EXISTS", handleExists},   {"DBSIZE", handleDbsize},
        {"EXPIRE", handleExpire},   {"PEXPIRE", handlePexpire},
        {"TTL", handleTtl},         {"PTTL", handlePttl},
        {"PERSIST", handlePersist}, {"RENAME", handleRename},
        {"LGET", handleLget},       {"LLEN", handleLlen},
        {"LPUSH", handleLpush},     {"RPUSH", handleRpush},
        {"LPOP", handleLpop},       {"RPOP", handleRpop},
        {"LREM", handleLrem},       {"LINDEX", handleLindex},
        {"LSET", handleLset},       {"HSET", handleHset},
        {"HGET", handleHget},       {"HEXISTS", handleHexists},
        {"HDEL", handleHdel},       {"HGETALL", handleHgetall},
        {"HKEYS", handleHkeys},     {"HVALS", handleHvals},
        {"HLEN", handleHlen},       {"HMSET", handleHmset},
    };
    const auto handler = handlers.find(cmd);
    if (handler == handlers.end())
        return "-ERR unknown command '" + tokens[0] + "'\r\n";
    return handler->second(tokens, RedisDatabase::getInstance());
}
