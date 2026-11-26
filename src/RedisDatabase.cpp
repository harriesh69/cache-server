#include "../include/RedisDatabase.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <unistd.h>

using namespace std;

RedisDatabase& RedisDatabase::getInstance() {
    static RedisDatabase instance;
    return instance;
}

string_view RedisDatabase::typeName(ValueType type) {
    switch (type) {
        case ValueType::String: return "string";
        case ValueType::List: return "list";
        case ValueType::Hash: return "hash";
    }
    return "none";
}

RedisDatabase::CacheIterator RedisDatabase::find(const string& key) {
    auto found = index.find(key);
    return found == index.end() ? cache.end() : found->second;
}

void RedisDatabase::touch(CacheIterator entry) {
    if (entry != cache.begin())
        cache.splice(cache.begin(), cache, entry);
    index[entry->key] = cache.begin();
}

void RedisDatabase::recordHit(CacheIterator entry) {
    ++cache_hits;
    const size_t nextFrequency = entry->frequency + 1;
    removeFromFrequencyBucket(entry);
    addToFrequencyBucket(entry, nextFrequency);
    touch(entry);
}

void RedisDatabase::addToFrequencyBucket(CacheIterator entry, size_t frequency) {
    entry->frequency = frequency;
    auto& bucket = frequencyBuckets[frequency];
    bucket.push_front(entry->key);
    entry->frequencyPosition = bucket.begin();
    entry->inFrequencyBucket = true;
    if (minimumFrequency == 0 || frequency < minimumFrequency)
        minimumFrequency = frequency;
}

void RedisDatabase::removeFromFrequencyBucket(CacheIterator entry) {
    if (!entry->inFrequencyBucket) return;
    const size_t frequency = entry->frequency;
    auto bucket = frequencyBuckets.find(frequency);
    if (bucket != frequencyBuckets.end()) {
        bucket->second.erase(entry->frequencyPosition);
        if (bucket->second.empty()) frequencyBuckets.erase(bucket);
    }
    entry->inFrequencyBucket = false;
    if (minimumFrequency == frequency && frequencyBuckets.count(frequency) == 0) {
        minimumFrequency = 0;
        for (const auto& item : frequencyBuckets)
            if (minimumFrequency == 0 || item.first < minimumFrequency)
                minimumFrequency = item.first;
    }
}

void RedisDatabase::rebuildFrequencyBuckets() {
    frequencyBuckets.clear();
    minimumFrequency = 0;
    for (auto entry = cache.rbegin(); entry != cache.rend(); ++entry) {
        auto forward = prev(entry.base());
        forward->inFrequencyBucket = false;
        addToFrequencyBucket(forward, max<size_t>(1, forward->frequency));
    }
}

void RedisDatabase::setExpiryUnlocked(CacheIterator entry, Clock::time_point deadline) {
    clearExpiryUnlocked(entry);
    entry->hasExpiry = true;
    entry->expiresAt = deadline;
    expiryIndex.emplace(deadline, entry->key);
}

void RedisDatabase::clearExpiryUnlocked(CacheIterator entry) {
    if (!entry->hasExpiry) return;
    expiryIndex.erase({entry->expiresAt, entry->key});
    entry->hasExpiry = false;
}

void RedisDatabase::erase(CacheIterator entry) {
    clearExpiryUnlocked(entry);
    removeFromFrequencyBucket(entry);
    index.erase(entry->key);
    cache.erase(entry);
}

void RedisDatabase::evictOne() {
    if (cache.empty()) return;
    auto victim = prev(cache.end());
    if (eviction_policy == EvictionPolicy::LFU) {
        auto bucket = frequencyBuckets.find(minimumFrequency);
        if (bucket != frequencyBuckets.end() && !bucket->second.empty())
            victim = find(bucket->second.back());
    }
    erase(victim);
    ++eviction_count;
}

void RedisDatabase::evictIfNeeded() {
    while (cache.size() > max_capacity) evictOne();
}

RedisDatabase::CacheIterator RedisDatabase::createOrReplace(
    const string& key, ValueType type) {
    auto entry = find(key);
    if (entry == cache.end()) {
        // A traditional online cache evicts before admitting a new key. It
        // cannot use accesses that the new key may receive in the future.
        if (cache.size() >= max_capacity) evictOne();
        cache.push_front(CacheEntry{});
        entry = cache.begin();
        entry->key = key;
        entry->type = type;
        index[key] = entry;
        addToFrequencyBucket(entry, 1);
    } else if (entry->type != type) {
        entry->type = type;
        entry->stringValue.clear();
        entry->listValue.clear();
        entry->hashValue.clear();
        clearExpiryUnlocked(entry);
        removeFromFrequencyBucket(entry);
        addToFrequencyBucket(entry, 1);
        touch(entry);
    } else {
        recordHit(entry);
    }
    return cache.begin();
}

void RedisDatabase::purgeExpiredUnlocked() {
    // expiryIndex is sorted by deadline, so only the front can be expired.
    const auto now = Clock::now();
    while (!expiryIndex.empty() && expiryIndex.begin()->first <= now) {
        const auto key = expiryIndex.begin()->second;
        auto entry = find(key);
        if (entry == cache.end()) {
            expiryIndex.erase(expiryIndex.begin());  // defensive: stale record
            continue;
        }
        erase(entry);
        ++expiration_count;
    }
}

void RedisDatabase::clearUnlocked() {
    cache.clear();
    index.clear();
    frequencyBuckets.clear();
    expiryIndex.clear();
    minimumFrequency = 0;
}

void RedisDatabase::purgeExpired() {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
}

void RedisDatabase::setCapacity(size_t capacity) {
    if (capacity == 0)
        throw invalid_argument("LRU capacity must be greater than zero");
    lock_guard<mutex> lock(db_mutex);
    max_capacity = capacity;
    purgeExpiredUnlocked();
    evictIfNeeded();
}

size_t RedisDatabase::getCapacity() {
    lock_guard<mutex> lock(db_mutex);
    return max_capacity;
}

void RedisDatabase::setEvictionPolicy(EvictionPolicy policy) {
    lock_guard<mutex> lock(db_mutex);
    eviction_policy = policy;
    rebuildFrequencyBuckets();
}

RedisDatabase::EvictionPolicy RedisDatabase::getEvictionPolicy() {
    lock_guard<mutex> lock(db_mutex);
    return eviction_policy;
}

RedisDatabase::Statistics RedisDatabase::getStatistics() {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    return {cache.size(), max_capacity, cache_hits, cache_misses,
            eviction_count, expiration_count, eviction_policy};
}

bool RedisDatabase::flushAll() {
    lock_guard<mutex> lock(db_mutex);
    clearUnlocked();
    return true;
}

void RedisDatabase::set(const string& key, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = createOrReplace(key, ValueType::String);
    entry->stringValue = value;
    // Redis SET removes an existing TTL.
    clearExpiryUnlocked(entry);
    evictIfNeeded();
}

bool RedisDatabase::get(const string& key, string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::String) {
        ++cache_misses;
        return false;
    }
    value = entry->stringValue;
    recordHit(entry);
    return true;
}

vector<string> RedisDatabase::keys() {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    vector<string> result;
    result.reserve(cache.size());
    for (const auto& entry : cache) result.push_back(entry.key);
    return result;
}

string RedisDatabase::type(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end()) return "none";
    const string result{typeName(entry->type)};
    recordHit(entry);
    return result;
}

bool RedisDatabase::del(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end()) return false;
    erase(entry);
    return true;
}

bool RedisDatabase::exists(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    return find(key) != cache.end();
}

size_t RedisDatabase::size() {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    return cache.size();
}

bool RedisDatabase::expire(const string& key, long long seconds) {
    return pexpire(key, seconds * 1000);
}

bool RedisDatabase::pexpire(const string& key, long long milliseconds) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end()) return false;
    if (milliseconds <= 0) {  // Redis deletes the key for a non-positive TTL
        erase(entry);
        ++expiration_count;
        return true;
    }
    setExpiryUnlocked(entry, Clock::now() + chrono::milliseconds(milliseconds));
    recordHit(entry);
    return true;
}

long long RedisDatabase::pttl(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end()) return -2;
    if (!entry->hasExpiry) return -1;
    const auto remaining = chrono::duration_cast<chrono::milliseconds>(
        entry->expiresAt - Clock::now()).count();
    return max<long long>(0, remaining);
}

bool RedisDatabase::persist(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || !entry->hasExpiry) return false;
    clearExpiryUnlocked(entry);
    return true;
}

bool RedisDatabase::rename(const string& oldKey, const string& newKey) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(oldKey);
    if (entry == cache.end()) return false;
    if (oldKey == newKey) {
        recordHit(entry);
        return true;
    }
    auto destination = find(newKey);
    if (destination != cache.end()) erase(destination);
    const size_t frequency = entry->frequency;
    const bool hadExpiry = entry->hasExpiry;
    const auto deadline = entry->expiresAt;
    clearExpiryUnlocked(entry);  // the index record is keyed by the old name
    removeFromFrequencyBucket(entry);
    index.erase(oldKey);
    entry->key = newKey;
    addToFrequencyBucket(entry, frequency + 1);
    touch(entry);
    if (hadExpiry) setExpiryUnlocked(entry, deadline);  // RENAME keeps the TTL
    return true;
}

vector<string> RedisDatabase::lget(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::List) {
        ++cache_misses;
        return {};
    }
    auto result = entry->listValue;
    recordHit(entry);
    return result;
}

ssize_t RedisDatabase::llen(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::List) {
        ++cache_misses;
        return 0;
    }
    const auto size = static_cast<ssize_t>(entry->listValue.size());
    recordHit(entry);
    return size;
}

void RedisDatabase::lpush(const string& key, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = createOrReplace(key, ValueType::List);
    entry->listValue.insert(entry->listValue.begin(), value);
    evictIfNeeded();
}

void RedisDatabase::rpush(const string& key, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = createOrReplace(key, ValueType::List);
    entry->listValue.push_back(value);
    evictIfNeeded();
}

bool RedisDatabase::lpop(const string& key, string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::List || entry->listValue.empty())
        return false;
    value = entry->listValue.front();
    entry->listValue.erase(entry->listValue.begin());
    if (entry->listValue.empty()) erase(entry); else recordHit(entry);
    return true;
}

bool RedisDatabase::rpop(const string& key, string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::List || entry->listValue.empty())
        return false;
    value = entry->listValue.back();
    entry->listValue.pop_back();
    if (entry->listValue.empty()) erase(entry); else recordHit(entry);
    return true;
}

ssize_t RedisDatabase::lrem(const string& key, int count, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::List) return 0;
    auto& values = entry->listValue;
    ssize_t removed = 0;
    if (count == 0) {
        auto newEnd = remove(values.begin(), values.end(), value);
        removed = distance(newEnd, values.end());
        values.erase(newEnd, values.end());
    } else if (count > 0) {
        for (auto it = values.begin(); it != values.end() && removed < count;) {
            if (*it == value) { it = values.erase(it); ++removed; } else { ++it; }
        }
    } else {
        for (auto it = values.end(); it != values.begin() && removed < -count;) {
            --it;
            if (*it == value) { it = values.erase(it); ++removed; }
        }
    }
    if (removed > 0) {
        if (values.empty()) erase(entry); else recordHit(entry);
    }
    return removed;
}

bool RedisDatabase::lindex(const string& key, int position, string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::List) return false;
    const int size = static_cast<int>(entry->listValue.size());
    if (position < 0) position += size;
    if (position < 0 || position >= size) return false;
    value = entry->listValue[position];
    recordHit(entry);
    return true;
}

bool RedisDatabase::lset(const string& key, int position, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::List) return false;
    const int size = static_cast<int>(entry->listValue.size());
    if (position < 0) position += size;
    if (position < 0 || position >= size) return false;
    entry->listValue[position] = value;
    recordHit(entry);
    return true;
}

bool RedisDatabase::hset(const string& key, const string& field,
                         const string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = createOrReplace(key, ValueType::Hash);
    entry->hashValue[field] = value;
    evictIfNeeded();
    return true;
}

bool RedisDatabase::hget(const string& key, const string& field,
                         string& value) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::Hash) {
        ++cache_misses;
        return false;
    }
    auto found = entry->hashValue.find(field);
    if (found == entry->hashValue.end()) { ++cache_misses; return false; }
    value = found->second;
    recordHit(entry);
    return true;
}

bool RedisDatabase::hexists(const string& key, const string& field) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::Hash ||
        entry->hashValue.count(field) == 0) return false;
    recordHit(entry);
    return true;
}

bool RedisDatabase::hdel(const string& key, const string& field) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::Hash) return false;
    if (entry->hashValue.erase(field) == 0) return false;
    if (entry->hashValue.empty()) erase(entry); else recordHit(entry);
    return true;
}

unordered_map<string, string> RedisDatabase::hgetall(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::Hash) return {};
    unordered_map<string, string> result(entry->hashValue.begin(),
                                                        entry->hashValue.end());
    recordHit(entry);
    return result;
}

vector<string> RedisDatabase::hkeys(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::Hash) return {};
    vector<string> result;
    for (const auto& field : entry->hashValue) result.push_back(field.first);
    recordHit(entry);
    return result;
}

vector<string> RedisDatabase::hvals(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::Hash) return {};
    vector<string> result;
    for (const auto& field : entry->hashValue) result.push_back(field.second);
    recordHit(entry);
    return result;
}

ssize_t RedisDatabase::hlen(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = find(key);
    if (entry == cache.end() || entry->type != ValueType::Hash) return 0;
    const auto size = static_cast<ssize_t>(entry->hashValue.size());
    recordHit(entry);
    return size;
}

bool RedisDatabase::hmset(
    const string& key,
    const vector<pair<string, string>>& fieldValues) {
    lock_guard<mutex> lock(db_mutex);
    purgeExpiredUnlocked();
    auto entry = createOrReplace(key, ValueType::Hash);
    for (const auto& field : fieldValues) entry->hashValue[field.first] = field.second;
    evictIfNeeded();
    return true;
}


// ---------------------------------------------------------------------------
// Snapshot persistence
//
// File layout (all integers little-endian):
//   "CSDB" | u32 version | u64 entry count | entries... | u64 FNV-1a checksum
// Entry:
//   u8 type | str key | i64 expiry (unix ms, -1 = none) | u64 frequency | payload
//   String: str            List: u64 n, n x str            Hash: u64 n, n x (str, str)
// A str is a u32 length followed by raw bytes, so values may contain spaces,
// colons, newlines or binary data.
// ---------------------------------------------------------------------------
namespace {
constexpr char kMagic[4] = {'C', 'S', 'D', 'B'};
constexpr uint32_t kSnapshotVersion = 1;

uint64_t fnv1a(const char* data, size_t size) {
    uint64_t hash = 1469598103934665603ULL;
    for (size_t i = 0; i < size; ++i) {
        hash ^= static_cast<unsigned char>(data[i]);
        hash *= 1099511628211ULL;
    }
    return hash;
}

template <typename T>
void putInt(string& out, T value) {
    for (size_t i = 0; i < sizeof(T); ++i)
        out.push_back(static_cast<char>((static_cast<uint64_t>(value) >> (8 * i)) & 0xFF));
}

void putString(string& out, const string& value) {
    putInt<uint32_t>(out, static_cast<uint32_t>(value.size()));
    out.append(value);
}

class Reader {
public:
    Reader(const string& data, size_t end) : data_(data), end_(end) {}
    template <typename T>
    bool getInt(T& value) {
        if (end_ - pos_ < sizeof(T)) return false;
        uint64_t result = 0;
        for (size_t i = 0; i < sizeof(T); ++i)
            result |= static_cast<uint64_t>(static_cast<unsigned char>(data_[pos_ + i])) << (8 * i);
        value = static_cast<T>(result);
        pos_ += sizeof(T);
        return true;
    }
    bool getString(string& value) {
        uint32_t length = 0;
        if (!getInt(length) || end_ - pos_ < length) return false;
        value.assign(data_, pos_, length);
        pos_ += length;
        return true;
    }
    bool skip(size_t count) {
        if (end_ - pos_ < count) return false;
        pos_ += count;
        return true;
    }
    bool done() const { return pos_ == end_; }
private:
    const string& data_;
    size_t pos_ = 0;
    size_t end_;
};

int64_t unixMillisNow() {
    return chrono::duration_cast<chrono::milliseconds>(
        chrono::system_clock::now().time_since_epoch()).count();
}

bool writeFileAtomically(const string& filename, const string& bytes) {
    const string temp = filename + ".tmp";
    const int fd = ::open(temp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return false;
    size_t written = 0;
    while (written < bytes.size()) {
        const ssize_t n = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            ::close(fd);
            ::unlink(temp.c_str());
            return false;
        }
        written += static_cast<size_t>(n);
    }
    // fsync before rename: otherwise a power loss can leave the new name
    // pointing at an empty file.
    if (::fsync(fd) != 0 || ::close(fd) != 0) {
        ::unlink(temp.c_str());
        return false;
    }
    return ::rename(temp.c_str(), filename.c_str()) == 0;
}
}  // namespace

bool RedisDatabase::dump(const string& filename) {
    string bytes;
    {
        // Hold the lock only while copying data into memory; the slow disk
        // write below happens without blocking clients.
        lock_guard<mutex> lock(db_mutex);
        purgeExpiredUnlocked();
        const auto steadyNow = Clock::now();
        const auto unixNow = unixMillisNow();
        bytes.append(kMagic, sizeof(kMagic));
        putInt<uint32_t>(bytes, kSnapshotVersion);
        putInt<uint64_t>(bytes, cache.size());
        for (const auto& entry : cache) {
            putInt<uint8_t>(bytes, static_cast<uint8_t>(entry.type));
            putString(bytes, entry.key);
            int64_t expiry = -1;
            if (entry.hasExpiry)
                expiry = unixNow + chrono::duration_cast<chrono::milliseconds>(
                                       entry.expiresAt - steadyNow).count();
            putInt<int64_t>(bytes, expiry);
            putInt<uint64_t>(bytes, entry.frequency);
            switch (entry.type) {
                case ValueType::String:
                    putString(bytes, entry.stringValue);
                    break;
                case ValueType::List:
                    putInt<uint64_t>(bytes, entry.listValue.size());
                    for (const auto& value : entry.listValue) putString(bytes, value);
                    break;
                case ValueType::Hash:
                    putInt<uint64_t>(bytes, entry.hashValue.size());
                    for (const auto& field : entry.hashValue) {
                        putString(bytes, field.first);
                        putString(bytes, field.second);
                    }
                    break;
            }
        }
    }
    putInt<uint64_t>(bytes, fnv1a(bytes.data(), bytes.size()));
    return writeFileAtomically(filename, bytes);
}

bool RedisDatabase::load(const string& filename) {
    ifstream input(filename, ios::binary);
    if (!input) return false;
    const string bytes((istreambuf_iterator<char>(input)), istreambuf_iterator<char>());
    if (bytes.size() < sizeof(kMagic) + 4 + 8 + 8) return false;
    if (bytes.compare(0, sizeof(kMagic), string(kMagic, sizeof(kMagic))) != 0) return false;

    const size_t bodyEnd = bytes.size() - 8;
    Reader trailer(bytes, bytes.size());
    trailer.skip(bodyEnd);
    uint64_t storedChecksum = 0;
    trailer.getInt(storedChecksum);
    if (storedChecksum != fnv1a(bytes.data(), bodyEnd)) return false;

    Reader reader(bytes, bodyEnd);
    reader.skip(sizeof(kMagic));
    uint32_t version = 0;
    uint64_t count = 0;
    if (!reader.getInt(version) || version != kSnapshotVersion) return false;
    if (!reader.getInt(count)) return false;

    // Parse everything before touching live data, so a bad file changes nothing.
    vector<CacheEntry> parsed;
    vector<int64_t> expiries;
    const auto unixNow = unixMillisNow();
    for (uint64_t i = 0; i < count; ++i) {
        CacheEntry entry;
        uint8_t type = 0;
        int64_t expiry = -1;
        uint64_t frequency = 1;
        if (!reader.getInt(type) || !reader.getString(entry.key) ||
            !reader.getInt(expiry) || !reader.getInt(frequency))
            return false;
        entry.frequency = max<uint64_t>(1, frequency);
        if (type == static_cast<uint8_t>(ValueType::String)) {
            entry.type = ValueType::String;
            if (!reader.getString(entry.stringValue)) return false;
        } else if (type == static_cast<uint8_t>(ValueType::List)) {
            entry.type = ValueType::List;
            uint64_t n = 0;
            if (!reader.getInt(n)) return false;
            for (uint64_t j = 0; j < n; ++j) {
                string value;
                if (!reader.getString(value)) return false;
                entry.listValue.push_back(move(value));
            }
        } else if (type == static_cast<uint8_t>(ValueType::Hash)) {
            entry.type = ValueType::Hash;
            uint64_t n = 0;
            if (!reader.getInt(n)) return false;
            for (uint64_t j = 0; j < n; ++j) {
                string field, value;
                if (!reader.getString(field) || !reader.getString(value)) return false;
                entry.hashValue[move(field)] = move(value);
            }
        } else {
            return false;
        }
        if (expiry >= 0 && expiry <= unixNow) continue;  // expired while offline
        parsed.push_back(move(entry));
        expiries.push_back(expiry);
    }
    if (!reader.done()) return false;

    lock_guard<mutex> lock(db_mutex);
    clearUnlocked();
    const auto steadyNow = Clock::now();
    for (size_t i = 0; i < parsed.size(); ++i) {
        const string key = parsed[i].key;
        cache.push_back(move(parsed[i]));  // dump order is MRU -> LRU
        auto entry = prev(cache.end());
        index[key] = entry;
        if (expiries[i] >= 0)
            setExpiryUnlocked(entry, steadyNow + chrono::milliseconds(expiries[i] - unixNow));
    }
    rebuildFrequencyBuckets();
    evictIfNeeded();
    return true;
}
