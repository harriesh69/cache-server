#ifndef REDIS_DATABASE_H
#define REDIS_DATABASE_H

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <sys/types.h>

// In-memory key/value store shared by every connection.
//
// All public methods take db_mutex, so the class is safe to call from any
// worker thread. Values live in a single doubly linked list ordered from most
// to least recently used; `index` maps a key to its list node, which makes
// lookup, LRU touch and eviction O(1). LFU eviction uses frequency buckets so
// the least-frequently-used key is also found in O(1).
//
// Expiry is tracked in `expiryIndex`, a set ordered by deadline. Purging
// expired keys only looks at the front of that set, so it costs
// O(k log n) for k expired keys instead of scanning the whole cache.
class RedisDatabase {
public:
    enum class EvictionPolicy { LRU, LFU };
    struct Statistics {
        std::size_t keys;
        std::size_t capacity;
        std::size_t hits;
        std::size_t misses;
        std::size_t evictions;
        std::size_t expirations;
        EvictionPolicy policy;
    };

    static RedisDatabase& getInstance();

    void setCapacity(std::size_t capacity);
    std::size_t getCapacity();
    void setEvictionPolicy(EvictionPolicy policy);
    EvictionPolicy getEvictionPolicy();
    Statistics getStatistics();

    bool flushAll();

    void set(const std::string& key, const std::string& value);
    bool get(const std::string& key, std::string& value);
    bool exists(const std::string& key);
    std::size_t size();
    std::vector<std::string> keys();
    std::string type(const std::string& key);
    bool del(const std::string& key);
    bool expire(const std::string& key, long long seconds);
    bool pexpire(const std::string& key, long long milliseconds);
    // Remaining lifetime in milliseconds: -2 if the key is missing,
    // -1 if it exists without an expiry (same convention as Redis PTTL).
    long long pttl(const std::string& key);
    bool persist(const std::string& key);
    void purgeExpired();
    bool rename(const std::string& oldKey, const std::string& newKey);

    std::vector<std::string> lget(const std::string& key);
    ssize_t llen(const std::string& key);
    void lpush(const std::string& key, const std::string& value);
    void rpush(const std::string& key, const std::string& value);
    bool lpop(const std::string& key, std::string& value);
    bool rpop(const std::string& key, std::string& value);
    ssize_t lrem(const std::string& key, int count, const std::string& value);
    bool lindex(const std::string& key, int index, std::string& value);
    bool lset(const std::string& key, int index, const std::string& value);

    bool hset(const std::string& key, const std::string& field, const std::string& value);
    bool hget(const std::string& key, const std::string& field, std::string& value);
    bool hexists(const std::string& key, const std::string& field);
    bool hdel(const std::string& key, const std::string& field);
    std::unordered_map<std::string, std::string> hgetall(const std::string& key);
    std::vector<std::string> hkeys(const std::string& key);
    std::vector<std::string> hvals(const std::string& key);
    ssize_t hlen(const std::string& key);
    bool hmset(const std::string& key,
               const std::vector<std::pair<std::string, std::string>>& fieldValues);

    // Snapshot persistence. dump() serialises under the lock, then writes to
    // `<filename>.tmp`, fsyncs and renames over `filename`, so a crash during
    // a save never leaves a half-written snapshot. load() validates the magic
    // header and checksum before touching the live data.
    bool dump(const std::string& filename);
    bool load(const std::string& filename);

private:
    using Clock = std::chrono::steady_clock;
    enum class ValueType : std::uint8_t { String = 1, List = 2, Hash = 3 };

    struct CacheEntry {
        std::string key;
        ValueType type = ValueType::String;
        std::string stringValue;
        std::vector<std::string> listValue;
        std::map<std::string, std::string> hashValue;
        bool hasExpiry = false;
        Clock::time_point expiresAt{};
        std::size_t frequency = 1;
        std::list<std::string>::iterator frequencyPosition;
        bool inFrequencyBucket = false;
    };

    using CacheList = std::list<CacheEntry>;
    using CacheIterator = CacheList::iterator;

    RedisDatabase() = default;
    ~RedisDatabase() = default;
    RedisDatabase(const RedisDatabase&) = delete;
    RedisDatabase& operator=(const RedisDatabase&) = delete;

    std::mutex db_mutex;
    std::size_t max_capacity = 1000;
    EvictionPolicy eviction_policy = EvictionPolicy::LRU;
    std::size_t cache_hits = 0;
    std::size_t cache_misses = 0;
    std::size_t eviction_count = 0;
    std::size_t expiration_count = 0;

    CacheList cache;  // front = most recently used
    std::unordered_map<std::string, CacheIterator> index;
    std::unordered_map<std::size_t, std::list<std::string>> frequencyBuckets;
    std::size_t minimumFrequency = 0;
    std::set<std::pair<Clock::time_point, std::string>> expiryIndex;

    CacheIterator find(const std::string& key);
    CacheIterator createOrReplace(const std::string& key, ValueType type);
    void touch(CacheIterator entry);
    void recordHit(CacheIterator entry);
    void addToFrequencyBucket(CacheIterator entry, std::size_t frequency);
    void removeFromFrequencyBucket(CacheIterator entry);
    void rebuildFrequencyBuckets();
    void setExpiryUnlocked(CacheIterator entry, Clock::time_point deadline);
    void clearExpiryUnlocked(CacheIterator entry);
    void erase(CacheIterator entry);
    void evictOne();
    void evictIfNeeded();
    void purgeExpiredUnlocked();
    void clearUnlocked();
    static std::string_view typeName(ValueType type);
};

#endif
