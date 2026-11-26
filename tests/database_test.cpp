#include "RedisDatabase.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdio>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

// RedisDatabase is a singleton, so each test resets it to a known state.
class DatabaseTest : public ::testing::Test {
protected:
    RedisDatabase& db = RedisDatabase::getInstance();
    void SetUp() override {
        db.flushAll();
        db.setCapacity(1000);
        db.setEvictionPolicy(RedisDatabase::EvictionPolicy::LRU);
    }
};

TEST_F(DatabaseTest, SetAndGet) {
    db.set("k", "v");
    std::string value;
    ASSERT_TRUE(db.get("k", value));
    EXPECT_EQ(value, "v");
    EXPECT_FALSE(db.get("missing", value));
}

TEST_F(DatabaseTest, LruEvictsLeastRecentlyUsed) {
    db.setCapacity(3);
    db.set("a", "1");
    db.set("b", "2");
    db.set("c", "3");
    std::string value;
    ASSERT_TRUE(db.get("a", value));  // a is now most recent; b is least recent
    db.set("d", "4");
    EXPECT_FALSE(db.exists("b"));
    EXPECT_TRUE(db.exists("a"));
    EXPECT_TRUE(db.exists("c"));
    EXPECT_TRUE(db.exists("d"));
    EXPECT_EQ(db.getStatistics().evictions, 1u);
}

TEST_F(DatabaseTest, LfuEvictsLeastFrequentlyUsed) {
    db.setEvictionPolicy(RedisDatabase::EvictionPolicy::LFU);
    db.setCapacity(3);
    db.set("a", "1");
    db.set("b", "2");
    db.set("c", "3");
    std::string value;
    for (int i = 0; i < 5; ++i) db.get("a", value);
    for (int i = 0; i < 3; ++i) db.get("c", value);
    db.get("b", value);  // b used once, most recently, but least often
    db.set("d", "4");
    EXPECT_FALSE(db.exists("b"));
    EXPECT_TRUE(db.exists("a"));
    EXPECT_TRUE(db.exists("c"));
}

TEST_F(DatabaseTest, KeyExpiresAfterTtl) {
    db.set("k", "v");
    ASSERT_TRUE(db.pexpire("k", 50));
    EXPECT_GT(db.pttl("k"), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    EXPECT_FALSE(db.exists("k"));
    EXPECT_EQ(db.pttl("k"), -2);
    EXPECT_EQ(db.getStatistics().expirations, 1u);
}

TEST_F(DatabaseTest, TtlConventionsMatchRedis) {
    EXPECT_EQ(db.pttl("missing"), -2);
    db.set("k", "v");
    EXPECT_EQ(db.pttl("k"), -1);
    db.expire("k", 100);
    EXPECT_GT(db.pttl("k"), 99000);
    EXPECT_TRUE(db.persist("k"));
    EXPECT_EQ(db.pttl("k"), -1);
}

TEST_F(DatabaseTest, SetClearsExistingTtl) {
    db.set("k", "v");
    db.pexpire("k", 50);
    db.set("k", "v2");
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    EXPECT_TRUE(db.exists("k"));
}

TEST_F(DatabaseTest, RenameKeepsTtl) {
    db.set("old", "v");
    db.pexpire("old", 50);
    ASSERT_TRUE(db.rename("old", "new"));
    EXPECT_GT(db.pttl("new"), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    EXPECT_FALSE(db.exists("new"));
}

TEST_F(DatabaseTest, ExpiryIndexScalesWithManyKeys) {
    // Before the expiry index, every command scanned all keys. With 200k keys
    // this loop would take seconds; now it should be well under one.
    db.setCapacity(300000);
    for (int i = 0; i < 200000; ++i) db.set("key" + std::to_string(i), "v");
    const auto start = std::chrono::steady_clock::now();
    std::string value;
    for (int i = 0; i < 100000; ++i) db.get("key" + std::to_string(i), value);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count(), 1000);
}

TEST_F(DatabaseTest, SnapshotRoundTripPreservesAwkwardValues) {
    const std::string file = "test_snapshot.db";
    const std::string binary("a\0b\r\nc", 6);
    db.set("spaces", "hello world");
    db.set("binary", binary);
    db.hset("hash", "field:with:colons", "value with spaces");
    db.rpush("list", "x y");
    db.rpush("list", "");
    db.set("ttl", "v");
    db.expire("ttl", 100);
    ASSERT_TRUE(db.dump(file));

    db.flushAll();
    ASSERT_TRUE(db.load(file));
    std::string value;
    ASSERT_TRUE(db.get("spaces", value));
    EXPECT_EQ(value, "hello world");
    ASSERT_TRUE(db.get("binary", value));
    EXPECT_EQ(value, binary);
    ASSERT_TRUE(db.hget("hash", "field:with:colons", value));
    EXPECT_EQ(value, "value with spaces");
    EXPECT_EQ(db.lget("list"), (std::vector<std::string>{"x y", ""}));
    EXPECT_GT(db.pttl("ttl"), 90000);
    std::remove(file.c_str());
}

TEST_F(DatabaseTest, CorruptSnapshotIsRejectedWithoutTouchingData) {
    const std::string file = "test_corrupt.db";
    db.set("a", "1");
    ASSERT_TRUE(db.dump(file));
    {
        std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(20);
        f.put('X');  // flip a byte inside the body; checksum must catch it
    }
    db.set("live", "data");
    EXPECT_FALSE(db.load(file));
    EXPECT_TRUE(db.exists("live"));
    std::remove(file.c_str());
}

TEST_F(DatabaseTest, ConcurrentWritersDoNotLoseUpdates) {
    db.setCapacity(100000);
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t)
        threads.emplace_back([this, t] {
            for (int i = 0; i < 2000; ++i)
                db.rpush("list", std::to_string(t) + ":" + std::to_string(i));
        });
    for (auto& thread : threads) thread.join();
    EXPECT_EQ(db.llen("list"), 16000);
}
