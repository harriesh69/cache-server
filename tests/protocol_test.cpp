#include "RedisCommandHandler.h"
#include "RedisDatabase.h"

#include <gtest/gtest.h>

#include <string>

class ProtocolTest : public ::testing::Test {
protected:
    RedisCommandHandler handler;
    void SetUp() override {
        RedisDatabase::getInstance().flushAll();
        RedisDatabase::getInstance().setCapacity(1000);
    }
    static std::string cmd(std::initializer_list<std::string> parts) {
        std::string out = "*" + std::to_string(parts.size()) + "\r\n";
        for (const auto& p : parts) out += "$" + std::to_string(p.size()) + "\r\n" + p + "\r\n";
        return out;
    }
};

TEST_F(ProtocolTest, ParsesRespArray) {
    const auto tokens = parseRespCommand(cmd({"SET", "key", "hello world"}));
    ASSERT_EQ(tokens.size(), 3u);
    EXPECT_EQ(tokens[2], "hello world");
}

TEST_F(ProtocolTest, HandlesCommandSplitAcrossReads) {
    const std::string full = cmd({"PING"});
    EXPECT_EQ(handler.processInput(full.substr(0, 5)), "");
    EXPECT_EQ(handler.processInput(full.substr(5)), "+PONG\r\n");
}

TEST_F(ProtocolTest, HandlesPipelinedCommandsInOneRead) {
    const std::string batch = cmd({"SET", "a", "1"}) + cmd({"GET", "a"}) + cmd({"PING"});
    EXPECT_EQ(handler.processInput(batch), "+OK\r\n$1\r\n1\r\n+PONG\r\n");
}

TEST_F(ProtocolTest, SplitInsideBulkLengthAndBody) {
    const std::string full = cmd({"ECHO", "abcdef"});
    std::string replies;
    for (char c : full) replies += handler.processInput(std::string(1, c));
    EXPECT_EQ(replies, "$6\r\nabcdef\r\n");
}

TEST_F(ProtocolTest, MalformedFrameReturnsErrorAndRecovers) {
    EXPECT_EQ(handler.processInput("*1\r\n#bad\r\n").rfind("-ERR", 0), 0u);
    EXPECT_EQ(handler.processInput(cmd({"PING"})), "+PONG\r\n");
}

TEST_F(ProtocolTest, TtlCommands) {
    handler.processInput(cmd({"SET", "k", "v"}));
    EXPECT_EQ(handler.processInput(cmd({"TTL", "k"})), ":-1\r\n");
    EXPECT_EQ(handler.processInput(cmd({"TTL", "missing"})), ":-2\r\n");
    EXPECT_EQ(handler.processInput(cmd({"EXPIRE", "k", "10"})), ":1\r\n");
    EXPECT_EQ(handler.processInput(cmd({"TTL", "k"})), ":10\r\n");
    EXPECT_EQ(handler.processInput(cmd({"PERSIST", "k"})), ":1\r\n");
    EXPECT_EQ(handler.processInput(cmd({"TTL", "k"})), ":-1\r\n");
}

TEST_F(ProtocolTest, UnknownCommand) {
    EXPECT_EQ(handler.processInput(cmd({"NOPE"})), "-ERR unknown command 'NOPE'\r\n");
}
