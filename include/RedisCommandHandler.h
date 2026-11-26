#ifndef REDIS_COMMAND_HANDLER_H
#define REDIS_COMMAND_HANDLER_H

#include <string>
#include <string_view>
#include <vector>

// Parses RESP (or inline) commands from one client connection and executes
// them. One handler exists per connection, because it buffers bytes from
// commands that arrive split across several TCP reads.
class RedisCommandHandler {
public:
    RedisCommandHandler() = default;
    // Accept an arbitrary TCP chunk and return zero or more ordered RESP replies.
    std::string processInput(std::string_view bytes);
    // Execute one complete command and return its RESP reply.
    std::string processCommand(const std::string& commandLine);
    std::size_t bufferedBytes() const { return pendingInput.size(); }
private:
    std::string pendingInput;
};

std::vector<std::string> parseRespCommand(const std::string& input);

#endif
