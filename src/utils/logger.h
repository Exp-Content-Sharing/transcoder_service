#pragma once

#include <spdlog/spdlog.h>
#include <memory>
#include <string>

class Logger {
public:
    static void Init(const std::string& level = "info");
    static std::shared_ptr<spdlog::logger> Get();
    static void SetLevel(const std::string& level);

private:
    static std::shared_ptr<spdlog::logger> logger_;
};
