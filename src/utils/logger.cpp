#include "utils/logger.h"
#include <spdlog/sinks/stdout_color_sinks.h>

std::shared_ptr<spdlog::logger> Logger::logger_;

void Logger::Init(const std::string& level) {
    if (!logger_) {
        auto sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
        logger_ = std::make_shared<spdlog::logger>("app", sink);
        SetLevel(level);
    }
}

std::shared_ptr<spdlog::logger> Logger::Get() {
    if (!logger_) {
        Init();
    }
    return logger_;
}

void Logger::SetLevel(const std::string& level) {
    if (logger_) {
        logger_->set_level(spdlog::level::from_str(level));
    }
}
