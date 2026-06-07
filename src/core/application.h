#pragma once
#include "core/config.h"
#include <atomic>

class Application {
public:
    Application();
    ~Application() = default;

    /**
     * @brief Main execution loop of the transcoder application.
     * 
     * Handles AWS SDK initialization, Kafka setup,
     * and the video processing loop.
     * 
     * @param keep_running Atomic flag to control the loop execution.
     * @return int Status code (0 for success, 1 for failure).
     */
    int run(const std::atomic<bool>& keep_running);

private:
    Config config_;
};
