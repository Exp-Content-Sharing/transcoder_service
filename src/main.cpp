#include "core/application.h"
#include "utils/logger.h"

#include <csignal>
#include <atomic>
#include <iostream>

std::atomic<bool> keep_running{true};

void signal_handler(int signum) {
    Logger::Get()->info("Interrupt signal ({}) received. Shutting down gracefully...", signum);
    keep_running = false;
}

int main(int argc, char** argv) {
    // Register signal handlers
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    try {
        // Run the application
        Application app;
        return app.run(keep_running);
    } catch (const std::exception& e) {
        // Error already printed in Application constructor or elsewhere
        return 1;
    }
}
