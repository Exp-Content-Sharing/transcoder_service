#pragma once
#include <string>
#include "core/config.h"

class KafkaProducerWrapper {
public:
    KafkaProducerWrapper(const Config& config);
    ~KafkaProducerWrapper();

    // Sends an event to the video.processed topic
    void send_processed_event(const std::string& video_id, const std::string& upload_path);

private:
    class Impl;
    Impl* pimpl_;
};
