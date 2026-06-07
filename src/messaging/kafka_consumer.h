#pragma once
#include <string>
#include <optional>
#include "core/config.h"

struct TranscodeEvent {
    std::string source_s3_uri;
    std::string video_id; // Derived from URI if not present, but for now we expect it or we extract from URI
};

class KafkaConsumerWrapper {
public:
    KafkaConsumerWrapper(const Config& config);
    ~KafkaConsumerWrapper();

    // Polls for an event, blocking until one is available or interrupted
    std::optional<TranscodeEvent> poll();
    
    // Commit the offset of the currently processing message
    void commit();

private:
    class Impl;
    Impl* pimpl_;
};
