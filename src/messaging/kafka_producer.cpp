#include "messaging/kafka_producer.h"
#include <cppkafka/cppkafka.h>
#include <nlohmann/json.hpp>
#include "utils/logger.h"

using json = nlohmann::json;

class KafkaProducerWrapper::Impl {
public:
    cppkafka::Configuration config_;
    cppkafka::Producer producer_;
    std::string topic_name_;

    static cppkafka::Configuration make_config(const Config& app_config) {
        cppkafka::Configuration config = {
            {"metadata.broker.list", app_config.kafka_brokers}
        };
        if (!app_config.kafka_user.empty()) {
            config.set("security.protocol", "sasl_plaintext");
            config.set("sasl.mechanism", "PLAIN");
            config.set("sasl.username", app_config.kafka_user);
            config.set("sasl.password", app_config.kafka_password);
        }
        return config;
    }

    Impl(const Config& app_config)
        : config_(make_config(app_config))
        , producer_(config_)
        , topic_name_(app_config.kafka_transcoded_topic)
    {
        Logger::Get()->info("Kafka Producer initialized for topic: {}", topic_name_);
    }
};

KafkaProducerWrapper::KafkaProducerWrapper(const Config& config)
    : pimpl_(new Impl(config)) {}

KafkaProducerWrapper::~KafkaProducerWrapper() {
    // Flush pending messages before destruction
    try {
        pimpl_->producer_.flush();
    } catch (const std::exception& e) {
        Logger::Get()->error("Error flushing Kafka producer: {}", e.what());
    }
    delete pimpl_;
}

void KafkaProducerWrapper::send_processed_event(const std::string& video_id, const std::string& upload_path) {
    try {
        json j;
        j["uid"] = video_id;
        j["transcoded_url"] = upload_path;

        std::string payload = j.dump();

        pimpl_->producer_.produce(cppkafka::MessageBuilder(pimpl_->topic_name_).payload(payload));
        
        // We flush immediately for this specific use case to ensure the event is sent before offset commit
        pimpl_->producer_.flush();
        
        Logger::Get()->info("Sent video.transcoded event for video {}", video_id);
    } catch (const std::exception& e) {
        Logger::Get()->error("Failed to send Kafka event: {}", e.what());
    }
}
