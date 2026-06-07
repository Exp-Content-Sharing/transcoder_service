#include "messaging/kafka_consumer.h"
#include <cppkafka/cppkafka.h>
#include <nlohmann/json.hpp>
#include "utils/logger.h"
#include <stdexcept>
#include <regex>

using json = nlohmann::json;

class KafkaConsumerWrapper::Impl {
public:
    cppkafka::Configuration config_;
    cppkafka::Consumer consumer_;
    cppkafka::Message current_msg_;

    static cppkafka::Configuration make_config(const Config& app_config) {
        cppkafka::Configuration config = {
            {"metadata.broker.list", app_config.kafka_brokers},
            {"group.id", app_config.kafka_group_id},
            {"enable.auto.commit", false}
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
        , consumer_(config_)
    {
        consumer_.subscribe({app_config.kafka_uploaded_topic});
        Logger::Get()->info("Subscribed to topic: {}", app_config.kafka_uploaded_topic);
    }
};

KafkaConsumerWrapper::KafkaConsumerWrapper(const Config& config)
    : pimpl_(new Impl(config)) {}

KafkaConsumerWrapper::~KafkaConsumerWrapper() {
    delete pimpl_;
}

std::optional<TranscodeEvent> KafkaConsumerWrapper::poll() {
    while (true) {
        cppkafka::Message msg = pimpl_->consumer_.poll(std::chrono::milliseconds(1000));
        
        if (!msg) {
            continue; // timeout
        }

        if (msg.get_error()) {
            if (!msg.is_eof()) {
                Logger::Get()->error("Kafka error: {}", msg.get_error().to_string());
            }
            continue;
        }

        pimpl_->current_msg_ = std::move(msg); // Store for commit

        try {
            std::string payload(pimpl_->current_msg_.get_payload().begin(), pimpl_->current_msg_.get_payload().end());
            auto j = json::parse(payload);

            TranscodeEvent event;
            if (!j.contains("source_s3_uri")) {
                Logger::Get()->error("Skipping message: missing source_s3_uri");
                commit(); // Commit invalid messages so we don't get stuck
                continue;
            }
            
            event.source_s3_uri = j["source_s3_uri"].get<std::string>();

            // Basic URI validation
            if (event.source_s3_uri.rfind("s3://", 0) != 0) {
                 Logger::Get()->error("Skipping message: invalid s3 uri scheme");
                 commit();
                 continue;
            }

            if (j.contains("video_id")) {
                event.video_id = j["video_id"].get<std::string>();
            } else {
                // Extract video_id from URI: s3://bucket/.../video_id.mp4
                size_t last_slash = event.source_s3_uri.find_last_of('/');
                size_t last_dot = event.source_s3_uri.find_last_of('.');
                if (last_slash != std::string::npos && last_dot != std::string::npos && last_dot > last_slash) {
                    event.video_id = event.source_s3_uri.substr(last_slash + 1, last_dot - last_slash - 1);
                } else {
                    Logger::Get()->error("Skipping message: could not derive video_id");
                    commit();
                    continue;
                }
            }

            // Security: validate video_id format to prevent path traversal when creating directories
            std::regex id_regex("^[a-zA-Z0-9_-]+$");
            if (!std::regex_match(event.video_id, id_regex)) {
                Logger::Get()->error("Skipping message: invalid video_id format");
                commit();
                continue;
            }

            return event;

        } catch (const std::exception& e) {
            Logger::Get()->error("Error parsing message payload: {}", e.what());
            commit(); // Commit invalid messages
        }
    }
}

void KafkaConsumerWrapper::commit() {
    if (pimpl_->current_msg_) {
        try {
            pimpl_->consumer_.commit(pimpl_->current_msg_);
        } catch (const cppkafka::Exception& e) {
            Logger::Get()->error("Failed to commit offset: {}", e.what());
        }
    }
}
