#pragma once
#include <string>
#include <cstdlib>
#include <stdexcept>
#include <fstream>
#include <sstream>
#include <filesystem>

struct Config {
    std::string kafka_brokers;
    std::string kafka_uploaded_topic;
    std::string kafka_group_id;
    std::string kafka_transcoded_topic;
    std::string output_s3_prefix;
    std::string temp_dir;
    std::string aws_endpoint_url;
    std::string kafka_user;
    std::string kafka_password;
    std::string log_level;

    static Config load() {
        Config config;
        
        auto get_env = [](const char* key, const char* default_val = nullptr) -> std::string {
            const char* val = std::getenv(key);
            if (val) return val;
            if (default_val) return default_val;
            if (default_val == nullptr) {
                 throw std::runtime_error(std::string("Missing required environment variable: ") + key);
            }
            return "";
        };

        auto read_file = [](const std::string& path) -> std::string {
            std::ifstream file(path);
            if (!file.is_open()) {
                throw std::runtime_error("Could not open file: " + path);
            }
            std::stringstream buffer;
            buffer << file.rdbuf();
            std::string content = buffer.str();
            // Remove trailing whitespace/newlines
            content.erase(content.find_last_not_of(" \n\r\t")+1);
            return content;
        };

        config.kafka_uploaded_topic = get_env("KAFKA_UPLOADED_TOPIC", "video.uploaded");
        config.kafka_group_id = get_env("KAFKA_GROUP_ID", "transcoder-group");
        config.kafka_transcoded_topic = get_env("KAFKA_TRANSCODED_TOPIC", "video.transcoded");
        config.output_s3_prefix = get_env("OUTPUT_S3_PREFIX");
        config.temp_dir = get_env("TEMP_DIR", "/tmp/transcoder");
        config.aws_endpoint_url = get_env("AWS_ENDPOINT_URL", "");
        config.log_level = get_env("LOG_LEVEL", "info");

        std::string kafka_secret_path = get_env("KAFKA_SECRET_PATH", "/etc/secrets/kafka");
        
        namespace fs = std::filesystem;
        fs::path secret_dir(kafka_secret_path);

        config.kafka_user = read_file((secret_dir / "user").string());
        config.kafka_password = read_file((secret_dir / "password").string());
        config.kafka_brokers = read_file((secret_dir / "broker_endpoint").string());

        if (config.kafka_user.empty() || config.kafka_password.empty() || config.kafka_brokers.empty()) {
            throw std::runtime_error("Missing required Kafka credential fields (user, password, broker_endpoint) in secret files");
        }

        // Ensure prefix doesn't end with slash to avoid double slashes later
        if (!config.output_s3_prefix.empty() && config.output_s3_prefix.back() == '/') {
            config.output_s3_prefix.pop_back();
        }

        return config;
    }
};
