#include "core/application.h"
#include "messaging/kafka_consumer.h"
#include "messaging/kafka_producer.h"
#include "storage/s3_transfer.h"
#include "transcoder/transcoder.h"

#include "utils/logger.h"
#include <aws/core/Aws.h>
#include <filesystem>
#include <stdexcept>
#include <iostream>

namespace fs = std::filesystem;

Application::Application() {
    try {
        config_ = Config::load();
        Logger::Init(config_.log_level);
    } catch (const std::exception& e) {
        std::cerr << "Failed to initialize application: " << e.what() << std::endl;
        throw;
    }
}

int Application::run(const std::atomic<bool>& keep_running) {
    Logger::Get()->info("Video Transcoder Application Started");

    try {
        // AWS SDK Initialization
        Aws::SDKOptions options;
        Aws::InitAPI(options);
        
        {
            KafkaConsumerWrapper consumer(config_);
            KafkaProducerWrapper producer(config_);

            while (keep_running) {
                auto event = consumer.poll();
                if (!event) {
                    continue; // Timeout, check keep_running
                }

                Logger::Get()->info("Processing video ID: {} from {}", event->video_id, event->source_s3_uri);

                // Setup temp directories
                std::string job_temp_dir = config_.temp_dir + "/" + event->video_id;
                std::string hls_out_dir = job_temp_dir + "/hls";
                
                try {
                    fs::create_directories(hls_out_dir);

                    // 1. Download
                    std::string local_input_path = job_temp_dir + "/input_video";
                    Logger::Get()->info("Downloading from S3...");
                    if (!s3::download_file(event->source_s3_uri, local_input_path, config_)) {
                        throw std::runtime_error("Download failed");
                    }

                    // 2. Transcode
                    Logger::Get()->info("Transcoding to HLS...");
                    if (!transcoder::transcode_to_hls(local_input_path, hls_out_dir)) {
                        throw std::runtime_error("Transcode failed");
                    }

                    // 3. Upload
                    std::string s3_out_prefix = config_.output_s3_prefix + "/" + event->video_id;
                    Logger::Get()->info("Uploading HLS segments to {}...", s3_out_prefix);
                    if (!s3::upload_directory(hls_out_dir, s3_out_prefix, config_)) {
                        throw std::runtime_error("Upload failed");
                    }

                    // 4. Send event to Kafka
                    producer.send_processed_event(event->video_id, s3_out_prefix);

                    // 5. Commit offset on success
                    consumer.commit();
                    Logger::Get()->info("Successfully processed video: {}", event->video_id);

                } catch (const std::exception& e) {
                    Logger::Get()->error("Error processing video {}: {}", event->video_id, e.what());
                    // We don't commit the offset so the message might be re-processed or go to DLQ later
                }

                // Cleanup temp files
                std::error_code ec;
                fs::remove_all(job_temp_dir, ec);
                if (ec) {
                    Logger::Get()->warn("Failed to clean up temp dir {}: {}", job_temp_dir, ec.message());
                }
            }
        }
        
        Aws::ShutdownAPI(options);

    } catch (const std::exception& e) {
        Logger::Get()->error("Fatal error: {}", e.what());
        return 1;
    }

    Logger::Get()->info("Application shutdown complete.");
    return 0;
}
