#include "storage/s3_transfer.h"
#include <aws/s3/S3Client.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <aws/core/client/ClientConfiguration.h>
#include <fstream>
#include "utils/logger.h"
#include <filesystem>

namespace fs = std::filesystem;

namespace {
    bool parse_s3_uri(const std::string& uri, std::string& bucket, std::string& key) {
        if (uri.rfind("s3://", 0) != 0) return false;
        size_t slash_pos = uri.find('/', 5);
        if (slash_pos == std::string::npos) {
            bucket = uri.substr(5);
            key = "";
        } else {
            bucket = uri.substr(5, slash_pos - 5);
            key = uri.substr(slash_pos + 1);
        }
        return !bucket.empty();
    }
}

namespace s3 {

bool download_file(const std::string& s3_uri, const std::string& local_path, const Config& config) {
    std::string bucket, key;
    if (!parse_s3_uri(s3_uri, bucket, key) || key.empty()) {
        Logger::Get()->error("Invalid S3 URI for download: {}", s3_uri);
        return false;
    }

    Aws::Client::ClientConfiguration client_config;
    if (!config.aws_endpoint_url.empty()) {
        client_config.endpointOverride = config.aws_endpoint_url;
    }
    Aws::S3::S3Client s3_client(client_config);
    Aws::S3::Model::GetObjectRequest request;
    request.SetBucket(bucket);
    request.SetKey(key);

    auto outcome = s3_client.GetObject(request);
    if (!outcome.IsSuccess()) {
        Logger::Get()->error("Error downloading from S3: {}", outcome.GetError().GetMessage());
        return false;
    }

    std::ofstream local_file(local_path, std::ios::binary);
    local_file << outcome.GetResult().GetBody().rdbuf();
    return true;
}

bool upload_directory(const std::string& local_dir, const std::string& s3_prefix, const Config& config) {
    std::string bucket, prefix_key;
    if (!parse_s3_uri(s3_prefix, bucket, prefix_key)) {
        Logger::Get()->error("Invalid S3 prefix for upload: {}", s3_prefix);
        return false;
    }

    // Ensure prefix ends with a slash if it's not empty
    if (!prefix_key.empty() && prefix_key.back() != '/') {
        prefix_key += '/';
    }

    Aws::Client::ClientConfiguration client_config;
    if (!config.aws_endpoint_url.empty()) {
        client_config.endpointOverride = config.aws_endpoint_url;
    }
    Aws::S3::S3Client s3_client(client_config);
    bool all_success = true;

    for (const auto& entry : fs::directory_iterator(local_dir)) {
        if (!entry.is_regular_file()) continue;

        std::string filename = entry.path().filename().string();
        std::string s3_key = prefix_key + filename;

        Aws::S3::Model::PutObjectRequest request;
        request.SetBucket(bucket);
        request.SetKey(s3_key);

        auto input_data = Aws::MakeShared<Aws::FStream>("PutObjectInputStream",
            entry.path().string(), std::ios_base::in | std::ios_base::binary);
        request.SetBody(input_data);

        auto outcome = s3_client.PutObject(request);
        if (!outcome.IsSuccess()) {
            Logger::Get()->error("Error uploading {}: {}", filename, outcome.GetError().GetMessage());
            all_success = false;
        } else {
            Logger::Get()->info("Successfully uploaded {} to s3://{}/{}", filename, bucket, s3_key);
        }
    }

    return all_success;
}

} // namespace s3
