#pragma once
#include <string>

#include "core/config.h"

namespace s3 {

// Downloads an S3 URI (s3://bucket/key) to a local file path
bool download_file(const std::string& s3_uri, const std::string& local_path, const Config& config);

// Uploads an entire local directory to an S3 prefix
// E.g. upload_directory("/tmp/out", "s3://bucket/out_prefix")
bool upload_directory(const std::string& local_dir, const std::string& s3_prefix, const Config& config);

} // namespace s3
