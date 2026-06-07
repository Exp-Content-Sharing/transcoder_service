# Transcoder Service - Content Sharing Platform

A C++ service for transcoding videos into HLS format, triggered by Kafka events and using S3 for storage.

## Project Overview

- **Core Functionality:** Listens for video upload notifications on Kafka, downloads the video from S3, transcodes it to HLS using FFmpeg, uploads the resulting segments back to S3, and publishes a completion event.
- **Language:** C++17
- **Architecture:**
  - `src/core`: Main application loop and configuration management.
  - `src/messaging`: Kafka consumer/producer wrappers.
  - `src/storage`: S3 integration via AWS SDK.
  - `src/transcoder`: FFmpeg-based transcoding logic.
  - `src/utils`: Logging and shared utilities.

## Main Technologies

- **Build System:** CMake (3.15+)
- **Dependency Management:** vcpkg
- **Cloud/Storage:** AWS SDK for C++ (S3)
- **Messaging:** [cppkafka](https://github.com/mfontanini/cppkafka) (wrapping rdkafka)
- **Logging:** [spdlog](https://github.com/gabime/spdlog)
- **Transcoding:** FFmpeg (external binary called via shell)

## Building and Running

### Prerequisites
- CMake
- vcpkg
- FFmpeg installed in system PATH
- C++17 compatible compiler

### Build Commands
```bash
# Set up vcpkg toolchain (if not using global integration)
cmake -B build -S . -DCMAKE_TOOLCHAIN_FILE=[path/to/vcpkg]/scripts/buildsystems/vcpkg.cmake
cmake --build build
```

### Running
The application is configured via environment variables (e.g., `KAFKA_BOOTSTRAP_SERVERS`, `AWS_ENDPOINT_URL`).
```bash
./build/transcoder
```

## Testing

### Integration Tests
Located in `test/integration`. These tests use Python, `pytest`, and `testcontainers` to spin up Kafka and S3 (via Floci) mocks.
```bash
cd test/integration
uv run pytest  # or pip install -r requirements.txt && pytest
```

## Development Conventions

- **Code Style:** Standard C++17. Uses `spdlog` for all logging.
- **Error Handling:** Exceptions are used for fatal errors; `bool` returns with logging for operation success/failure.
- **Memory Management:** RAII is used where possible.
- **FFmpeg Integration:** Currently uses `std::system` to call the `ffmpeg` binary.
