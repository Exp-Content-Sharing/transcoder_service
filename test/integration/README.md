# Transcoder Integration Tests

This directory contains automated end-to-end integration tests for the transcoder service using `pytest` and `testcontainers`.

## Prerequisites

Before running the integration tests, ensure you have the following installed and configured on your host system:

1. **Docker**
   - Required by `testcontainers` to automatically spin up temporary Kafka and Floci (local S3) containers during the test run.

2. **FFmpeg (via APT)**
   - The transcoder relies on `ffmpeg` being available in the system `PATH` to process videos.
   - **Important**: You must install `ffmpeg` via your system's package manager (e.g., `sudo apt install ffmpeg`). Do **not** use the `snap` version. Snap packages run in strict sandboxes with private `/tmp` directories, which will cause "No such file or directory" errors when the transcoder attempts to pass temporary files in `/tmp` to `ffmpeg`.

3. **Compiled Transcoder Binary**
   - The integration tests execute the actual transcoder binary as a subprocess.
   - By default, the test suite expects the binary to be built and located at `../../build/transcoder`. Make sure you have run your build system (e.g., `cmake` and `make`) in the `build` directory.
   - Alternatively, you can specify a custom binary path using the `--bin-path` flag: `pytest --bin-path=/custom/path/to/transcoder`

4. **Python Dependencies**
   - Ensure you are using the Python virtual environment (`.venv`) with all required test packages installed (such as `pytest`, `testcontainers`, `kafka-python`, and `boto3`).

## Running the Tests

To run the integration tests from this directory:

```bash
# Activate the virtual environment
source .venv/bin/activate

# Run pytest (use -s to show detailed stdout/stderr application logs)
pytest -v -s test_transcoder.py
```
