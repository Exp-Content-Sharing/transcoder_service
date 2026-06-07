#pragma once
#include <string>

namespace transcoder {

// Transcodes the input video to HLS format and saves the output in output_dir.
// This uses the 'ffmpeg' CLI binary internally.
bool transcode_to_hls(const std::string& input_path, const std::string& output_dir);

} // namespace transcoder
