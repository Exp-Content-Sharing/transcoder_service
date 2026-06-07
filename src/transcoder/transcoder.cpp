#include "transcoder/transcoder.h"
#include "utils/logger.h"
#include <sstream>
#include <cstdlib>

namespace transcoder {
// TODO: Call FFMPEG using C API
bool transcode_to_hls(const std::string& input_path, const std::string& output_dir) {
    // Construct ffmpeg command to remux into HLS format
    // -y: overwrite output files without asking
    // -i: input file
    // -c copy: copy streams without re-encoding (as requested)
    // -f hls: output format
    // output_dir/playlist.m3u8: output manifest file
    
    std::ostringstream cmd;
    cmd << "ffmpeg -y -i \"" << input_path << "\" "
        << "-c copy "
        << "-f hls "
        << "\"" << output_dir << "/playlist.m3u8\"";

    std::string command = cmd.str();
    Logger::Get()->info("Executing: {}", command);

    // Execute command
    int result = std::system(command.c_str());

    if (result != 0) {
        Logger::Get()->error("ffmpeg command failed with exit code: {}", result);
        return false;
    }

    return true;
}

} // namespace transcoder
