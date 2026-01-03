#include <rivet/types.hpp>

namespace rivet {

std::string_view to_string(Durability durability) noexcept {
    switch (durability) {
        case Durability::fsync:
            return "fsync";
        case Durability::os_buffered:
            return "os-buffered";
    }
    return "unknown";
}

std::string_view to_string(AckLevel level) noexcept {
    switch (level) {
        case AckLevel::written:
            return "written";
        case AckLevel::durable:
            return "durable";
    }
    return "unknown";
}

std::string_view to_string(PartitionState state) noexcept {
    switch (state) {
        case PartitionState::healthy:
            return "healthy";
        case PartitionState::failed:
            return "failed";
    }
    return "unknown";
}

std::string_view to_string(Compression compression) noexcept {
    switch (compression) {
        case Compression::none:
            return "none";
        case Compression::zstd:
            return "zstd";
    }
    return "unknown";
}

}  // namespace rivet
