#include <rivet/error.hpp>

namespace rivet {

std::string_view to_string(ErrorCode code) noexcept {
    switch (code) {
        case ErrorCode::ok:
            return "ok";
        case ErrorCode::invalid_argument:
            return "invalid_argument";
        case ErrorCode::not_found:
            return "not_found";
        case ErrorCode::already_exists:
            return "already_exists";
        case ErrorCode::resource_exhausted:
            return "resource_exhausted";
        case ErrorCode::timed_out:
            return "timed_out";
        case ErrorCode::cancelled:
            return "cancelled";
        case ErrorCode::unavailable:
            return "unavailable";
        case ErrorCode::permission_denied:
            return "permission_denied";
        case ErrorCode::unauthenticated:
            return "unauthenticated";
        case ErrorCode::unsupported:
            return "unsupported";
        case ErrorCode::internal:
            return "internal";
        case ErrorCode::throttled:
            return "throttled";
        case ErrorCode::corrupt_data:
            return "corrupt_data";
        case ErrorCode::io_error:
            return "io_error";
        case ErrorCode::no_space:
            return "no_space";
        case ErrorCode::storage_failure:
            return "storage_failure";
        case ErrorCode::unsupported_format:
            return "unsupported_format";
        case ErrorCode::unknown_topic:
            return "unknown_topic";
        case ErrorCode::unknown_partition:
            return "unknown_partition";
        case ErrorCode::topic_deleted:
            return "topic_deleted";
        case ErrorCode::topic_being_deleted:
            return "topic_being_deleted";
        case ErrorCode::partition_unavailable:
            return "partition_unavailable";
        case ErrorCode::offset_out_of_range:
            return "offset_out_of_range";
        case ErrorCode::record_too_large:
            return "record_too_large";
        case ErrorCode::unknown_producer:
            return "unknown_producer";
        case ErrorCode::fenced:
            return "fenced";
        case ErrorCode::unknown_member:
            return "unknown_member";
        case ErrorCode::rebalance_required:
            return "rebalance_required";
        case ErrorCode::protocol_error:
            return "protocol_error";
        case ErrorCode::unsupported_version:
            return "unsupported_version";
        case ErrorCode::connection_lost:
            return "connection_lost";
        case ErrorCode::outcome_unknown:
            return "outcome_unknown";
        case ErrorCode::not_sent:
            return "not_sent";
    }
    return "unknown_error";
}

std::string Error::to_string() const {
    std::string out{rivet::to_string(code_)};
    if (!message_.empty()) {
        out += ": ";
        out += message_;
    }
    return out;
}

namespace detail {
void throw_bad_result_access(const char* what) {
    throw BadResultAccess(what);
}
}  // namespace detail

}  // namespace rivet
