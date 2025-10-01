#pragma once

// Error and result types shared by the client SDK and the server.
//
// Error codes are part of the wire protocol: their numeric values are stable
// and must never be renumbered. Codes marked "client-side" are produced only by
// the SDK and never appear in a server response.

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>

namespace rivet {

enum class ErrorCode : std::uint16_t {
    ok = 0,

    // General request errors.
    invalid_argument = 1,
    not_found = 2,
    already_exists = 3,
    resource_exhausted = 4,
    timed_out = 5,
    cancelled = 6,
    unavailable = 7,
    permission_denied = 8,
    unauthenticated = 9,
    unsupported = 10,
    internal = 11,
    throttled = 12,

    // Storage.
    corrupt_data = 20,
    io_error = 21,
    no_space = 22,
    storage_failure = 23,
    unsupported_format = 24,

    // Topics and partitions.
    unknown_topic = 30,
    unknown_partition = 31,
    topic_deleted = 32,
    topic_being_deleted = 33,
    partition_unavailable = 34,
    offset_out_of_range = 35,
    record_too_large = 36,
    unknown_producer = 37,

    // Consumer groups.
    fenced = 40,
    unknown_member = 41,
    rebalance_required = 42,

    // Protocol and connection state.
    protocol_error = 50,
    unsupported_version = 51,
    connection_lost = 52,  // client-side
    outcome_unknown = 53,  // client-side
    not_sent = 54,         // client-side
};

// Stable lower-case identifier, e.g. "offset_out_of_range". Unknown values map
// to "unknown_error" so that a newer server's codes remain printable.
[[nodiscard]] std::string_view to_string(ErrorCode code) noexcept;

// Maps a numeric code received from the wire. Values this build does not know
// are preserved as-is; callers should treat them like `internal`.
[[nodiscard]] constexpr ErrorCode error_code_from_wire(std::uint16_t raw) noexcept {
    return static_cast<ErrorCode>(raw);
}

class Error {
  public:
    Error(ErrorCode code, std::string message) : code_(code), message_(std::move(message)) {}

    [[nodiscard]] ErrorCode code() const noexcept { return code_; }
    [[nodiscard]] const std::string& message() const noexcept { return message_; }

    // "<code>: <message>", or just "<code>" when the message is empty.
    [[nodiscard]] std::string to_string() const;

  private:
    ErrorCode code_;
    std::string message_;
};

// Thrown only when a caller reads the value of a failed Result or the error of
// a successful one. That is a programming error, not a runtime failure.
class BadResultAccess : public std::logic_error {
  public:
    using std::logic_error::logic_error;
};

namespace detail {
[[noreturn]] void throw_bad_result_access(const char* what);
}  // namespace detail

// Holds either a T or an Error. Used at every subsystem boundary instead of
// exceptions; see docs/engineering/style.md.
template <typename T>
class [[nodiscard]] Result {
    static_assert(!std::is_reference_v<T>, "Result<T&> is not supported; use a pointer");
    static_assert(!std::is_same_v<std::remove_cv_t<T>, Error>, "Result<Error> is ambiguous");

  public:
    using value_type = T;

    template <typename U = T,
              typename = std::enable_if_t<!std::is_same_v<std::remove_cvref_t<U>, Result>
                                          && !std::is_same_v<std::remove_cvref_t<U>, Error>
                                          && std::is_constructible_v<T, U&&>>>
    // NOLINTNEXTLINE(google-explicit-constructor): implicit success conversion is the point.
    Result(U&& value) : storage_(std::in_place_index<0>, std::forward<U>(value)) {}

    // NOLINTNEXTLINE(google-explicit-constructor)
    Result(Error error) : storage_(std::in_place_index<1>, std::move(error)) {}

    // A default-constructed Result is an `internal` error, never a value. It
    // exists for frameworks that default-construct results, such as Asio's
    // co_spawn on its exception path; code should always construct a value or
    // an error explicitly.
    Result() : storage_(std::in_place_index<1>, Error(ErrorCode::internal, "result not set")) {}

    [[nodiscard]] bool ok() const noexcept { return storage_.index() == 0; }
    explicit operator bool() const noexcept { return ok(); }

    [[nodiscard]] T& value() & {
        require_value();
        return *std::get_if<0>(&storage_);
    }
    [[nodiscard]] const T& value() const& {
        require_value();
        return *std::get_if<0>(&storage_);
    }
    // Moves the value out. Returns by value (not T&&) so that expressions like
    // `for (auto& x : make_result().value())` do not bind to a dead temporary.
    [[nodiscard]] T value() && {
        require_value();
        return std::move(*std::get_if<0>(&storage_));
    }

    [[nodiscard]] T& operator*() & { return value(); }
    [[nodiscard]] const T& operator*() const& { return value(); }
    [[nodiscard]] T operator*() && { return std::move(*this).value(); }
    [[nodiscard]] T* operator->() { return &value(); }
    [[nodiscard]] const T* operator->() const { return &value(); }

    template <typename U>
    [[nodiscard]] T value_or(U&& fallback) const& {
        return ok() ? *std::get_if<0>(&storage_) : static_cast<T>(std::forward<U>(fallback));
    }

    [[nodiscard]] const Error& error() const& {
        require_error();
        return *std::get_if<1>(&storage_);
    }
    [[nodiscard]] Error error() && {
        require_error();
        return std::move(*std::get_if<1>(&storage_));
    }

    [[nodiscard]] ErrorCode code() const noexcept {
        // A variant left valueless by a throwing move holds neither alternative;
        // report it as internal rather than dereferencing nothing.
        const Error* error = std::get_if<1>(&storage_);
        if (error != nullptr) {
            return error->code();
        }
        return ok() ? ErrorCode::ok : ErrorCode::internal;
    }

  private:
    void require_value() const {
        if (!ok()) {
            detail::throw_bad_result_access("Result::value() called on an error");
        }
    }
    void require_error() const {
        if (storage_.index() != 1) {
            detail::throw_bad_result_access("Result::error() called on a value");
        }
    }

    std::variant<T, Error> storage_;
};

template <>
class [[nodiscard]] Result<void> {
  public:
    Result() noexcept = default;

    // NOLINTNEXTLINE(google-explicit-constructor)
    Result(Error error) : error_(std::move(error)) {}

    [[nodiscard]] bool ok() const noexcept { return !error_.has_value(); }
    explicit operator bool() const noexcept { return ok(); }

    [[nodiscard]] const Error& error() const& {
        if (!error_.has_value()) {
            detail::throw_bad_result_access("Status::error() called on success");
        }
        return *error_;
    }
    [[nodiscard]] Error error() && {
        if (!error_.has_value()) {
            detail::throw_bad_result_access("Status::error() called on success");
        }
        return std::move(*error_);
    }

    [[nodiscard]] ErrorCode code() const noexcept {
        return error_.has_value() ? error_->code() : ErrorCode::ok;
    }

  private:
    std::optional<Error> error_;
};

using Status = Result<void>;

}  // namespace rivet
