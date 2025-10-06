#pragma once

// Error propagation helpers for Result/Status. Internal only: public SDK
// headers must not export macros.

#include <format>
#include <string>
#include <utility>

#include <rivet/error.hpp>

#define RIVET_CONCAT_INNER(a, b) a##b
#define RIVET_CONCAT(a, b) RIVET_CONCAT_INNER(a, b)

// Evaluates `expr` (a Status or Result<T>) and returns its error from the
// enclosing function if it failed.
#define RIVET_TRY(expr)                                  \
    do {                                                 \
        auto&& rivet_try_result_ = (expr);               \
        if (!rivet_try_result_.ok()) {                   \
            return std::move(rivet_try_result_).error(); \
        }                                                \
    } while (false)

// Evaluates `expr` (a Result<T>); on success move-assigns the value to `lhs`,
// which may be a declaration such as `auto x`; otherwise returns the error.
#define RIVET_ASSIGN_OR_RETURN(lhs, expr) \
    RIVET_ASSIGN_OR_RETURN_IMPL(RIVET_CONCAT(rivet_aor_, __LINE__), lhs, expr)

// `lhs` cannot be parenthesised because it may be a declaration
// (`const auto x`); `tmp` is always a plain identifier generated above.
// NOLINTBEGIN(bugprone-macro-parentheses)
#define RIVET_ASSIGN_OR_RETURN_IMPL(tmp, lhs, expr) \
    auto tmp = (expr);                              \
    if (!tmp.ok()) {                                \
        return std::move(tmp).error();              \
    }                                               \
    lhs = std::move(tmp).value()
// NOLINTEND(bugprone-macro-parentheses)

// Coroutine forms of the two macros above: identical, but `co_return` the
// error. Used in asio::awaitable functions, where `return` is ill-formed.
#define RIVET_CO_TRY(expr)                                     \
    do {                                                       \
        auto&& rivet_co_try_result_ = (expr);                  \
        if (!rivet_co_try_result_.ok()) {                      \
            co_return std::move(rivet_co_try_result_).error(); \
        }                                                      \
    } while (false)

#define RIVET_ASSIGN_OR_CO_RETURN(lhs, expr) \
    RIVET_ASSIGN_OR_CO_RETURN_IMPL(RIVET_CONCAT(rivet_aocr_, __LINE__), lhs, expr)

// NOLINTBEGIN(bugprone-macro-parentheses): see RIVET_ASSIGN_OR_RETURN_IMPL.
#define RIVET_ASSIGN_OR_CO_RETURN_IMPL(tmp, lhs, expr) \
    auto tmp = (expr);                                 \
    if (!tmp.ok()) {                                   \
        co_return std::move(tmp).error();              \
    }                                                  \
    lhs = std::move(tmp).value()
// NOLINTEND(bugprone-macro-parentheses)

namespace rivet {

// Builds an Error with a std::format message.
template <typename... Args>
[[nodiscard]] Error make_error(ErrorCode code, std::format_string<Args...> fmt, Args&&... args) {
    return Error(code, std::format(fmt, std::forward<Args>(args)...));
}

// Prefixes context to an error while keeping its code.
[[nodiscard]] inline Error with_context(const Error& error, std::string_view context) {
    std::string message{context};
    if (!error.message().empty()) {
        message += ": ";
        message += error.message();
    }
    return Error(error.code(), std::move(message));
}

}  // namespace rivet
