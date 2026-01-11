#pragma once

#include <chrono>
#include <functional>
#include <memory>
#include <regex>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "support/temp_dir.hpp"
#include "system/support/rivetd_process.hpp"
#include "system/support/wire.hpp"

namespace rivet::test {

class SystemTest : public ::testing::Test {
  protected:
    TempDir tmp_{"rivet-system"};
    std::filesystem::path data_ = tmp_ / "data";

    // Starts rivetd on data_ (or options.data_dir) and waits until ready;
    // null with a test failure, including rivetd's stderr, otherwise.
    std::unique_ptr<RivetdProcess> start(RivetdOptions options = {}) {
        if (options.data_dir.empty()) {
            options.data_dir = data_;
        }
        auto process = std::make_unique<RivetdProcess>(tmp_.path(), options);
        if (!process->wait_ready()) {
            ADD_FAILURE() << "rivetd did not become ready: " << process->describe();
            return nullptr;
        }
        return process;
    }

    // Value of an unlabelled metric in /metrics, or -1.
    static double metric(const RivetdProcess& rivetd, const std::string& name) {
        const HttpResponse r = http_get(rivetd.metrics_port(), "/metrics");
        std::smatch m;
        const std::regex line("(^|\\n)" + name + " ([0-9.e+-]+)");
        return std::regex_search(r.body, m, line) ? std::stod(m[2].str()) : -1;
    }

    // Polls `condition` until it holds or `timeout` passes.
    static bool eventually(const std::function<bool()>& condition,
                           std::chrono::milliseconds timeout = std::chrono::seconds(10)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!condition()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return true;
    }
};

}  // namespace rivet::test
