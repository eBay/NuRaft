/************************************************************************
Copyright 2017-present eBay Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#include "asio_service.hxx"

#define QUIC_API_ENABLE_PREVIEW_FEATURES
#include <msquic.h>

#include <array>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace {

/** Create a file-TLS service configuration that selects the MsQuic transport. */
nuraft::asio_service::options service_options(size_t workers) {
    nuraft::asio_service::options options;
    options.thread_pool_size_ = workers;
    options.enable_ssl_ = true;
    options.server_cert_file_ = "cert.pem";
    options.server_key_file_ = "key.pem";
    options.root_cert_file_ = "cert.pem";
    return options;
}

/** Verify the live library exposes the configured size with both CPU-placement flags disabled. */
void check_execution(size_t workers) {
    const QUIC_API_TABLE* api = nullptr;
    if (QUIC_FAILED(MsQuicOpen2(&api))) {
        throw std::runtime_error("Unable to inspect the active MsQuic library");
    }
    std::array<uint8_t, QUIC_GLOBAL_EXECUTION_CONFIG_MIN_SIZE + 2 * sizeof(uint16_t)> bytes = {};
    uint32_t size = bytes.size();
    const auto status = api->GetParam(nullptr, QUIC_PARAM_GLOBAL_EXECUTION_CONFIG, &size, bytes.data());
    MsQuicClose(api);
    if (QUIC_FAILED(status) ||
        size != QUIC_GLOBAL_EXECUTION_CONFIG_MIN_SIZE + workers * sizeof(uint16_t)) {
        throw std::runtime_error("MsQuic did not publish the requested execution configuration");
    }
    QUIC_GLOBAL_EXECUTION_CONFIG execution = {};
    std::memcpy(&execution, bytes.data(), QUIC_GLOBAL_EXECUTION_CONFIG_MIN_SIZE);
    if (execution.ProcessorCount != workers ||
        !(execution.Flags & QUIC_GLOBAL_EXECUTION_CONFIG_FLAG_NO_IDEAL_PROC) ||
        (execution.Flags & QUIC_GLOBAL_EXECUTION_CONFIG_FLAG_AFFINITIZE)) {
        throw std::runtime_error("MsQuic did not apply the requested unpinned worker count");
    }
}

/** Ensure a second active service cannot silently request a different process-wide worker count. */
void check_conflict(size_t workers) {
    try {
        nuraft::asio_service conflicting(service_options(workers));
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error("Conflicting MsQuic worker count was accepted");
}

}

/** Qualify explicit worker counts, process-global sharing, and a full restart. */
int main() {
    try {
        const bool multiple_processors = std::thread::hardware_concurrency() > 1;
        {
            nuraft::asio_service first(service_options(1));
            nuraft::asio_service same(service_options(1));
            nuraft::asio_service automatic(service_options(0));
            check_execution(1);
            if (multiple_processors) {
                check_conflict(2);
            }
        }
        if (multiple_processors) {
            nuraft::asio_service restarted(service_options(2));
            check_execution(2);
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << std::endl;
        return 1;
    }
    return 0;
}
