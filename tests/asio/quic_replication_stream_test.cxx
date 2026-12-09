/*
 * Copyright 2017-present eBay Inc.
 * Licensed under the Apache License, Version 2.0.
 */

#include "nuraft.hxx"
#include "quic_rpc_transport.hxx"
#include "raft_functional_common.hxx"

#include <atomic>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace {

using namespace nuraft;
using raft_functional_common::TestMgr;
using raft_functional_common::TestSm;

/** Fail the test with the expectation that did not hold. */
void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

/** Poll an asynchronous Raft transition without assuming the choice of network worker. */
template<typename Predicate>
void wait_for(Predicate ready, const char* message) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(12);
    while (!ready()) {
        require(std::chrono::steady_clock::now() < deadline, message);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
}

/** Own a real file-TLS voter and its retained store across a disconnect and restart. */
struct voter {
    /** Create a voter on a dedicated fixture endpoint, retaining its log and state manager. */
    voter(int id, int port, bool native, bool metadata, std::string endpoint_host = "localhost")
        : manager(cs_new<TestMgr>(id, endpoint_host + ":" + std::to_string(port))),
          state(cs_new<TestSm>()), port(port), native(native), metadata(metadata) {}

    /** Stop the listener and join transport callbacks before freeing the store. */
    ~voter() {
        if (server) {
            launcher.shutdown();
        }
    }

    /** Launch or reopen the voter, optionally keeping append probes on the RPC path. */
    void start(bool pipeline_enabled = true) {
        asio_service::options options;
        options.enable_ssl_ = true;
        options.server_cert_file_ = "cert.pem";
        options.server_key_file_ = "key.pem";
        options.root_cert_file_ = "cert.pem";
        options.thread_pool_size_ = 2;
        options.streaming_mode_ = true;
        if (!native) {
            options.quic_native_replication_ = false;
        }
        options.quic_combine_append_frames_ = !metadata;
        options.quic_send_buffering_ = !metadata;
        if (metadata) {
            // These voters share the localhost certificate while using different routing endpoints.
            options.quic_tls_server_name_ = "localhost";
            /** Take the one-shot metadata only when this append is addressed to the second voter. */
            options.write_req_meta_ = [this](const asio_service_meta_cb_params& params) {
                if (params.msg_type_ == append_entries_request && params.dst_id_ == 2 &&
                    send_request_marker.exchange(false, std::memory_order_acq_rel)) {
                    return std::string("one-shot");
                }
                return std::string{};
            };
            /** Confirm that the single-use marker survived admission to the selected transport. */
            options.read_req_meta_ = [this](const asio_service_meta_cb_params&, const std::string& data) {
                if (data == "one-shot") {
                    received_request_marker.store(true, std::memory_order_release);
                }
                return data.empty() || data == "one-shot";
            };
            /** Encode the original request identity, including the exact data batch size. */
            options.write_resp_meta_ = [](const asio_service_meta_cb_params& params) {
                return response_metadata(params);
            };
            /** Verify that the receiver saw the same request rather than a synthetic watermark. */
            options.read_resp_meta_ = [this](const asio_service_meta_cb_params& params, const std::string& data) {
                const auto matches = data == response_metadata(params);
                if (matches && params.msg_type_ == append_entries_request && !params.req_->log_entries().empty()) {
                    valid_metadata.fetch_add(1, std::memory_order_relaxed);
                }
                return matches;
            };
        }

        raft_params params;
        params.heart_beat_interval_ = 100;
        params.election_timeout_lower_bound_ = 500;
        params.election_timeout_upper_bound_ = 900;
        params.client_req_timeout_ = 6000;
        params.return_method_ = raft_params::async_handler;
        params.parallel_log_appending_ = true;
        params.max_log_gap_in_stream_ = pipeline_enabled ? 128 : 0;
        params.max_bytes_in_flight_in_stream_ = 4 * 1024 * 1024;
        params.min_streaming_batch_entries_ = 8;
        server = launcher.init(state, manager, nullptr, port, options, params);
        require(bool(server), "Failed to start a QUIC voter");
    }

    /** Retire the connection and retain the same log for subsequent catch-up. */
    void stop() {
        require(launcher.shutdown(), "Failed to stop a QUIC voter");
        server.reset();
    }

    /** Derive response metadata that is valid only when both hooks see the original request. */
    static std::string response_metadata(const asio_service_meta_cb_params& params) {
        return std::to_string(params.src_id_) + ":" + std::to_string(params.dst_id_) + ":" +
               std::to_string(params.log_idx_) + ":" + std::to_string(params.req_->log_entries().size());
    }

    /** Own persisted term, membership and in-memory log data across reconnect. */
    const ptr<TestMgr> manager;
    /** Own application data for replica equality checks. */
    const ptr<TestSm> state;
    /** Private listener port used by this voter. */
    const int port;
    /** Whether to use the package's stream policy or explicitly opt out. */
    const bool native;
    /** Whether to require the per-request response metadata protocol. */
    const bool metadata;
    /** Mark the next append to voter two with application metadata that can only be serialized once. */
    std::atomic<bool> send_request_marker{false};
    /** Remember the arrival of the one-shot marker even after the following appends have completed. */
    std::atomic<bool> received_request_marker{false};
    /** Number of append-data responses accepted by the original-request metadata verifier. */
    std::atomic<uint64_t> valid_metadata{0};
    /** Join the server, RPC listener and MsQuic service on shutdown. */
    raft_launcher launcher;
    /** Current server incarnation, empty when this voter is offline. */
    ptr<raft_server> server;
};

/** Submit a unique payload and keep the asynchronous quorum result for validation. */
ptr<cmd_result<ptr<buffer>>> submit(voter& leader, uint64_t value) {
    auto payload = buffer::alloc(sizeof(value));
    payload->put(value);
    payload->pos(0);
    auto result = leader.server->append_entries({payload});
    require(result->get_accepted(), "Leader declined an append");
    return result;
}

/** Wait for the quorum to commit every write in a burst and return the leader's durable progress. */
ulong write_burst(voter& leader, uint64_t initial_value) {
    std::vector<ptr<cmd_result<ptr<buffer>>>> results;
    for (uint64_t offset = 0; offset < 80; ++offset) {
        results.push_back(submit(leader, initial_value + offset));
    }
    for (auto& result : results) {
        wait_for([&] { return result->has_result(); }, "Timed out committing an append");
        require(result->get_result_code() == cmd_result_code::OK, "Append failed before quorum commit");
    }
    return leader.server->get_committed_log_idx();
}

/** Compare application state after both replicas have applied the requested commit index. */
void verify_caught_up(voter& source, voter& replica, ulong committed) {
    wait_for([&] { return replica.server->get_committed_log_idx() >= committed; }, "Follower did not catch up");
    require(source.state->isSame(*replica.state), "Follower application data differs");
}

/** Verify the package's stream policy, RPC fallback, follower durability, and leadership change. */
void qualify_replication(bool metadata) {
    // Independent ports avoid reusing a live UDP endpoint after the first fixture drains.
    const int port = metadata ? 26331 : 26321;
    voter first(1, port, true, metadata);
    // The configured certificate name must also work with an IP literal and an asynchronously resolved name.
    voter second(2, port + 1, true, metadata, metadata ? "127.0.0.1" : "localhost");
    voter legacy(3, port + 2, false, metadata, metadata ? "LOCALHOST" : "localhost");

    first.start(!metadata);
    wait_for([&] { return first.server->is_leader(); }, "Initial voter did not become leader");
    const auto streams_before = quic_replication_streams_used();
    for (auto* replica : {&second, &legacy}) {
        replica->start();
        auto result = first.server->add_srv(*replica->manager->get_srv_config());
        require(result->get_accepted(), "Leader rejected a voter join");
        wait_for([&] { return bool(first.server->get_srv_config(replica->manager->server_id())); },
                 "Voter membership did not commit");
    }
    if (metadata) {
        // Establish the negotiated connection while Raft still sends ordinary append probes.
        auto initial = write_burst(first, 500);
        verify_caught_up(first, second, initial);
        first.send_request_marker.store(true, std::memory_order_release);
        auto marked = write_burst(first, 600);
        verify_caught_up(first, second, marked);
        require(second.received_request_marker.load(std::memory_order_acquire),
                "Fallback discarded one-shot request metadata");
        auto params = first.server->get_current_params();
        params.max_log_gap_in_stream_ = 128;
        first.server->update_params(params);
        // Complete another RPC prefix probe so the next burst can use the newly enabled stream.
        auto probed = write_burst(first, 700);
        verify_caught_up(first, second, probed);
    }

    auto committed = write_burst(first, 1000);
    verify_caught_up(first, second, committed);
    verify_caught_up(first, legacy, committed);
    if (NURAFT_MSQUIC_NATIVE_STREAMING) {
        wait_for([&] { return quic_replication_streams_used() == streams_before + 1; },
                 "Expected one append stream to the compatible peer");
    } else {
        require(quic_replication_streams_used() == streams_before,
                "The MsQuic RPC package unexpectedly used an append stream");
    }
    if (metadata) {
        require(first.valid_metadata.load() > 0, "Append metadata was never verified");
    }

    legacy.stop();
    second.manager->set_disk_delay(second.server.get(), 240);
    const auto next_index = first.server->get_last_log_idx() + 1;
    auto durable = submit(first, 2000);
    wait_for([&] { return second.server->get_last_log_idx() >= next_index; },
             "The second voter did not receive the durability probe");
    require(second.manager->get_inmem_log_store()->last_durable_index() < next_index,
            "The probe missed the follower's pending durability window");
    require(!durable->has_result(), "Raft committed before the only reachable follower flush");
    wait_for([&] { return durable->has_result(); }, "The durable quorum did not commit");
    require(durable->get_result_code() == cmd_result_code::OK, "Durability probe failed");
    second.manager->set_disk_delay(second.server.get(), 0);

    committed = write_burst(first, 3000);
    legacy.start();
    verify_caught_up(first, legacy, committed);

    second.stop();
    committed = write_burst(first, 3500);
    second.start();
    verify_caught_up(first, second, committed);

    first.server->yield_leadership(false, 2);
    wait_for([&] { return second.server->is_leader(); }, "Leadership did not transfer into a new term");
    committed = write_burst(second, 4000);
    verify_caught_up(second, first, committed);
    verify_caught_up(second, legacy, committed);
    if (NURAFT_MSQUIC_NATIVE_STREAMING) {
        require(quic_replication_streams_used() >= streams_before + 2,
                "The new leader did not create a fresh replication stream");
    } else {
        require(quic_replication_streams_used() == streams_before,
                "The new leader unexpectedly used an append stream in the MsQuic RPC package");
    }
}

}

/** Report any failed replication invariant as a CTest failure. */
int main() {
    try {
        qualify_replication(false);
        qualify_replication(true);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
