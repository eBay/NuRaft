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

#include "quic_rpc_transport.hxx"

#include "peer.hxx"
#include "raft_rpc_wire.hxx"
#include "raft_server_handler.hxx"
#include "rpc_exception.hxx"
#include "tracer.hxx"

#define QUIC_API_ENABLE_PREVIEW_FEATURES
#include <msquic.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <deque>
#include <iterator>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace nuraft {
namespace {

/** Protocol identifier fixes the framing and single ordered bidi stream contract. */
char peer_protocol[] = "nuraft-rpc/1";
/** MsQuic copies this advertised application protocol when opening a configuration. */
const QUIC_BUFFER alpn = {sizeof(peer_protocol) - 1, reinterpret_cast<uint8_t*>(peer_protocol)};

/** Version two retains the RPC stream and enables a separate append stream on the connection. */
char replication_protocol[] = "nuraft-rpc/2";
/** This profile preserves one response per original request for metadata callbacks. */
char replication_metadata_protocol[] = "nuraft-rpc/2-meta";
/** Prefer cumulative acknowledgements on peers without response metadata hooks. */
const QUIC_BUFFER replication_alpns[] = {
    {sizeof(replication_protocol) - 1, reinterpret_cast<uint8_t*>(replication_protocol)},
    {sizeof(replication_metadata_protocol) - 1, reinterpret_cast<uint8_t*>(replication_metadata_protocol)},
    alpn,
};

/** Wire profiles negotiated independently for each connection. */
enum class replication_mode { rpc, cumulative, metadata };

/** Decode the append stream profile after TLS application protocol negotiation. */
replication_mode negotiated_replication(const uint8_t* negotiated, uint8_t length) {
    if (length == sizeof(replication_protocol) - 1 &&
        std::memcmp(negotiated, replication_protocol, length) == 0) {
        return replication_mode::cumulative;
    }
    if (length == sizeof(replication_metadata_protocol) - 1 &&
        std::memcmp(negotiated, replication_metadata_protocol, length) == 0) {
        return replication_mode::metadata;
    }
    return replication_mode::rpc;
}

/** Prefix size for the cumulative frame number on each replication acknowledgement. */
constexpr size_t replication_prefix_size = sizeof(uint64_t);

/** Validated once per outbound replication stream for tests and runtime diagnostics. */
std::atomic<uint64_t> replication_streams_used{0};

/** Raise a transport construction error containing the failing operation and QUIC status. */
void require_quic(QUIC_STATUS status, const char* operation) {
    if (QUIC_FAILED(status)) {
        throw std::runtime_error(std::string(operation) + " failed with QUIC status " + std::to_string(status));
    }
}

/** Serializes process-wide execution selection with initialization of the first registration. */
std::mutex execution_gate;

/** Read the configured execution header. A zero count indicates no explicit partition list. */
QUIC_GLOBAL_EXECUTION_CONFIG read_execution(const QUIC_API_TABLE& api) {
    uint32_t size = 0;
    const auto status = api.GetParam(nullptr, QUIC_PARAM_GLOBAL_EXECUTION_CONFIG, &size, nullptr);
    QUIC_GLOBAL_EXECUTION_CONFIG header = {};
    if (status == QUIC_STATUS_BUFFER_TOO_SMALL) {
        std::vector<uint8_t> bytes(size);
        require_quic(api.GetParam(nullptr, QUIC_PARAM_GLOBAL_EXECUTION_CONFIG, &size, bytes.data()),
                     "GetParam(execution partitions)");
        std::memcpy(&header, bytes.data(), QUIC_GLOBAL_EXECUTION_CONFIG_MIN_SIZE);
    } else {
        require_quic(status, "GetParam(execution partitions)");
    }
    return header;
}

/** Publish the requested worker count in the process-wide MsQuic configuration. */
void set_execution(const QUIC_API_TABLE& api, size_t count) {
    QUIC_GLOBAL_EXECUTION_CONFIG header = {};
    header.Flags = QUIC_GLOBAL_EXECUTION_CONFIG_FLAG_NO_IDEAL_PROC;
    header.ProcessorCount = static_cast<uint32_t>(count);
    std::vector<uint8_t> bytes(QUIC_GLOBAL_EXECUTION_CONFIG_MIN_SIZE + count * sizeof(uint16_t));
    std::memcpy(bytes.data(), &header, QUIC_GLOBAL_EXECUTION_CONFIG_MIN_SIZE);
    for (uint16_t partition = 0; partition < count; ++partition) {
        std::memcpy(bytes.data() + QUIC_GLOBAL_EXECUTION_CONFIG_MIN_SIZE + partition * sizeof(partition),
                    &partition, sizeof(partition));
    }
    require_quic(api.SetParam(nullptr, QUIC_PARAM_GLOBAL_EXECUTION_CONFIG, static_cast<uint32_t>(bytes.size()),
                              bytes.data()), "SetParam(execution partitions)");
}

/** Apply the configured count before lazy initialization. Caller must hold execution_gate. */
void configure_execution(const QUIC_API_TABLE& api, size_t count) {
    if (!count) {
        return;
    }
    const auto available = std::thread::hardware_concurrency();
    if (count > UINT16_MAX || (available && count > available)) {
        throw std::invalid_argument("NuRaft thread_pool_size_ exceeds the available MsQuic processors");
    }
    auto current = read_execution(api);
    if (!current.ProcessorCount) {
        set_execution(api, count);
        // MsQuic also reports success when it ignores a new partition list after initialization.
        current = read_execution(api);
    }
    if (current.ProcessorCount != count) {
        throw std::invalid_argument("NuRaft thread_pool_size_ conflicts with the process-wide MsQuic worker count");
    }
    if (!(current.Flags & QUIC_GLOBAL_EXECUTION_CONFIG_FLAG_NO_IDEAL_PROC) ||
        (current.Flags & QUIC_GLOBAL_EXECUTION_CONFIG_FLAG_AFFINITIZE)) {
        throw std::invalid_argument("MsQuic is already configured to request CPU affinity");
    }
}

/** Hold the encoded bytes and the MsQuic descriptor until SEND_COMPLETE. */
struct quic_send {
    /** Retain the frame and prepend a little-endian frame number on replication acknowledgements. */
    explicit quic_send(ptr<buffer> frame, uint64_t sequence = 0)
        : frame_(std::move(frame))
    {
        if (sequence) {
            for (size_t index = 0; index < prefix_.size(); ++index) {
                prefix_[index] = static_cast<uint8_t>(sequence >> (8 * index));
            }
            descriptors_[count_++] = {static_cast<uint32_t>(prefix_.size()), prefix_.data()};
        }
        descriptors_[count_++] = {static_cast<uint32_t>(frame_->size()), frame_->data_begin()};
    }

    /** Owns the stable bytes given to MsQuic. */
    ptr<buffer> frame_;
    /** Optional acknowledgement frame number retained until SEND_COMPLETE. */
    std::array<uint8_t, replication_prefix_size> prefix_;
    /** Scatter/gather buffers borrowed by MsQuic until SEND_COMPLETE. */
    QUIC_BUFFER descriptors_[2];
    /** Descriptors populated for the current send. */
    uint32_t count_ = 0;
};

/** Track append flow credit without retaining the request or a per-request completion. */
struct replication_progress {
    /** Next log index expected if the follower accepts this frame. */
    uint64_t next_index;
    /** Payload bytes charged to this follower's Raft streaming window. */
    size_t bytes;
    /** Whether this frame was sent without acquiring the Raft peer's busy flag. */
    bool streaming;
    /** Required only when a response metadata hook needs the exact original request. */
    ptr<req_msg> metadata_request;
};

/** Combine adjacent acknowledgements before entering the leader's Raft state machine. */
struct received_progress {
    /** Latest response in the current receive event, including a terminal rejection. */
    ptr<resp_msg> response;
    /** Total payload credit being retired across all completed frames in the event. */
    size_t bytes = 0;
    /** True when every retired frame was sent without owning the peer busy flag. */
    bool streaming = true;
};

/** Apply one or more adjacent request frames without delaying an isolated write beyond its receive event. */
struct received_append {
    /** Take the current decoded request and remember whether a following frame can extend it. */
    void start(ptr<req_msg> next, bool combine) {
        request = std::move(next);
        frames = 1;
        combinable = combine && application_data(*request);
    }

    /** Move contiguous application entries into the batch. A Raft control record ends the batch. */
    bool extend(req_msg& next) {
        if (!combinable || request->get_term() != next.get_term() ||
            request->get_src() != next.get_src() || request->get_dst() != next.get_dst() ||
            request->get_extra_flags() != next.get_extra_flags() ||
            next.get_commit_idx() < request->get_commit_idx() || !application_data(next)) {
            return false;
        }
        auto& entries = request->log_entries();
        if (next.get_last_log_idx() != request->get_last_log_idx() + entries.size() ||
            next.get_last_log_term() != entries.back()->get_term()) {
            return false;
        }
        auto& suffix = next.log_entries();
        entries.insert(entries.end(), std::make_move_iterator(suffix.begin()), std::make_move_iterator(suffix.end()));
        request->set_commit_idx(next.get_commit_idx());
        ++frames;
        return true;
    }

    /** Retained message until all its entries have met the follower's append contract. */
    ptr<req_msg> request;
    /** Number of on-wire frames this one request represents. */
    uint64_t frames = 0;

private:
    /** Check that the request is a nonempty batch of ordinary state-machine entries. */
    static bool application_data(req_msg& request) {
        const auto& entries = request.log_entries();
        return !entries.empty() && std::all_of(entries.begin(), entries.end(), [](const ptr<log_entry>& entry) {
            return entry->get_val_type() == log_val_type::app_log;
        });
    }

    /** True while this batch contains only combinable application entries. */
    bool combinable = false;
};

/** Parse one ordered QUIC stream independently of all other streams on the connection. */
struct receive_cursor {
    /** Owned frame under construction after its header is complete. */
    ptr<buffer> frame;
    /** Header storage large enough for either direction and the acknowledgement prefix. */
    std::array<byte, raft_rpc_wire::request_header_size + replication_prefix_size> header;
    /** Number of bytes staged in the header or assembled into the frame. */
    size_t size = 0;
    /** Decoded cumulative frame number when this stream receives acknowledgements. */
    uint64_t sequence = 0;
};

/** Keep a request and its completion together until the ordered response or connection failure. */
struct pending_rpc {
    /** Transaction-local sequence used by deadline callbacks. */
    uint64_t sequence;
    /** Inputs retained for metadata verification and failed completions. */
    ptr<req_msg> request;
    /** Called once after the queue releases this entry. */
    rpc_handler complete;
    /** Unsent requests retain their frame until their turn is admitted. */
    ptr<buffer> frame;
};

class quic_listener;

}

/** Own the MsQuic API, registration, and TLS credentials shared by peer channels. */
class quic_rpc_engine {
public:
    /** Construct both configurations, unwinding each successfully opened handle on an error. */
    quic_rpc_engine(const asio_service_options& options, quic_rpc_transport::deadline_scheduler schedule,
                    quic_rpc_transport::endpoint_resolver resolve_endpoint, ptr<logger> log)
        : options_(options), schedule_timeout_(std::move(schedule)),
          resolve_endpoint_(std::move(resolve_endpoint)),
          replication_enabled_(NURAFT_MSQUIC_NATIVE_STREAMING &&
                               options.quic_native_replication_ && options.streaming_mode_),
          metadata_profile_(options.write_resp_meta_ || options.read_resp_meta_), log_(std::move(log)) {
        require_quic(MsQuicOpen2(&api_), "MsQuicOpen2");
        try {
            {
                std::lock_guard<std::mutex> hold(execution_gate);
                configure_execution(*api_, options_.thread_pool_size_);
                const QUIC_REGISTRATION_CONFIG profile = {"nuraft", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
                require_quic(api_->RegistrationOpen(&profile, &registration_), "RegistrationOpen");
            }
            QUIC_SETTINGS settings = {};
            settings.IsSet.SendBufferingEnabled = TRUE;
            settings.SendBufferingEnabled = options_.quic_send_buffering_;
            require_quic(api_->ConfigurationOpen(registration_, protocols(), protocol_count(), &settings, sizeof(settings),
                                                  nullptr, &client_), "ConfigurationOpen(client)");
            settings.IsSet.PeerBidiStreamCount = TRUE;
            settings.PeerBidiStreamCount = replication_enabled_ ? 2 : 1;
            require_quic(api_->ConfigurationOpen(registration_, protocols(), protocol_count(), &settings, sizeof(settings),
                                                  nullptr, &server_), "ConfigurationOpen(server)");

            QUIC_CERTIFICATE_FILE files = {options_.server_key_file_.c_str(), options_.server_cert_file_.c_str()};
            QUIC_CREDENTIAL_CONFIG server_credentials = {};
            server_credentials.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE;
            server_credentials.CertificateFile = &files;
            require_quic(api_->ConfigurationLoadCredential(server_, &server_credentials),
                         "ConfigurationLoadCredential(server)");

            QUIC_CREDENTIAL_CONFIG client_credentials = {};
            client_credentials.Type = QUIC_CREDENTIAL_TYPE_NONE;
            client_credentials.Flags = QUIC_CREDENTIAL_FLAG_CLIENT;
            if (options_.skip_verification_) {
                client_credentials.Flags |= QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
            } else if (!options_.root_cert_file_.empty()) {
                client_credentials.Flags |= QUIC_CREDENTIAL_FLAG_SET_CA_CERTIFICATE_FILE;
                client_credentials.CaCertificateFile = options_.root_cert_file_.c_str();
            }
            require_quic(api_->ConfigurationLoadCredential(client_, &client_credentials),
                         "ConfigurationLoadCredential(client)");
        } catch (...) {
            close_registration();
            MsQuicClose(api_);
            throw;
        }
    }

    /** Release the API after the transport has stopped admission and drained child handles. */
    ~quic_rpc_engine() {
        close_registration();
        MsQuicClose(api_);
    }

    /** Return the negotiated protocol candidates in preference order. */
    const QUIC_BUFFER* protocols() const {
        return replication_enabled_ ? replication_alpns + (metadata_profile_ ? 1 : 0) : &alpn;
    }

    /** Return the number of protocol candidates. */
    uint32_t protocol_count() const { return replication_enabled_ ? (metadata_profile_ ? 2 : 3) : 1; }

    /** Prevent further opens, stop all listeners, then ask MsQuic to retire remaining connections. */
    void stop();

    /** Release the configurations and wait for any connections that still hold the registration. */
    void close_registration() {
        if (server_) {
            api_->ConfigurationClose(server_);
            server_ = nullptr;
        }
        if (client_) {
            api_->ConfigurationClose(client_);
            client_ = nullptr;
        }
        if (registration_) {
            api_->RegistrationClose(registration_);
            registration_ = nullptr;
        }
    }

    /** Copy of the Raft metadata and TLS options for all connections in this registration. */
    const asio_service_options options_;
    /** Timer scheduler remains live until stop joins MsQuic. */
    const quic_rpc_transport::deadline_scheduler schedule_timeout_;
    /** Resolve destination hostnames independently of the expected certificate name. */
    const quic_rpc_transport::endpoint_resolver resolve_endpoint_;
    /** Enable the append stream ALPNs when both streaming and native replication are configured. */
    const bool replication_enabled_;
    /** Require one response frame per original request when metadata hooks are installed. */
    const bool metadata_profile_;
    /** Retain the service logger until its last connection callback retires. */
    const ptr<logger> log_;
    /** Valid until every connection and listener has retired. */
    const QUIC_API_TABLE* api_ = nullptr;
    /** Owns the shared execution context for all transport handles. */
    HQUIC registration_ = nullptr;
    /** Holds file-based server credentials. */
    HQUIC server_ = nullptr;
    /** Holds server trust settings for outbound connections. */
    HQUIC client_ = nullptr;
    /** Serializes registration shutdown against new handle opens. */
    std::mutex admission_;
    /** Latched by stop while holding admission_. */
    bool stopping_ = false;
    /** Weak entries allow listeners to retire independently before registration shutdown. */
    std::vector<std::weak_ptr<quic_listener>> listeners_;
    /** Assigns distinct application-facing session IDs. */
    std::atomic<uint64_t> next_session_{1};
};

namespace {

/** Run Raft RPCs over one ordered bidirectional stream owned by a peer connection. */
class quic_channel final : public raft_server_handler, public std::enable_shared_from_this<quic_channel> {
public:
    /** Allocate a channel and distinguish inbound routing from client response decoding. */
    quic_channel(ptr<quic_rpc_engine> engine, ptr<msg_handler> inbound = nullptr)
        : engine_(std::move(engine)), inbound_(std::move(inbound)),
          session_(engine_->next_session_++) {}

    /** Attach the accepted handle and take one owning callback reference on success. */
    QUIC_STATUS accept(const QUIC_NEW_CONNECTION_INFO& info, HQUIC connection) {
        QUIC_ADDR_STR address = {};
        QUIC_ADDR remote_address = *info.RemoteAddress;
        remote_port_ = QuicAddrGetPort(&remote_address);
        QuicAddrSetPort(&remote_address, 0);
        if (QuicAddrToString(&remote_address, &address)) {
            remote_ = address.Address;
        }
        replication_mode_ = negotiated_replication(info.NegotiatedAlpn, info.NegotiatedAlpnLength);
        connection_ = connection;
        auto context = std::unique_ptr<ptr<quic_channel>>(new ptr<quic_channel>(shared_from_this()));
        api()->SetCallbackHandler(connection, reinterpret_cast<void*>(connection_event), context.get());
        const auto status = api()->ConnectionSetConfiguration(connection, engine_->server_);
        if (QUIC_SUCCEEDED(status)) {
            context.release();
        }
        return status;
    }

    /** Admit append frames with a single progress callback for the stream's lifetime. */
    bool send_replication(const ptr<peer>& destination, uint64_t rpc_id,
                          ptr<req_msg>& request, const rpc_handler& completion,
                          size_t bytes, bool streaming) {
        if (replication_mode_ == replication_mode::rpc) {
            return false;
        }
        const auto& options = engine_->options_;
        // A request hook may consume a one-shot broadcast. Choose its transport first.
        auto frame = options.write_req_meta_ ? nullptr : raft_rpc_wire::encode_request(*request, options);
        std::unique_lock<std::mutex> hold(gate_);
        if (unavailable_ || replication_refused_) {
            return false;
        }
        if (!replication_stream_) {
            // Finish the RPC prefix probe before the follower can see any append data on the second stream.
            if (!streaming || !pending_.empty()) {
                return false;
            }
            if (!open_replication_locked()) {
                replication_refused_ = true;
                return false;
            }
            replication_peer_ = destination;
            replication_rpc_id_ = rpc_id;
            replication_term_ = request->get_term();
            replication_source_ = request->get_src();
            replication_destination_ = request->get_dst();
            replication_completion_ = completion;
        } else if (request->get_term() != replication_term_) {
            // Drive recovery through a fresh RPC prefix probe after a leadership change.
            shutdown_locked();
            return true;
        }
        if (!frame) {
            // Application callbacks may reenter Raft. Keep them outside the channel gate.
            hold.unlock();
            try {
                frame = raft_rpc_wire::encode_request(*request, options);
            } catch (...) {
                shutdown();
                throw;
            }
            hold.lock();
            if (unavailable_ || replication_refused_ || !replication_stream_) {
                // This frame already consumed its callback. Resume through normal connection failure handling.
                shutdown_locked();
                return true;
            }
        }
        const auto next_index = request->get_last_log_idx() + request->log_entries().size() + 1;
        auto metadata_request = engine_->options_.read_resp_meta_ ? request : nullptr;
        replication_pending_.push_back({next_index, bytes, streaming, std::move(metadata_request)});
        destination->bytes_in_flight_add(bytes);
        send_frame_locked(replication_stream_, std::move(frame));
        return true;
    }

    /** Retain the request, send eligible FIFO work, and arm a timeout outside the channel lock. */
    void send(const std::string& host, uint16_t port, ptr<req_msg>& request, rpc_handler& complete, uint64_t timeout) {
        auto frame = raft_rpc_wire::encode_request(*request, engine_->options_);
        uint64_t sequence = 0;
        bool rejected = false;
        {
            std::lock_guard<std::mutex> hold(gate_);
            rejected = unavailable_ || (!connection_ && !start_peer_locked(host, port));
            if (!rejected) {
                sequence = next_request_++;
                pending_.push_back({sequence, request, complete, std::move(frame)});
                send_ready_locked();
            }
        }
        if (rejected) {
            pending_rpc failed{0, request, complete, nullptr};
            complete_error(failed);
        } else if (timeout) {
            const std::weak_ptr<quic_channel> weak = shared_from_this();
            // Reserve the scheduler through submission. Shutdown drops that borrow before destroying the service.
            std::lock_guard<std::mutex> admit(engine_->admission_);
            if (!engine_->stopping_) {
                // A completed, expired or destroyed channel needs no further timer work.
                engine_->schedule_timeout_(timeout, [weak, sequence] {
                    if (auto channel = weak.lock()) {
                        channel->expire(sequence);
                    }
                });
            }
        }
    }

    /** Check the channel failure latch without taking the send lock. */
    bool abandoned() const { return unavailable_; }

    /** Request asynchronous shutdown from a caller or stream callback. */
    void shutdown() {
        std::lock_guard<std::mutex> hold(gate_);
        shutdown_locked();
    }

private:
    /** Borrow the still-live API through the registration retained by this channel. */
    const QUIC_API_TABLE* api() const { return engine_->api_; }

    /** Set the failure latch and ask MsQuic to deliver its final callbacks. Caller holds gate_. */
    void shutdown_locked() {
        if (!unavailable_.exchange(true) && connection_) {
            api()->ConnectionShutdown(connection_, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
        }
    }

    /** Start a peer or keep its RPCs queued while resolving an independently named destination. */
    bool start_peer_locked(const std::string& host, uint16_t port) {
        if (resolving_) {
            return true;
        }
        const auto& name = engine_->options_.quic_tls_server_name_;
        if (name.empty() || name == host) {
            return connect_locked(host, port);
        }
        // Run address setup on the ASIO scheduler. MsQuic SetParam can wait on a network worker.
        std::lock_guard<std::mutex> admit(engine_->admission_);
        if (engine_->stopping_) {
            unavailable_ = true;
            return false;
        }
        /** Retain pending requests even if the caller releases the peer before setup completes. */
        auto ready = [channel = shared_from_this(), port](std::string endpoint) {
            channel->resolved_peer(endpoint, port);
        };
        QUIC_ADDR address = {};
        if (QuicAddrFromString(host.c_str(), port, &address)) {
            /** Defer even numerical addresses so SetParam never blocks a Raft network callback. */
            engine_->schedule_timeout_(0, [ready = std::move(ready), host]() { ready(host); });
        } else {
            engine_->resolve_endpoint_(host, std::move(ready));
        }
        resolving_ = true;
        return true;
    }

    /** Ignore events on an unpublished connection; its setup task still owns the handle. */
    static QUIC_STATUS QUIC_API preparing_connection_event(HQUIC, void*, QUIC_CONNECTION_EVENT*) {
        return QUIC_STATUS_SUCCESS;
    }

    /** Set the routing address without holding any lock that a MsQuic callback may need. */
    HQUIC prepare_address(const QUIC_ADDR& address) {
        HQUIC connection = nullptr;
        {
            std::lock_guard<std::mutex> admit(engine_->admission_);
            if (engine_->stopping_ ||
                QUIC_FAILED(api()->ConnectionOpen(engine_->registration_, preparing_connection_event,
                                                  nullptr, &connection))) {
                return nullptr;
            }
        }
        if (QUIC_FAILED(api()->SetParam(connection, QUIC_PARAM_CONN_REMOTE_ADDRESS, sizeof(address), &address))) {
            api()->ConnectionClose(connection);
            return nullptr;
        }
        return connection;
    }

    /** Open the connection after DNS or retire the pending callbacks outside the channel gate. */
    void resolved_peer(const std::string& endpoint, uint16_t port) {
        QUIC_ADDR address = {};
        HQUIC connection = !unavailable_ && QuicAddrFromString(endpoint.c_str(), port, &address)
            ? prepare_address(address) : nullptr;
        std::deque<pending_rpc> failed;
        {
            std::lock_guard<std::mutex> hold(gate_);
            resolving_ = false;
            if (!unavailable_ && connection &&
                connect_locked(engine_->options_.quic_tls_server_name_, port, &connection)) {
                send_ready_locked();
                return;
            }
            shutdown_locked();
            if (!connection_) {
                failed.swap(pending_);
            }
        }
        if (connection) {
            api()->ConnectionClose(connection);
        }
        for (auto& work : failed) {
            complete_error(work);
        }
    }

    /** Adopt the optional prepared handle and start TLS with the expected name. Caller holds gate_. */
    bool connect_locked(const std::string& name, uint16_t port, HQUIC* prepared = nullptr) {
        std::lock_guard<std::mutex> admit(engine_->admission_);
        if (engine_->stopping_) {
            unavailable_ = true;
            return false;
        }
        auto connection_context = std::unique_ptr<ptr<quic_channel>>(new ptr<quic_channel>(shared_from_this()));
        if (prepared) {
            connection_ = std::exchange(*prepared, nullptr);
            api()->SetCallbackHandler(connection_, reinterpret_cast<void*>(connection_event), connection_context.get());
        } else if (QUIC_FAILED(api()->ConnectionOpen(engine_->registration_, connection_event,
                                                    connection_context.get(), &connection_))) {
            unavailable_ = true;
            return false;
        }
        auto stream_context = std::unique_ptr<ptr<quic_channel>>(new ptr<quic_channel>(shared_from_this()));
        if (QUIC_FAILED(api()->StreamOpen(connection_, QUIC_STREAM_OPEN_FLAG_NONE, stream_event,
                                         stream_context.get(), &stream_))) {
            api()->ConnectionClose(connection_);
            connection_ = nullptr;
            unavailable_ = true;
            return false;
        }
        const auto status = api()->ConnectionStart(connection_, engine_->client_, QUIC_ADDRESS_FAMILY_UNSPEC,
                                                   name.c_str(), port);
        if (QUIC_FAILED(status)) {
            api()->StreamClose(stream_);
            stream_ = nullptr;
            api()->ConnectionClose(connection_);
            connection_ = nullptr;
            unavailable_ = true;
            return false;
        }
        stream_context.release();
        connection_context.release();
        if (QUIC_FAILED(api()->StreamStart(stream_, QUIC_STREAM_START_FLAG_IMMEDIATE))) {
            shutdown_locked();
            return false;
        }
        return true;
    }

    /** Open the second client-initiated stream while holding the connection gate. */
    bool open_replication_locked() {
        auto owner = std::unique_ptr<ptr<quic_channel>>(new ptr<quic_channel>(shared_from_this()));
        if (QUIC_FAILED(api()->StreamOpen(connection_, QUIC_STREAM_OPEN_FLAG_NONE, replication_event,
                                         owner.get(), &replication_stream_))) {
            return false;
        }
        if (QUIC_FAILED(api()->StreamStart(replication_stream_,
                                          QUIC_STREAM_START_FLAG_IMMEDIATE | QUIC_STREAM_START_FLAG_FAIL_BLOCKED))) {
            api()->StreamClose(replication_stream_);
            replication_stream_ = nullptr;
            return false;
        }
        owner.release();
        return true;
    }

    /** Submit owned frame bytes while gate_ protects the stream handle against shutdown. */
    bool send_frame_locked(HQUIC stream, ptr<buffer> frame, uint64_t sequence = 0) {
        if (!stream || unavailable_) {
            return false;
        }
        std::unique_ptr<quic_send> packet(new quic_send(std::move(frame), sequence));
        // Transfer ownership before StreamSend, which can retire a copy on another worker.
        auto* context = packet.release();
        if (QUIC_FAILED(api()->StreamSend(stream, context->descriptors_, context->count_, QUIC_SEND_FLAG_NONE, context))) {
            delete context;
            shutdown_locked();
            return false;
        }
        return true;
    }

    /** Maintain the transport FIFO, sending at most one outstanding RPC when streaming is disabled. */
    void send_ready_locked() {
        if (!stream_) {
            return;
        }
        while (submitted_ < pending_.size() && (engine_->options_.streaming_mode_ || submitted_ == 0)) {
            if (!send_frame_locked(stream_, std::move(pending_[submitted_].frame))) {
                return;
            }
            ++submitted_;
        }
    }

    /** Fail a request after it has left the FIFO and before invoking application code. */
    static void complete_error(pending_rpc& pending) {
        ptr<resp_msg> result;
        auto error = cs_new<rpc_exception>("MsQuic peer connection closed", pending.request);
        pending.complete(result, error);
    }

    /** Close the peer only if the expired request remains outstanding. */
    void expire(uint64_t sequence) {
        std::unique_lock<std::mutex> hold(gate_);
        const auto waiting = std::find_if(pending_.begin(), pending_.end(),
                                         [sequence](const pending_rpc& request) {
                                             return request.sequence == sequence;
                                         });
        if (waiting == pending_.end()) {
            return;
        }
        shutdown_locked();
        if (connection_) {
            return;
        }
        // DNS has not opened a connection to receive a shutdown completion.
        auto failed = std::move(pending_);
        pending_.clear();
        hold.unlock();
        for (auto& work : failed) {
            complete_error(work);
        }
    }

    /** Retire the front request and publish its response outside the send lock. */
    void receive_response(buffer& frame) {
        pending_rpc work;
        {
            std::lock_guard<std::mutex> hold(gate_);
            if (!submitted_) {
                throw std::runtime_error("MsQuic response has no matching request");
            }
            work = std::move(pending_.front());
            pending_.pop_front();
            --submitted_;
        }
        ptr<resp_msg> result;
        try {
            result = raft_rpc_wire::decode_response(frame, *work.request, engine_->options_);
        } catch (...) {
            complete_error(work);
            throw;
        }
        ptr<rpc_exception> error;
        work.complete(result, error);
        std::lock_guard<std::mutex> hold(gate_);
        send_ready_locked();
    }

    /** Validate response hooks and retire the ranges covered by each acknowledgement. */
    void receive_replication_ack(buffer& frame, uint64_t sequence, received_progress& progress) {
        ptr<req_msg> request;
        if (engine_->options_.read_resp_meta_) {
            std::lock_guard<std::mutex> hold(gate_);
            if (replication_refused_) {
                return;
            }
            if (sequence != replication_acknowledged_ + 1 || replication_pending_.empty()) {
                throw std::runtime_error("MsQuic metadata response has no matching request");
            }
            request = replication_pending_.front().metadata_request;
        }
        req_msg format(0, append_entries_request, 0, 0, 0, 0, 0);
        auto response = raft_rpc_wire::decode_response(frame, request ? *request : format, engine_->options_);
        bool first_accepted = false;
        {
            std::lock_guard<std::mutex> hold(gate_);
            if (replication_refused_) {
                return;
            }
            const auto completed = sequence - replication_acknowledged_;
            if (!completed || completed > replication_pending_.size() ||
                (replication_mode_ == replication_mode::metadata && completed != 1) ||
                response->get_type() != append_entries_response ||
                response->get_src() != replication_destination_ || response->get_dst() != replication_source_) {
                throw std::runtime_error("Invalid MsQuic replication acknowledgement");
            }
            auto count = completed;
            if (response->get_accepted()) {
                if (response->get_term() != replication_term_ ||
                    response->get_next_idx() != replication_pending_[completed - 1].next_index) {
                    throw std::runtime_error("MsQuic acknowledgement does not match the sent log range");
                }
                if (!replication_acknowledged_) {
                    replication_streams_used.fetch_add(1, std::memory_order_relaxed);
                    first_accepted = true;
                }
            } else {
                // The follower stops at the first rejected append. Repair on the ordered RPC stream.
                replication_refused_ = true;
                count = replication_pending_.size();
                progress.streaming = false;
            }
            for (uint64_t entry = 0; entry < count; ++entry) {
                auto& range = replication_pending_.front();
                progress.bytes += range.bytes;
                progress.streaming = progress.streaming && range.streaming;
                replication_pending_.pop_front();
            }
            replication_acknowledged_ = sequence;
        }
        if (first_accepted) {
            const auto& l_ = engine_->log_;
            p_in("MsQuic append stream accepted by peer %d (response metadata %s)",
                 response->get_src(), replication_mode_ == replication_mode::metadata ? "preserved" : "absent");
        }
        progress.response = std::move(response);
    }

    /** Publish the existing Raft session notification together with the peer's source identity. */
    void notify_session(cb_func::Type type) {
        cb_func::ConnectionArgs args(session_, remote_, remote_port_, source_id_, from_leader_);
        cb_func::Param params(inbound_->get_id(), inbound_->get_leader(), -1, &args);
        inbound_->invoke_callback(type, &params);
    }

    /** Apply a decoded frame and maintain the connection's Raft peer notifications. */
    ptr<resp_msg> apply_request(req_msg& request) {
        if (source_id_ == -1) {
            source_id_ = request.get_src();
            notify_session(cb_func::ConnectionOpened);
        }
        if (from_leader_ && source_id_ != inbound_->get_leader()) {
            from_leader_ = false;
        }
        const auto type = request.get_type();
        if (!from_leader_ && (type == msg_type::append_entries_request || type == msg_type::sync_log_request ||
                              type == msg_type::join_cluster_request || type == msg_type::leave_cluster_request ||
                              type == msg_type::install_snapshot_request || type == msg_type::priority_change_request ||
                              type == msg_type::custom_notification_request)) {
            from_leader_ = true;
            notify_session(cb_func::NewSessionFromLeader);
        }
        auto response = process_req(inbound_.get(), request);
        if (!response) {
            throw std::runtime_error("Raft server did not return a response");
        }
        return response;
    }

    /** Apply an RPC and preserve response order across asynchronous forwarding. */
    void receive_request(buffer& frame, HQUIC stream) {
        auto request = raft_rpc_wire::decode_request(frame, engine_->options_);
        auto response = apply_request(*request);
        if (!response->has_async_cb()) {
            if (response->has_cb()) {
                response = response->call_cb(response);
            }
            send_response(*request, *response, false);
            return;
        }

        waiting_for_response_ = true;
        api()->StreamReceiveSetEnabled(stream, FALSE);
        auto command = response->call_async_cb();
        auto self = shared_from_this();
        // Retain the accepted channel and message until the deferred command owns a reply.
        command->when_ready([self, request, response](cmd_result<ptr<buffer>, ptr<std::exception>>& result,
                                                       ptr<std::exception>&) {
            try {
                response->set_ctx(result.get());
                self->send_response(*request, *response, true);
            } catch (...) {
                self->shutdown();
            }
            result.reset();
        });
    }

    /** Send the current index watermark on the append stream after Raft has accepted the batch. */
    void send_replication_ack(req_msg& request, resp_msg& response) {
        auto frame = raft_rpc_wire::encode_response(request, response, engine_->options_);
        std::lock_guard<std::mutex> hold(gate_);
        send_frame_locked(replication_stream_, std::move(frame), replication_received_);
    }

    /** Apply the accumulated batch and remember its cumulative or metadata-preserving acknowledgement. */
    void apply_replication_batch(received_append& batch, ptr<req_msg>& latest_request,
                                 ptr<resp_msg>& latest_response) {
        auto request = std::move(batch.request);
        auto response = apply_request(*request);
        if (response->has_cb() || response->has_async_cb()) {
            throw std::runtime_error("Unexpected forwarding callback on the MsQuic append stream");
        }
        if (!response->get_accepted() && latest_response) {
            send_replication_ack(*latest_request, *latest_response);
            latest_request.reset();
            latest_response.reset();
        }
        replication_received_ += batch.frames;
        if (!response->get_accepted()) {
            replication_receive_stopped_ = true;
            send_replication_ack(*request, *response);
            return;
        }
        if (replication_mode_ == replication_mode::metadata) {
            // Response hooks can consume request-specific state, including on empty responses.
            send_replication_ack(*request, *response);
            return;
        }
        latest_request = std::move(request);
        latest_response = std::move(response);
    }

    /** Combine adjacent appends until a protocol boundary or the end of this receive event. */
    void receive_replication_request(const byte* frame, size_t frame_size, received_append& batch,
                                     ptr<req_msg>& latest_request, ptr<resp_msg>& latest_response) {
        if (replication_receive_stopped_) {
            return;
        }
        auto request = raft_rpc_wire::decode_request(frame, frame_size, engine_->options_);
        if (request->get_type() != append_entries_request ||
            (source_id_ != -1 && request->get_src() != source_id_)) {
            throw std::runtime_error("Unexpected request on the MsQuic append stream");
        }
        const bool combine = engine_->options_.quic_combine_append_frames_ &&
                             replication_mode_ == replication_mode::cumulative &&
                             !engine_->options_.read_req_meta_;
        if (combine && batch.request && batch.extend(*request)) {
            return;
        }
        if (batch.request) {
            apply_replication_batch(batch, latest_request, latest_response);
            if (replication_receive_stopped_) {
                return;
            }
        }
        batch.start(std::move(request), combine);
        if (!combine) {
            apply_replication_batch(batch, latest_request, latest_response);
        }
    }

    /** Send on the current stream, then allow more receives if forwarding suspended the stream. */
    void send_response(req_msg& request, resp_msg& response, bool resume_receives) {
        auto frame = raft_rpc_wire::encode_response(request, response, engine_->options_);
        std::lock_guard<std::mutex> hold(gate_);
        if (send_frame_locked(stream_, std::move(frame)) && resume_receives) {
            waiting_for_response_ = false;
            api()->StreamReceiveSetEnabled(stream_, TRUE);
        }
    }

    /** Assemble split and coalesced QUIC receives while consuming the byte stream in order. */
    void receive(HQUIC stream, QUIC_STREAM_EVENT& event, bool replication = false) {
        auto& cursor = replication ? replication_receive_ : receive_;
        const auto header = inbound_ ? raft_rpc_wire::request_header_size : raft_rpc_wire::response_header_size;
        const size_t prefix = replication && !inbound_ ? replication_prefix_size : 0;
        ptr<req_msg> latest_request;
        ptr<resp_msg> latest_response;
        received_append batch;
        received_progress progress;
        uint64_t consumed = 0;
        for (uint32_t i = 0; i < event.RECEIVE.BufferCount && (replication || !waiting_for_response_); ++i) {
            const auto& input = event.RECEIVE.Buffers[i];
            size_t offset = 0;
            while (offset < input.Length && (replication || !waiting_for_response_)) {
                if (replication && inbound_ && !cursor.frame && !cursor.size && input.Length - offset >= header) {
                    const auto* frame = input.Buffer + offset;
                    const auto size = checked_receive_size(frame, header);
                    if (size <= input.Length - offset) {
                        // Decode directly while MsQuic still owns the contiguous frame bytes.
                        receive_replication_request(frame, size, batch, latest_request, latest_response);
                        offset += size;
                        consumed += size;
                        continue;
                    }
                    cursor.frame = buffer::alloc(size);
                    std::memcpy(cursor.frame->data_begin(), frame, header);
                    cursor.size = header;
                    offset += header;
                    consumed += header;
                }
                if (!cursor.frame) {
                    const auto copied = append(input, offset, cursor.size, cursor.header.data(), header + prefix);
                    consumed += copied;
                    if (cursor.size < header + prefix) {
                        continue;
                    }
                    allocate_frame(cursor, header, prefix);
                }
                consumed += append(input, offset, cursor.size, cursor.frame->data_begin(), cursor.frame->size());
                if (cursor.size < cursor.frame->size()) {
                    continue;
                }
                auto frame = std::move(cursor.frame);
                cursor.size = 0;
                if (replication && inbound_) {
                    receive_replication_request(frame->data_begin(), frame->size(), batch,
                                                latest_request, latest_response);
                } else if (replication) {
                    receive_replication_ack(*frame, cursor.sequence, progress);
                } else if (inbound_) {
                    receive_request(*frame, stream);
                } else {
                    receive_response(*frame);
                }
            }
        }
        if (batch.request) {
            apply_replication_batch(batch, latest_request, latest_response);
        }
        if (latest_response) {
            send_replication_ack(*latest_request, *latest_response);
        }
        if (progress.response) {
            if (auto destination = replication_peer_.lock()) {
                destination->handle_quic_append_progress(destination, replication_rpc_id_, progress.bytes,
                                                          progress.streaming, progress.response, replication_completion_);
            }
        }
        event.RECEIVE.TotalBufferLength = consumed;
    }

    /** Advance input and frame cursors by the bytes that fit in the current receive segment. */
    static size_t append(const QUIC_BUFFER& input, size_t& offset, size_t& size,
                         byte* destination, size_t capacity) {
        const auto count = std::min(input.Length - offset, capacity - size);
        if (count) {
            std::memcpy(destination + size, input.Buffer + offset, count);
            offset += count;
            size += count;
        }
        return count;
    }

    /** Check the fixed header and report corrupted requests with no owned payload. */
    size_t checked_receive_size(const byte* header, size_t header_size) const {
        try {
            return raft_rpc_wire::frame_size(header, bool(inbound_));
        } catch (const std::exception&) {
            if (inbound_ && engine_->options_.corrupted_msg_handler_) {
                auto bad_header = buffer::alloc(header_size);
                std::memcpy(bad_header->data_begin(), header, header_size);
                engine_->options_.corrupted_msg_handler_(bad_header, nullptr);
            }
            throw;
        }
    }

    /** Allocate storage when the frame is split and preserve an optional acknowledgement prefix. */
    void allocate_frame(receive_cursor& cursor, size_t header_size, size_t prefix) {
        const auto* header = cursor.header.data() + prefix;
        cursor.frame = buffer::alloc(checked_receive_size(header, header_size));
        std::memcpy(cursor.frame->data_begin(), header, header_size);
        cursor.size = header_size;
        cursor.sequence = 0;
        for (size_t index = 0; index < prefix; ++index) {
            cursor.sequence |= static_cast<uint64_t>(cursor.header[index]) << (8 * index);
        }
    }

    /** Close a connection's callback context after detaching state, then report outstanding errors. */
    void retire_connection(HQUIC connection) {
        std::deque<pending_rpc> failed;
        rpc_handler replication_failure;
        {
            std::lock_guard<std::mutex> hold(gate_);
            unavailable_ = true;
            connection_ = nullptr;
            submitted_ = 0;
            failed.swap(pending_);
            if (!replication_refused_) {
                replication_failure = std::move(replication_completion_);
            }
            replication_pending_.clear();
        }
        api()->ConnectionClose(connection);
        if (inbound_ && source_id_ != -1) {
            notify_session(cb_func::ConnectionClosed);
        }
        if (replication_failure) {
            if (auto destination = replication_peer_.lock()) {
                ptr<resp_msg> no_progress;
                destination->handle_quic_append_progress(destination, replication_rpc_id_, 0,
                                                          false, no_progress, replication_failure);
            }
        }
        for (auto& work : failed) {
            complete_error(work);
        }
    }

    /** Attach negotiated streams and release connection ownership at shutdown completion. */
    static QUIC_STATUS QUIC_API connection_event(HQUIC connection, void* context, QUIC_CONNECTION_EVENT* event) {
        auto* owner = static_cast<ptr<quic_channel>*>(context);
        auto self = *owner;
        try {
            if (event->Type == QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED) {
                std::lock_guard<std::mutex> hold(self->gate_);
                if (!self->inbound_ ||
                    (event->PEER_STREAM_STARTED.Flags & QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL)) {
                    self->shutdown_locked();
                    self->api()->StreamClose(event->PEER_STREAM_STARTED.Stream);
                } else if (!self->stream_) {
                    self->stream_ = event->PEER_STREAM_STARTED.Stream;
                    auto stream_owner = new ptr<quic_channel>(self);
                    self->api()->SetCallbackHandler(self->stream_, reinterpret_cast<void*>(stream_event), stream_owner);
                } else if (self->replication_mode_ != replication_mode::rpc && !self->replication_stream_) {
                    self->replication_stream_ = event->PEER_STREAM_STARTED.Stream;
                    auto stream_owner = new ptr<quic_channel>(self);
                    self->api()->SetCallbackHandler(self->replication_stream_,
                                                    reinterpret_cast<void*>(replication_event), stream_owner);
                } else {
                    self->shutdown_locked();
                    self->api()->StreamClose(event->PEER_STREAM_STARTED.Stream);
                }
            } else if (event->Type == QUIC_CONNECTION_EVENT_CONNECTED) {
                if (!self->inbound_) {
                    self->replication_mode_ = negotiated_replication(event->CONNECTED.NegotiatedAlpn,
                                                                     event->CONNECTED.NegotiatedAlpnLength);
                }
            } else if (event->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE) {
                delete owner;
                self->retire_connection(connection);
            } else if (event->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT) {
                if (!self->unavailable_.exchange(true)) {
                    const auto& l_ = self->engine_->log_;
                    p_wn("MsQuic transport closed: status=%u code=%llu",
                         static_cast<unsigned>(event->SHUTDOWN_INITIATED_BY_TRANSPORT.Status),
                         static_cast<unsigned long long>(event->SHUTDOWN_INITIATED_BY_TRANSPORT.ErrorCode));
                }
            } else if (event->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER) {
                self->unavailable_ = true;
            }
        } catch (...) {
            self->shutdown();
        }
        return QUIC_STATUS_SUCCESS;
    }

    /** Run the stream receiver and reclaim all owned send buffers before closing its handle. */
    static QUIC_STATUS QUIC_API stream_event(HQUIC stream, void* context, QUIC_STREAM_EVENT* event) {
        return handle_stream_event(stream, context, event, false);
    }

    /** Deliver append frames or watermarks on the negotiated replication stream. */
    static QUIC_STATUS QUIC_API replication_event(HQUIC stream, void* context, QUIC_STREAM_EVENT* event) {
        return handle_stream_event(stream, context, event, true);
    }

    /** Share buffer and handle ownership rules while routing receives to independent parsers. */
    static QUIC_STATUS handle_stream_event(HQUIC stream, void* context,
                                           QUIC_STREAM_EVENT* event, bool replication) {
        auto* owner = static_cast<ptr<quic_channel>*>(context);
        auto self = *owner;
        try {
            switch (event->Type) {
            case QUIC_STREAM_EVENT_RECEIVE:
                self->receive(stream, *event, replication);
                break;
            case QUIC_STREAM_EVENT_SEND_COMPLETE:
                delete static_cast<quic_send*>(event->SEND_COMPLETE.ClientContext);
                break;
            case QUIC_STREAM_EVENT_PEER_SEND_SHUTDOWN:
            case QUIC_STREAM_EVENT_PEER_SEND_ABORTED:
            case QUIC_STREAM_EVENT_PEER_RECEIVE_ABORTED:
                self->shutdown();
                break;
            case QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE: {
                std::lock_guard<std::mutex> hold(self->gate_);
                if (replication) {
                    self->replication_stream_ = nullptr;
                } else {
                    self->stream_ = nullptr;
                }
                self->shutdown_locked();
                self->api()->StreamClose(stream);
                delete owner;
                break;
            }
            default:
                break;
            }
        } catch (...) {
            self->shutdown();
        }
        return QUIC_STATUS_SUCCESS;
    }

    /** Retains the registration and its immutable configuration. */
    const ptr<quic_rpc_engine> engine_;
    /** Server handler retained for an inbound connection, empty for a client. */
    const ptr<msg_handler> inbound_;
    /** Stable ID for application session notifications. */
    const uint64_t session_;
    /** Serializes send, timeout, and shutdown operations from external threads. */
    std::mutex gate_;
    /** Changed under gate_ except before publication of an accepted channel. */
    HQUIC connection_ = nullptr;
    /** Changed under gate_ and never used by external threads after close. */
    HQUIC stream_ = nullptr;
    /** Second stream handle, owned by its shutdown callback and protected by gate_. */
    HQUIC replication_stream_ = nullptr;
    /** Published when TLS negotiates the stream and its response framing semantics. */
    std::atomic<replication_mode> replication_mode_{replication_mode::rpc};
    /** Once true, appends are repaired through RPC for the rest of this connection. */
    bool replication_refused_ = false;
    /** Inbound parser stops applying frames after a conflict until the leader repairs via RPC. */
    bool replication_receive_stopped_ = false;
    /** The follower's cumulative frame count, owned by its MsQuic connection worker. */
    uint64_t replication_received_ = 0;
    /** Highest frame number retired on the leader, protected by gate_. */
    uint64_t replication_acknowledged_ = 0;
    /** Explicit flow credit and expected indices for submitted, unacknowledged frames. */
    std::deque<replication_progress> replication_pending_;
    /** Peer whose Raft window is advanced, retained weakly across connection shutdown. */
    std::weak_ptr<peer> replication_peer_;
    /** Generation ID of the peer RPC client that opened the append stream. */
    uint64_t replication_rpc_id_ = 0;
    /** Leader term fixed at the first append; a new term starts a fresh connection. */
    uint64_t replication_term_ = 0;
    /** Raft identity of the sender, validated when an acknowledgement arrives. */
    int32_t replication_source_ = 0;
    /** Raft identity of the follower, validated when an acknowledgement arrives. */
    int32_t replication_destination_ = 0;
    /** One completion target shared by cumulative acknowledgements on this stream. */
    rpc_handler replication_completion_;
    /** Latched at transport failure or explicit shutdown. */
    std::atomic<bool> unavailable_{false};
    /** The ASIO setup task owns the channel until it has an endpoint. Guarded by gate_. */
    bool resolving_ = false;
    /** Suppresses new receives while an async response remains outstanding. */
    std::atomic<bool> waiting_for_response_{false};
    /** Outstanding requests in on-wire order, guarded by gate_. */
    std::deque<pending_rpc> pending_;
    /** Number of leading FIFO entries submitted to MsQuic, guarded by gate_. */
    size_t submitted_ = 0;
    /** Next per-connection deadline token, guarded by gate_. */
    uint64_t next_request_ = 1;
    /** Parsing progress for the RPC stream, owned by the MsQuic connection worker. */
    receive_cursor receive_;
    /** Parsing progress for the append stream, owned by the same worker. */
    receive_cursor replication_receive_;
    /** Remote address text from the listener callback. */
    std::string remote_;
    /** Remote port for session notifications. */
    uint16_t remote_port_ = 0;
    /** First request's source ID, used in listener callbacks. */
    int32_t source_id_ = -1;
    /** Leader classification for Raft session callbacks, owned by the connection worker. */
    bool from_leader_ = false;
};

/** Implement the existing peer client interface with one lazily opened QUIC channel. */
class quic_peer final : public rpc_client {
public:
    /** Retain endpoint identity and a channel that can outlive the peer during shutdown. */
    quic_peer(ptr<quic_rpc_engine> engine, std::string host, uint16_t port, uint64_t id)
        : channel_(cs_new<quic_channel>(std::move(engine))), host_(std::move(host)), port_(port), id_(id) {}

    /** Abandon the channel while any active callbacks still retain internal state. */
    ~quic_peer() override { channel_->shutdown(); }

    /** Queue a Raft RPC or report that its channel has already failed. */
    void send(ptr<req_msg>& request, rpc_handler& complete, uint64_t timeout) override {
        channel_->send(host_, port_, request, complete, timeout);
    }

    /** Return the caller-assigned identity for peer replacement checks. */
    uint64_t get_id() const override { return id_; }

    /** Report whether callers need to create a new peer. */
    bool is_abandoned() const override { return channel_->abandoned(); }

    /** Attempt append stream admission before the peer falls back to RPC. */
    bool send_replication(const ptr<peer>& destination, ptr<req_msg>& request,
                          const rpc_handler& completion, size_t bytes, bool streaming) {
        return channel_->send_replication(destination, id_, request, completion, bytes, streaming);
    }

private:
    /** Owns the peer-facing connection for this client. */
    const ptr<quic_channel> channel_;
    /** DNS name or numerical address used for routing. */
    const std::string host_;
    /** Server's configured UDP port. */
    const uint16_t port_;
    /** Service-assigned RPC client ID. */
    const uint64_t id_;
};

/** Accept new MsQuic peer connections for a Raft server. */
class quic_listener final : public rpc_listener {
public:
    /** Retain the engine and bind port until listen supplies the server handler. */
    quic_listener(ptr<quic_rpc_engine> engine, uint16_t port) : engine_(std::move(engine)), port_(port) {}

    /** Release the listener and initiate closure of its accepted channels. */
    ~quic_listener() override { shutdown(); }

    /** Bind before returning a listener to the application. The caller holds the engine admission gate. */
    void bind() {
        const auto api = engine_->api_;
        require_quic(api->ListenerOpen(engine_->registration_, listener_event, this, &listener_), "ListenerOpen");
        QUIC_ADDR address = {};
        QuicAddrSetFamily(&address, QUIC_ADDRESS_FAMILY_UNSPEC);
        QuicAddrSetPort(&address, port_);
        const auto status = api->ListenerStart(listener_, engine_->protocols(), engine_->protocol_count(), &address);
        if (QUIC_FAILED(status)) {
            api->ListenerClose(listener_);
            listener_ = nullptr;
            require_quic(status, "ListenerStart");
        }
    }

    /** Publish the server handler and allow incoming connections to be accepted. */
    void listen(ptr<msg_handler>& handler) override {
        std::lock_guard<std::mutex> hold(gate_);
        if (listener_) {
            std::atomic_store(&handler_, handler);
        }
    }

    /** Stop accepting and join listener callbacks while retaining existing sessions. */
    void stop() override {
        std::lock_guard<std::mutex> hold(gate_);
        if (listener_) {
            engine_->api_->ListenerClose(listener_);
            listener_ = nullptr;
            std::atomic_store(&handler_, ptr<msg_handler>{});
        }
    }

    /** Stop acceptance and close only the connections owned by this listener. */
    void shutdown() override {
        stop();
        std::vector<std::weak_ptr<quic_channel>> channels;
        {
            std::lock_guard<std::mutex> hold(channel_gate_);
            channels.swap(channels_);
        }
        for (auto& weak : channels) {
            if (auto channel = weak.lock()) {
                channel->shutdown();
            }
        }
    }

private:
    /** Accept a connection and install the listener's immutable handler on its channel. */
    static QUIC_STATUS QUIC_API listener_event(HQUIC, void* context, QUIC_LISTENER_EVENT* event) {
        if (event->Type != QUIC_LISTENER_EVENT_NEW_CONNECTION) {
            return QUIC_STATUS_SUCCESS;
        }
        auto* listener = static_cast<quic_listener*>(context);
        try {
            auto handler = std::atomic_load(&listener->handler_);
            if (!handler) {
                return QUIC_STATUS_CONNECTION_REFUSED;
            }
            auto channel = cs_new<quic_channel>(listener->engine_, std::move(handler));
            {
                std::lock_guard<std::mutex> hold(listener->channel_gate_);
                auto& channels = listener->channels_;
                // Amortize cleanup while preventing the index from growing with closed peers.
                if (channels.size() == channels.capacity()) {
                    channels.erase(std::remove_if(channels.begin(), channels.end(),
                                                  [](const std::weak_ptr<quic_channel>& entry) { return entry.expired(); }),
                                   channels.end());
                }
                channels.push_back(channel);
            }
            return channel->accept(*event->NEW_CONNECTION.Info, event->NEW_CONNECTION.Connection);
        } catch (...) {
            return QUIC_STATUS_INTERNAL_ERROR;
        }
    }

    /** Holds the API and listener TLS configuration. */
    const ptr<quic_rpc_engine> engine_;
    /** UDP bind port supplied by the caller. */
    const uint16_t port_;
    /** Serializes listener start and close from application threads. */
    std::mutex gate_;
    /** Owned until stop waits for every listener callback. */
    HQUIC listener_ = nullptr;
    /** Access atomically so ListenerClose can wait without taking a callback's lock. */
    ptr<msg_handler> handler_;
    /** Protects the accepted channel index against listener shutdown. */
    std::mutex channel_gate_;
    /** Weak entries let established connections retire independently of the listener. */
    std::vector<std::weak_ptr<quic_channel>> channels_;
};

}

bool try_quic_replication(rpc_client& client, const ptr<peer>& destination,
                          ptr<req_msg>& request, const rpc_handler& completion,
                          size_t payload_bytes, bool streaming) {
    auto* transport = dynamic_cast<quic_peer*>(&client);
    return transport && transport->send_replication(destination, request, completion, payload_bytes, streaming);
}

uint64_t quic_replication_streams_used() {
    return replication_streams_used.load(std::memory_order_relaxed);
}

void quic_rpc_engine::stop() {
    std::vector<std::weak_ptr<quic_listener>> listeners;
    {
        std::lock_guard<std::mutex> admit(admission_);
        if (stopping_) {
            return;
        }
        stopping_ = true;
        listeners.swap(listeners_);
    }
    for (auto& listener : listeners) {
        if (auto current = listener.lock()) {
            current->stop();
        }
    }
    api_->RegistrationShutdown(registration_, QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT, 0);
    close_registration();
}

quic_rpc_transport::quic_rpc_transport(const asio_service_options& options, deadline_scheduler schedule_timeout,
                                       endpoint_resolver resolve_endpoint, ptr<logger> logger)
    : engine_(cs_new<quic_rpc_engine>(options, std::move(schedule_timeout), std::move(resolve_endpoint),
                                    std::move(logger))) {}

quic_rpc_transport::~quic_rpc_transport() { stop(); }

ptr<rpc_client> quic_rpc_transport::create_client(const std::string& host, uint16_t port, uint64_t id) {
    return cs_new<quic_peer>(engine_, host, port, id);
}

ptr<rpc_listener> quic_rpc_transport::create_listener(uint16_t port) {
    auto listener = cs_new<quic_listener>(engine_, port);
    std::lock_guard<std::mutex> admit(engine_->admission_);
    if (engine_->stopping_) {
        return nullptr;
    }
    listener->bind();
    engine_->listeners_.push_back(listener);
    return listener;
}

void quic_rpc_transport::stop() { engine_->stop(); }

}
