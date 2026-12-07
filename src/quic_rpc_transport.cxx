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

#include "raft_rpc_wire.hxx"
#include "raft_server_handler.hxx"
#include "rpc_exception.hxx"

#define QUIC_API_ENABLE_PREVIEW_FEATURES
#include <msquic.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace nuraft {
namespace {

/** Protocol identifier fixes the framing and single ordered bidi stream contract. */
char peer_protocol[] = "nuraft-rpc/1";
/** MsQuic copies this advertised application protocol when opening a configuration. */
const QUIC_BUFFER alpn = {sizeof(peer_protocol) - 1, reinterpret_cast<uint8_t*>(peer_protocol)};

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
    /** Set up a descriptor backed by a retained NuRaft frame. */
    explicit quic_send(ptr<buffer> frame)
        : frame_(std::move(frame))
        , descriptor_{static_cast<uint32_t>(frame_->size()), frame_->data_begin()} {}

    /** Owns the stable bytes given to MsQuic. */
    ptr<buffer> frame_;
    /** Borrowed by MsQuic for the lifetime of the asynchronous send. */
    QUIC_BUFFER descriptor_;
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
    quic_rpc_engine(const asio_service_options& options, quic_rpc_transport::deadline_scheduler schedule)
        : options_(options), schedule_timeout_(std::move(schedule)) {
        require_quic(MsQuicOpen2(&api_), "MsQuicOpen2");
        try {
            {
                std::lock_guard<std::mutex> hold(execution_gate);
                configure_execution(*api_, options_.thread_pool_size_);
                const QUIC_REGISTRATION_CONFIG profile = {"nuraft", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
                require_quic(api_->RegistrationOpen(&profile, &registration_), "RegistrationOpen");
            }
            QUIC_SETTINGS settings = {};
            settings.IsSet.PeerBidiStreamCount = TRUE;
            settings.PeerBidiStreamCount = 1;
            require_quic(api_->ConfigurationOpen(registration_, &alpn, 1, &settings, sizeof(settings),
                                                  nullptr, &server_), "ConfigurationOpen(server)");
            require_quic(api_->ConfigurationOpen(registration_, &alpn, 1, nullptr, 0,
                                                  nullptr, &client_), "ConfigurationOpen(client)");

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
        connection_ = connection;
        auto context = std::unique_ptr<ptr<quic_channel>>(new ptr<quic_channel>(shared_from_this()));
        api()->SetCallbackHandler(connection, reinterpret_cast<void*>(connection_event), context.get());
        const auto status = api()->ConnectionSetConfiguration(connection, engine_->server_);
        if (QUIC_SUCCEEDED(status)) {
            context.release();
        }
        return status;
    }

    /** Retain the request, send eligible FIFO work, and arm a timeout outside the channel lock. */
    void send(const std::string& host, uint16_t port, ptr<req_msg>& request, rpc_handler& complete, uint64_t timeout) {
        auto frame = raft_rpc_wire::encode_request(*request, engine_->options_);
        uint64_t sequence = 0;
        bool rejected = false;
        {
            std::lock_guard<std::mutex> hold(gate_);
            rejected = unavailable_ || (!connection_ && !connect_locked(host, port));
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

    /** Initialize the outgoing connection and its ordered stream. Caller holds gate_. */
    bool connect_locked(const std::string& host, uint16_t port) {
        std::lock_guard<std::mutex> admit(engine_->admission_);
        if (engine_->stopping_) {
            unavailable_ = true;
            return false;
        }
        auto connection_context = std::unique_ptr<ptr<quic_channel>>(new ptr<quic_channel>(shared_from_this()));
        if (QUIC_FAILED(api()->ConnectionOpen(engine_->registration_, connection_event,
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
        const auto status = api()->ConnectionStart(connection_, engine_->client_, QUIC_ADDRESS_FAMILY_UNSPEC, host.c_str(), port);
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

    /** Submit one encoded frame. Caller holds gate_ so StreamClose cannot race with StreamSend. */
    bool send_frame_locked(ptr<buffer> frame) {
        if (!stream_ || unavailable_) {
            return false;
        }
        std::unique_ptr<quic_send> packet(new quic_send(std::move(frame)));
        // Transfer ownership before StreamSend, which can retire a copy on another worker.
        auto* context = packet.release();
        if (QUIC_FAILED(api()->StreamSend(stream_, &context->descriptor_, 1, QUIC_SEND_FLAG_NONE, context))) {
            delete context;
            shutdown_locked();
            return false;
        }
        return true;
    }

    /** Maintain the transport FIFO, sending at most one outstanding RPC when streaming is disabled. */
    void send_ready_locked() {
        while (submitted_ < pending_.size() && (engine_->options_.streaming_mode_ || submitted_ == 0)) {
            if (!send_frame_locked(std::move(pending_[submitted_].frame))) {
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
        std::lock_guard<std::mutex> hold(gate_);
        const auto waiting = std::find_if(pending_.begin(), pending_.end(),
                                         [sequence](const pending_rpc& request) { return request.sequence == sequence; });
        if (waiting != pending_.end()) {
            shutdown_locked();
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

    /** Publish the existing Raft session notification together with the peer's source identity. */
    void notify_session(cb_func::Type type) {
        cb_func::ConnectionArgs args(session_, remote_, remote_port_, source_id_, from_leader_);
        cb_func::Param params(inbound_->get_id(), inbound_->get_leader(), -1, &args);
        inbound_->invoke_callback(type, &params);
    }

    /** Apply a decoded inbound frame and preserve response order across asynchronous forwarding. */
    void receive_request(buffer& frame, HQUIC stream) {
        auto request = raft_rpc_wire::decode_request(frame, engine_->options_);
        if (source_id_ == -1) {
            source_id_ = request->get_src();
            notify_session(cb_func::ConnectionOpened);
        }
        if (from_leader_ && source_id_ != inbound_->get_leader()) {
            from_leader_ = false;
        }
        const auto type = request->get_type();
        if (!from_leader_ && (type == msg_type::append_entries_request || type == msg_type::sync_log_request ||
                              type == msg_type::join_cluster_request || type == msg_type::leave_cluster_request ||
                              type == msg_type::install_snapshot_request || type == msg_type::priority_change_request ||
                              type == msg_type::custom_notification_request)) {
            from_leader_ = true;
            notify_session(cb_func::NewSessionFromLeader);
        }
        auto response = process_req(inbound_.get(), *request);
        if (!response) {
            throw std::runtime_error("Raft server did not return a response");
        }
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

    /** Send on the current stream, then allow more receives if forwarding suspended the stream. */
    void send_response(req_msg& request, resp_msg& response, bool resume_receives) {
        auto frame = raft_rpc_wire::encode_response(request, response, engine_->options_);
        std::lock_guard<std::mutex> hold(gate_);
        if (send_frame_locked(std::move(frame)) && resume_receives) {
            waiting_for_response_ = false;
            api()->StreamReceiveSetEnabled(stream_, TRUE);
        }
    }

    /** Assemble split and coalesced QUIC receives while consuming the byte stream in order. */
    void receive(HQUIC stream, QUIC_STREAM_EVENT& event) {
        const auto header = inbound_ ? raft_rpc_wire::request_header_size : raft_rpc_wire::response_header_size;
        uint64_t consumed = 0;
        for (uint32_t i = 0; i < event.RECEIVE.BufferCount && !waiting_for_response_; ++i) {
            const auto& input = event.RECEIVE.Buffers[i];
            size_t offset = 0;
            while (offset < input.Length && !waiting_for_response_) {
                if (!receive_frame_) {
                    const auto copied = append(input, offset, header_storage_.data(), header);
                    consumed += copied;
                    if (receive_size_ < header) {
                        continue;
                    }
                    receive_frame_ = allocate_frame(header);
                }
                consumed += append(input, offset, receive_frame_->data_begin(), receive_frame_->size());
                if (receive_size_ < receive_frame_->size()) {
                    continue;
                }
                auto frame = std::move(receive_frame_);
                receive_size_ = 0;
                if (inbound_) {
                    receive_request(*frame, stream);
                } else {
                    receive_response(*frame);
                }
            }
        }
        event.RECEIVE.TotalBufferLength = consumed;
    }

    /** Advance input and frame cursors by the bytes that fit in the current receive segment. */
    size_t append(const QUIC_BUFFER& input, size_t& offset, byte* destination, size_t capacity) {
        const auto count = std::min(input.Length - offset, capacity - receive_size_);
        if (count) {
            std::memcpy(destination + receive_size_, input.Buffer + offset, count);
            offset += count;
            receive_size_ += count;
        }
        return count;
    }

    /** Check the fixed header before allocating a frame and report corrupted requests with no payload. */
    ptr<buffer> allocate_frame(size_t header_size) {
        size_t full_size;
        try {
            full_size = raft_rpc_wire::frame_size(header_storage_.data(), bool(inbound_));
        } catch (const std::exception&) {
            if (inbound_ && engine_->options_.corrupted_msg_handler_) {
                auto bad_header = buffer::alloc(header_size);
                std::memcpy(bad_header->data_begin(), header_storage_.data(), header_size);
                engine_->options_.corrupted_msg_handler_(bad_header, nullptr);
            }
            throw;
        }
        auto frame = buffer::alloc(full_size);
        std::memcpy(frame->data_begin(), header_storage_.data(), header_size);
        return frame;
    }

    /** Close a connection's callback context after detaching state, then report outstanding errors. */
    void retire_connection(HQUIC connection) {
        std::deque<pending_rpc> failed;
        {
            std::lock_guard<std::mutex> hold(gate_);
            unavailable_ = true;
            connection_ = nullptr;
            submitted_ = 0;
            failed.swap(pending_);
        }
        api()->ConnectionClose(connection);
        if (inbound_ && source_id_ != -1) {
            notify_session(cb_func::ConnectionClosed);
        }
        for (auto& work : failed) {
            complete_error(work);
        }
    }

    /** Configure the only accepted stream and release connection ownership on shutdown completion. */
    static QUIC_STATUS QUIC_API connection_event(HQUIC connection, void* context, QUIC_CONNECTION_EVENT* event) {
        auto* owner = static_cast<ptr<quic_channel>*>(context);
        auto self = *owner;
        try {
            if (event->Type == QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED) {
                std::lock_guard<std::mutex> hold(self->gate_);
                if (!self->inbound_ || self->stream_ ||
                    (event->PEER_STREAM_STARTED.Flags & QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL)) {
                    self->shutdown_locked();
                    self->api()->StreamClose(event->PEER_STREAM_STARTED.Stream);
                } else {
                    self->stream_ = event->PEER_STREAM_STARTED.Stream;
                    auto stream_owner = new ptr<quic_channel>(self);
                    self->api()->SetCallbackHandler(self->stream_, reinterpret_cast<void*>(stream_event), stream_owner);
                }
            } else if (event->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE) {
                delete owner;
                self->retire_connection(connection);
            } else if (event->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT ||
                       event->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER) {
                self->unavailable_ = true;
            }
        } catch (...) {
            self->shutdown();
        }
        return QUIC_STATUS_SUCCESS;
    }

    /** Run the stream receiver and reclaim all owned send buffers before closing its handle. */
    static QUIC_STATUS QUIC_API stream_event(HQUIC stream, void* context, QUIC_STREAM_EVENT* event) {
        auto* owner = static_cast<ptr<quic_channel>*>(context);
        auto self = *owner;
        try {
            switch (event->Type) {
            case QUIC_STREAM_EVENT_RECEIVE:
                self->receive(stream, *event);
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
                self->stream_ = nullptr;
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
    /** Latched at transport failure or explicit shutdown. */
    std::atomic<bool> unavailable_{false};
    /** Suppresses new receives while an async response remains outstanding. */
    std::atomic<bool> waiting_for_response_{false};
    /** Outstanding requests in on-wire order, guarded by gate_. */
    std::deque<pending_rpc> pending_;
    /** Number of leading FIFO entries submitted to MsQuic, guarded by gate_. */
    size_t submitted_ = 0;
    /** Next per-connection deadline token, guarded by gate_. */
    uint64_t next_request_ = 1;
    /** Receives are serialized by MsQuic for this connection. */
    ptr<buffer> receive_frame_;
    /** Fixed header staging avoids a separate allocation on each inbound RPC. */
    std::array<byte, raft_rpc_wire::request_header_size> header_storage_;
    /** Number of received bytes in receive_frame_. */
    size_t receive_size_ = 0;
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

private:
    /** Owns the peer-facing connection for this client. */
    const ptr<quic_channel> channel_;
    /** DNS name or numerical address passed to MsQuic and TLS validation. */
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
        const auto status = api->ListenerStart(listener_, &alpn, 1, &address);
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

quic_rpc_transport::quic_rpc_transport(const asio_service_options& options, deadline_scheduler schedule_timeout)
    : engine_(cs_new<quic_rpc_engine>(options, std::move(schedule_timeout))) {}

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
