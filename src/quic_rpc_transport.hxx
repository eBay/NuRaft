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

#pragma once

#include "asio_service_options.hxx"
#include "rpc_cli_factory.hxx"
#include "rpc_listener.hxx"

namespace nuraft {

class peer;
class logger;

/**
 * Send an AppendEntries message over a negotiated replication stream.
 * Returns false when the caller should use RPC. An admitted send counts the
 * peer's in-flight bytes before the stream can deliver its cumulative response.
 */
bool try_quic_replication(rpc_client& client, const ptr<peer>& destination,
                          ptr<req_msg>& request, const rpc_handler& completion,
                          size_t payload_bytes, bool streaming);

/** Return the process-wide count of append streams that have returned an accepted acknowledgement. */
uint64_t quic_replication_streams_used();

class quic_rpc_engine;

/** Supplies the transport portion of asio_service and borrows its existing deadline scheduler. */
class quic_rpc_transport {
public:
    /** Enqueue a one-shot timeout that is canceled by scheduler shutdown. */
    using deadline_scheduler = std::function<void(uint64_t, std::function<void()>)>;

    /** Deliver a numerical destination address, or an empty string on resolution failure. */
    using address_result = std::function<void(std::string)>;
    /** Resolve a peer hostname asynchronously; completion must never run inside submission. */
    using endpoint_resolver = std::function<void(const std::string&, address_result)>;

    /** Open one MsQuic registration with separate client and server TLS configurations. */
    quic_rpc_transport(const asio_service_options& options, deadline_scheduler schedule_timeout,
                       endpoint_resolver resolve_endpoint, ptr<logger> logger);
    /** Stop the registration and wait for listeners, connections, and stream callbacks. */
    ~quic_rpc_transport();

    /** Create a lazy peer connection using the existing endpoint's host and port. */
    ptr<rpc_client> create_client(const std::string& host, uint16_t port, uint64_t id);
    /** Bind a UDP listener when the Raft owner starts accepting requests. */
    ptr<rpc_listener> create_listener(uint16_t port);
    /** Stop new admission and join all MsQuic callbacks before returning. */
    void stop();

private:
    /** Retains the registration until shutdown has drained all child handles. */
    ptr<quic_rpc_engine> engine_;
};

}
