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
#include "buffer.hxx"
#include "req_msg.hxx"
#include "resp_msg.hxx"

namespace nuraft {
namespace raft_rpc_wire {

/** Number of bytes preceding a request payload in the existing Raft wire format. */
constexpr size_t request_header_size = 54;
/** Number of bytes preceding a response payload in the existing Raft wire format. */
constexpr size_t response_header_size = 39;

/** Validate the complete fixed header and return the number of bytes required for the whole frame. */
size_t frame_size(const byte* header, bool request);

/** Encode a request, including optional metadata, entry timestamps, and checksum flags. */
ptr<buffer> encode_request(req_msg& request, const asio_service_options& options);

/** Decode a complete request, reporting corrupt content through the configured hook. */
ptr<req_msg> decode_request(buffer& frame, const asio_service_options& options);

/** Decode a complete borrowed frame. The resulting log entries own their payloads. */
ptr<req_msg> decode_request(const byte* frame, size_t size, const asio_service_options& options);

/** Encode the response context, metadata, batch hint and result code after a fixed header. */
ptr<buffer> encode_response(req_msg& request, resp_msg& response, const asio_service_options& options);

/** Decode the next response on a peer stream and apply its per-request metadata verifier. */
ptr<resp_msg> decode_response(buffer& frame, req_msg& request, const asio_service_options& options);

}
}
