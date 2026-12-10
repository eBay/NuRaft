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

#include "raft_rpc_wire.hxx"

#include "buffer_serializer.hxx"
#include "crc32.hxx"

#include <cstring>
#include <stdexcept>

namespace nuraft {
namespace raft_rpc_wire {
namespace {

/** Largest payload accepted by the current ASIO request reader. */
constexpr size_t maximum_payload = 0x40000000;
/** Size of the flags and checksum trailer in both fixed headers. */
constexpr size_t trailer_size = sizeof(uint64_t);
/** Existing wire bits shared by the TCP and QUIC peer protocols. */
enum RpcFlags : uint32_t {
    include_meta = 0x01,   ///< The payload starts with length-prefixed application metadata.
    include_hint = 0x02,   ///< Response contains a versioned batch size hint.
    log_timestamp = 0x04,  ///< Request log entries carry their original timestamps.
    entire_crc = 0x08,     ///< The request checksum covers the header and payload.
    entry_crc = 0x10,      ///< Request entries carry their payload checksums when available.
    result_code = 0x20,    ///< Response payload ends with a command result code.
    mark_down = 0x40       ///< The request or response marks a voter down.
};

/** Adapt request identity and response ownership to the existing application callback signature. */
asio_service_meta_cb_params metadata_args(req_msg& request, resp_msg* response = nullptr) {
    return {request.get_type(), request.get_src(), request.get_dst(), request.get_term(),
            request.get_last_log_term(), request.get_last_log_idx(), request.get_commit_idx(), &request, response};
}

/** Accumulate a variable wire field without exceeding the transport's payload bound. */
void add_size(size_t& size, size_t amount) {
    if (amount > maximum_payload - size) {
        throw std::length_error("Raft RPC payload exceeds the frame bound");
    }
    size += amount;
}

/** Count length-prefixed metadata only when it is present. */
size_t metadata_size(const std::string& metadata) {
    size_t size = metadata.empty() ? 0 : sizeof(uint32_t);
    add_size(size, metadata.size());
    return size;
}

/** Calculate the existing header-only CRC or extend it across the payload. */
uint32_t checksum(buffer& frame, size_t header_size, bool with_payload) {
    uint32_t crc = crc32_8(frame.data_begin(), header_size - trailer_size, 0);
    if (with_payload) {
        crc = crc32_8(frame.data_begin() + header_size, frame.size() - header_size, crc);
    }
    return crc;
}

/** Write checksum after all bytes covered by the header flags have been serialized. */
void write_trailer(buffer& frame, size_t header_size, uint32_t flags) {
    buffer_serializer trailer(frame);
    trailer.pos(header_size - trailer_size);
    trailer.put_u64((static_cast<uint64_t>(flags) << 32) | checksum(frame, header_size, flags & entire_crc));
}

/** Decode a little-endian word from a validated fixed-header location. */
uint32_t read_word(const byte* bytes) {
    return uint32_t(bytes[0]) | (uint32_t(bytes[1]) << 8) |
           (uint32_t(bytes[2]) << 16) | (uint32_t(bytes[3]) << 24);
}

/** Parse little-endian fields from borrowed receive bytes without constructing an intermediate buffer. */
class request_reader {
public:
    /** Borrow the frame for the duration of synchronous decoding. */
    request_reader(const byte* frame, size_t size) : current_(frame), remaining_(size) {}

    /** Advance only when the requested field is fully contained in the frame. */
    const byte* take(size_t size) {
        if (size > remaining_) {
            throw std::runtime_error("Truncated Raft request");
        }
        const auto* start = current_;
        current_ += size;
        remaining_ -= size;
        return start;
    }

    /** Read an unsigned little-endian integer without depending on host alignment or byte order. */
    template<typename Number>
    Number number() {
        const auto* bytes = take(sizeof(Number));
        Number value = 0;
        for (size_t index = 0; index < sizeof(Number); ++index) {
            value |= static_cast<Number>(bytes[index]) << (index * 8);
        }
        return value;
    }

    /** Return the number of undecoded bytes remaining in this frame. */
    size_t remaining() const { return remaining_; }

private:
    /** Borrowed pointer to the next field, valid until the enclosing receive returns. */
    const byte* current_;
    /** Bytes left until the known frame boundary. */
    size_t remaining_;
};

/** Validate message extent and checksum before reading variable-width fields. */
uint32_t read_trailer(const byte* frame, size_t size, bool request) {
    const auto header_size = request ? request_header_size : response_header_size;
    if (size < header_size || frame_size(frame, request) != size) {
        throw std::runtime_error("Raft RPC frame length disagrees with its header");
    }
    const auto* trailer = frame + header_size - trailer_size;
    const auto flags = read_word(trailer + sizeof(uint32_t));
    if (request && (flags & entire_crc)) {
        const auto crc = crc32_8(frame, header_size - trailer_size, 0);
        if (read_word(trailer) != crc32_8(frame + header_size, size - header_size, crc)) {
            throw std::runtime_error("Raft RPC checksum mismatch");
        }
    }
    return flags;
}

/** Recreate the legacy corruption hook arguments from the complete request frame. */
void report_corruption(const byte* frame, size_t size, const asio_service_options& options) {
    if (!options.corrupted_msg_handler_ || size < request_header_size) {
        return;
    }
    auto header = buffer::alloc(request_header_size);
    std::memcpy(header->data_begin(), frame, request_header_size);
    ptr<buffer> payload;
    if (size > request_header_size) {
        payload = buffer::alloc(size - request_header_size);
        std::memcpy(payload->data_begin(), frame + request_header_size, payload->size());
    }
    options.corrupted_msg_handler_(header, payload);
}

/** A client or membership command carries its explicit completion code in the response. */
bool carries_result(const req_msg& request) {
    const auto type = request.get_type();
    return type == msg_type::client_request || type == msg_type::add_server_request ||
           type == msg_type::remove_server_request;
}

}

size_t frame_size(const byte* header, bool request) {
    const auto header_size = request ? request_header_size : response_header_size;
    if (header[0] != (request ? 0 : 1) || !is_valid_msg(static_cast<msg_type>(header[1]))) {
        throw std::runtime_error("Invalid Raft RPC marker or message type");
    }
    const auto* trailer = header + header_size - trailer_size;
    const auto flags = read_word(trailer + sizeof(uint32_t));
    if ((!request || !(flags & entire_crc)) && read_word(trailer) != crc32_8(header, header_size - trailer_size, 0)) {
        throw std::runtime_error("Raft RPC header checksum mismatch");
    }
    const auto size = read_word(trailer - sizeof(int32_t));
    if (size > maximum_payload) {
        throw std::length_error("Invalid Raft RPC payload size");
    }
    return header_size + static_cast<size_t>(size);
}

ptr<buffer> encode_request(req_msg& request, const asio_service_options& options) {
    const auto metadata = options.write_req_meta_ ? options.write_req_meta_(metadata_args(request)) : std::string{};
    uint32_t flags = metadata.empty() ? 0 : include_meta;
    flags |= options.replicate_log_timestamp_ ? log_timestamp : 0;
    flags |= options.crc_on_payload_ ? entry_crc : 0;
    flags |= options.crc_on_entire_message_ ? entire_crc : 0;
    if (request.get_extra_flags() & req_msg::EXCLUDED_FROM_THE_QUORUM) {
        flags |= mark_down;
    }

    const size_t entry_header = 13 + (flags & log_timestamp ? 8 : 0) + (flags & entry_crc ? 5 : 0);
    size_t payload_size = metadata_size(metadata);
    for (const auto& entry : request.log_entries()) {
        add_size(payload_size, entry_header);
        add_size(payload_size, entry->get_buf().size());
    }

    auto frame = buffer::alloc(request_header_size + payload_size);
    buffer_serializer out(frame);
    out.put_u8(0);
    out.put_u8(request.get_type());
    out.put_i32(request.get_src());
    out.put_i32(request.get_dst());
    out.put_u64(request.get_term());
    out.put_u64(request.get_last_log_term());
    out.put_u64(request.get_last_log_idx());
    out.put_u64(request.get_commit_idx());
    out.put_i32(static_cast<int32_t>(payload_size));
    out.pos(request_header_size);
    if (!metadata.empty()) {
        out.put_str(metadata);
    }
    for (const auto& entry : request.log_entries()) {
        out.put_u64(entry->get_term());
        out.put_u8(entry->get_val_type());
        if (flags & log_timestamp) {
            out.put_u64(entry->get_timestamp());
        }
        if (flags & entry_crc) {
            out.put_u8(entry->has_crc32());
            out.put_u32(entry->get_crc32());
        }
        auto& data = entry->get_buf();
        out.put_i32(static_cast<int32_t>(data.size()));
        out.put_raw(data.data_begin(), data.size());
    }
    write_trailer(*frame, request_header_size, flags);
    return frame;
}

ptr<req_msg> decode_request(buffer& frame, const asio_service_options& options) {
    return decode_request(frame.data_begin(), frame.size(), options);
}

ptr<req_msg> decode_request(const byte* frame, size_t frame_size, const asio_service_options& options) {
    ptr<req_msg> request;
    std::string metadata;
    try {
        const auto flags = read_trailer(frame, frame_size, true);
        request_reader in(frame + 1, frame_size - 1);
        const auto type = static_cast<msg_type>(in.number<uint8_t>());
        const auto source = static_cast<int32_t>(in.number<uint32_t>());
        const auto destination = static_cast<int32_t>(in.number<uint32_t>());
        const auto term = in.number<uint64_t>();
        const auto log_term = in.number<uint64_t>();
        const auto log_index = in.number<uint64_t>();
        const auto commit_index = in.number<uint64_t>();
        request = cs_new<req_msg>(term, type, source, destination, log_term, log_index, commit_index);
        if (flags & mark_down) {
            request->set_extra_flags(request->get_extra_flags() | req_msg::EXCLUDED_FROM_THE_QUORUM);
        }
        request_reader payload(frame + request_header_size, frame_size - request_header_size);
        if (flags & include_meta) {
            const auto length = payload.number<uint32_t>();
            metadata.assign(reinterpret_cast<const char*>(payload.take(length)), length);
        }
        while (payload.remaining()) {
            const auto entry_term = payload.number<uint64_t>();
            const auto entry_type = static_cast<log_val_type>(payload.number<uint8_t>());
            const auto timestamp = flags & log_timestamp ? payload.number<uint64_t>() : 0;
            const bool has_crc = flags & entry_crc ? payload.number<uint8_t>() != 0 : false;
            const auto crc = flags & entry_crc ? payload.number<uint32_t>() : 0;
            const auto size = payload.number<uint32_t>();
            const auto* data = payload.take(size);
            if (has_crc && crc32_8(data, size, 0) != crc) {
                throw std::runtime_error("Raft log entry checksum mismatch");
            }
            auto entry = buffer::alloc(size);
            std::memcpy(entry->data_begin(), data, size);
            request->log_entries().push_back(cs_new<log_entry>(entry_term, entry, entry_type, timestamp, has_crc, crc, false));
        }
    } catch (const std::runtime_error&) {
        report_corruption(frame, frame_size, options);
        throw;
    }
    if (options.read_req_meta_ && (!metadata.empty() || options.invoke_req_cb_on_empty_meta_) &&
        !options.read_req_meta_(metadata_args(*request), metadata)) {
        throw std::runtime_error("Raft request metadata rejected");
    }
    return request;
}

ptr<buffer> encode_response(req_msg& request, resp_msg& response, const asio_service_options& options) {
    const auto metadata = options.write_resp_meta_ ? options.write_resp_meta_(metadata_args(request, &response))
                                                  : std::string{};
    const auto hint = response.get_next_batch_size_hint_in_bytes();
    const auto context = response.get_ctx();
    const bool with_code = carries_result(request);
    uint32_t flags = metadata.empty() ? 0 : include_meta;
    flags |= hint ? include_hint : 0;
    flags |= with_code ? result_code : 0;
    flags |= (response.get_extra_flags() & resp_msg::SELF_MARK_DOWN) ? mark_down : 0;

    size_t payload_size = metadata_size(metadata);
    add_size(payload_size, hint ? sizeof(uint16_t) * 2 + sizeof(int64_t) : 0);
    add_size(payload_size, context ? context->size() : 0);
    add_size(payload_size, with_code ? sizeof(int32_t) : 0);
    auto frame = buffer::alloc(response_header_size + payload_size);
    buffer_serializer out(frame);
    out.put_u8(1);
    out.put_u8(response.get_type());
    out.put_i32(response.get_src());
    out.put_i32(response.get_dst());
    out.put_u64(response.get_term());
    out.put_u64(response.get_next_idx());
    out.put_u8(response.get_accepted());
    out.put_i32(static_cast<int32_t>(payload_size));
    out.pos(response_header_size);
    if (!metadata.empty()) {
        out.put_str(metadata);
    }
    if (hint) {
        out.put_u16(0);
        out.put_u16(sizeof(int64_t));
        out.put_i64(hint);
    }
    if (context) {
        out.put_raw(context->data_begin(), context->size());
    }
    if (with_code) {
        out.put_i32(response.get_result_code());
    }
    write_trailer(*frame, response_header_size, flags);
    return frame;
}

ptr<resp_msg> decode_response(buffer& frame, req_msg& request, const asio_service_options& options) {
    const auto flags = read_trailer(frame.data_begin(), frame.size(), false);
    buffer_serializer in(frame);
    in.pos(1);
    const auto type = static_cast<msg_type>(in.get_u8());
    const auto source = in.get_i32();
    const auto destination = in.get_i32();
    const auto term = in.get_u64();
    const auto next_index = in.get_u64();
    const bool accepted = in.get_u8() == 1;
    auto response = cs_new<resp_msg>(term, type, source, destination, next_index, accepted);
    if (flags & mark_down) {
        response->set_extra_flags(response->get_extra_flags() | resp_msg::SELF_MARK_DOWN);
    }

    in.pos(response_header_size);
    const auto metadata = flags & include_meta ? in.get_str() : std::string{};
    if (options.read_resp_meta_ && (!metadata.empty() || options.invoke_resp_cb_on_empty_meta_) &&
        !options.read_resp_meta_(metadata_args(request, response.get()), metadata)) {
        throw std::runtime_error("Raft response metadata rejected");
    }
    if (flags & include_hint) {
        in.get_u16(); // A version precedes the signed size hint.
        const auto hint_size = in.get_u16();
        if (hint_size < sizeof(int64_t)) {
            throw std::runtime_error("Invalid Raft response hint length");
        }
        response->set_next_batch_size_hint_in_bytes(in.get_i64());
        in.get_raw(hint_size - sizeof(int64_t));
    }
    const size_t code_size = flags & result_code ? sizeof(int32_t) : 0;
    if (frame.size() - in.pos() < code_size) {
        throw std::runtime_error("Missing Raft response result code");
    }
    const auto context_size = frame.size() - in.pos() - code_size;
    if (context_size) {
        auto context = buffer::alloc(context_size);
        in.get_buffer(context);
        response->set_ctx(context);
    }
    if (code_size) {
        response->set_result_code(static_cast<cmd_result_code>(in.get_i32()));
    }
    return response;
}

}
}
