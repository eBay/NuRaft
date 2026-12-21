Streaming Mode
==============

Motivation
----------
In Raft, a leader waits for confirmation that the previous message has been successfully acknowledged before sending a new message to a follower. Consequently, there is always one message in-flight for each follower. This approach ensures Raft's core principle of preventing any gaps in the sequence of log index numbers.

Having one message at a time simplifies the implementation but sacrifices the amortized latency of appending a stream of logs. The diagram below illustrates the problem, assuming that the network round-trip time (RTT) is 10 ms and the time taken to append log entries to a local log store is 100 microseconds.

```
                leader                  follower
                |                       |
        log 1 ->|_______ log 1          |
    (after 5 ms)|   ^   \_______        |
        log 2 ->|   |           \______>|
    (after 3 ms)| 10.1 ms               | append log 1 (100 us)
        log 3 ->|   |            _______|
                |   v    _______/       |
     commit 1 <-|<______/               |
                |_______ log 2 + 3      |
                |   ^   \_______        |
                |   |           \______>|
                | 10.1 ms               | append log 2 + 3 (100 us)
                |   |            _______|
                |   v    _______/       |
 commit 2 + 3 <-|<______/               |
                |                       |
```

Once the append of log1 is requested, it is immediately sent to the follower. The follower appends the log to its local log store, and returns the acknowledgement back to the leader, and finally the leader commits log1. Overall, committing log1 takes 10.1 ms: 10 ms for network round trip, and 0.1 ms for appending the log into the follower’s log store.

Let's consider a scenario where there are additional requests for log2 and log3. The request for log2 is made 5 ms subsequent to log1, and the request for log3 follows 3 ms after log2. They cannot be immediately replicated, as the message for log1 is still in-flight. After completing the replication of log1, the leader groups together log2 and log3, replicating them simultaneously in a combined message. This combined replication process also requires 10.1 ms.

However, due to the wait time before replication, the operational latency for log2 and log3 is extended. From the viewpoint of the requests, the replication of log2 has a total duration of 15.2 ms, which includes a 5.1 ms wait, a 10 ms network round trip, and 0.1 ms to append the log. In a similar fashion, the replication time for log3 totals 12.2 ms.

Consequently, this "one-message-at-a-time" policy results in an increase in tail latency beyond the inherent network latency. Our objective is to minimize this waiting period to ensure that the overall latency approaches the actual network latency.


Streamed Replication
--------------------
Our proposed solution involves allowing the leader to send messages in a streaming fashion, without the need to wait for acknowledgments from the previous message. However, we are committed to maintaining the core principles of the Raft algorithm, ensuring the continuity of log entries without permitting any gaps. To achieve this, the logic on the follower's side (i.e., the receiver) will remain as it is. All followers will continue to verify that the log entries they receive are sequential. For any discontinuity, the followers will reject the message in the same manner that the original Raft protocol does.

To enable streaming mode, ensure `streaming_mode_` in [`asio_service_options`](../include/libnuraft/asio_service_options.hxx) is set to `true`. Additionally, there are two parameters for operating in streaming mode, in [`raft_params`](../include/libnuraft/raft_params.hxx).

* `max_log_gap_in_stream_`: If set to a non-zero value combined with `streaming_mode_` being set to `true`, streaming mode is enabled and `append_entries` requests are dispatched instantly without awaiting the response from the prior request. The count of logs in-flight will be capped by this value, allowing it to function as a throttling mechanism, in conjunction with `max_bytes_in_flight_in_stream_` below.

* `max_bytes_in_flight_in_stream_`: If non-zero, the volume of data in-flight will be restricted to this specified byte limit. This limitation is effective only in streaming mode.


If a replica goes offline, streaming to that replica will be disabled to avoid wasting resources. The streaming will be reactivated once the replica comes back online.

Dedicated MsQuic append stream
-----------------------------

Build with Conan `transport=msquic-native-streaming` to negotiate a second
bidirectional stream for the Raft append pipeline. Both peers need file-based
TLS and the existing Raft streaming settings. The `msquic-rpc` build supports
RPC pipelining on the original stream. In a native-streaming build, set
`asio_service_options::quic_native_replication_ = false` to opt out per service.
Peers without native streaming negotiate the existing RPC protocol. With response metadata callbacks,
the append stream carries a response with the original request identity for each
callback. The receiver can retire multiple finished appends when the responses
arrive in the same receive event.

The leader probes the follower's log prefix on the RPC stream and sends later
appends on the dedicated stream. The follower applies each batch through the
existing Raft log matching and durability path. It acknowledges the newest
accepted index from each receive event and includes the cumulative frame number
so that the leader can release all covered transport credit. Raft still determines
the commit index from the voter quorum. Elections, snapshots and other control
messages continue to use the RPC stream. A rejected batch returns to RPC repair.
A term change or broken connection starts with a fresh prefix probe.

The two streams share a QUIC connection and its processing thread. The follower
can still wait for its local Raft log to become durable before returning a
successful append response. The native pipeline reduces work associated with
tracking RPC completions. Batching remains important on fast links because
each append still pays for decoding, log-store work, and an acknowledgement.
Applications can attach stateful request metadata, so the transport selects the
append route before invoking that hook and releases the channel lock while the
hook runs.

When replicas use a shared TLS certificate, set
`asio_service_options::quic_tls_server_name_` to the expected certificate name.
The Raft endpoint still selects the destination and port. A separate routing
hostname is resolved asynchronously at connection setup. Address setup runs
outside the Raft workers and channel locks because the MsQuic connection
parameter call can wait on a worker. MsQuic verifies both the configured name
and the certificate chain. If the option is empty, the Raft endpoint provides
the expected certificate name or IP address.

`raft_params::min_streaming_batch_entries_` lets an active pipeline combine
small batches while a follower already has data in flight. The idle path sends
immediately, and the final acknowledgement triggers pending writes even if they
form a smaller batch. Zero preserves eager pipelining. Use the existing log-gap
and byte thresholds to limit outstanding work per follower.

`quic_combine_append_frames_` can process contiguous application-only frames
that arrived together as one follower append batch. This path checks the
prefix index and term before combining requests. It preserves frame-by-frame
processing when the peer requires response metadata or has a request verifier.
`quic_send_buffering_` lets MsQuic copy outbound frames by default. When disabled,
the transport retains the frame until MsQuic returns it after acknowledgement.

For `raft_bench`, the native-streaming build offers the second stream by
default with Raft streaming enabled. Set `NURAFT_BENCH_NATIVE_STREAM=0` to
compare RPC on the same build and `NURAFT_BENCH_MIN_STREAM_BATCH` to change the
minimum batch size.
`NURAFT_BENCH_TLS_SERVER_NAME` sets the certificate name independently from
the voter endpoints. The benchmark requires committed membership before writes.
`NURAFT_BENCH_COMBINE_APPEND_FRAMES=1` combines follower batches and
`NURAFT_BENCH_QUIC_SEND_BUFFERING=0` selects unbuffered sends. Set
`NURAFT_BENCH_REPLICATION_STATS=1` to record batch sizes and response counts.
The benchmark reports how many outbound append streams received a valid
acknowledgement so that comparisons can verify the negotiated transport.

