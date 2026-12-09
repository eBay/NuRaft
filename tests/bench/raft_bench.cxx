/************************************************************************
Copyright 2017-2019 eBay Inc.
Author/Developer(s): Jung-Sang Ahn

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

#include "raft_functional_common.hxx"

#include "nuraft.hxx"

#ifdef NURAFT_USE_MSQUIC
#include "quic_rpc_transport.hxx"
#endif

#include "latency_collector.h"
#include "test_common.h"

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <stdexcept>

#ifndef _WIN32
#include <sys/resource.h>
#endif

using namespace nuraft;
using namespace raft_functional_common;

namespace raft_bench {

LatencyCollector global_lat;

using raft_result = cmd_result< ptr<buffer> >;

class dummy_sm : public state_machine {
public:
    dummy_sm() : last_commit_idx_(0) {}
    ~dummy_sm() {}

    ptr<buffer> commit(const ulong log_idx, buffer& data) {
        ptr<buffer> ret = buffer::alloc(sizeof(ulong));
        ret->put(log_idx);
        ret->pos(0);
        last_commit_idx_ = log_idx;
        return ret;
    }

    ptr<buffer> pre_commit(const ulong log_idx, buffer& data) {
        return nullptr;
    }

    void rollback(const ulong log_idx, buffer& data) { }
    void save_snapshot_data(snapshot& s, const ulong offset, buffer& data) { }
    void save_logical_snp_obj(snapshot& s,
                              ulong& obj_id,
                              buffer& data,
                              bool is_first_obj,
                              bool is_last_obj)
    {
        obj_id++;
    }
    bool apply_snapshot(snapshot& s) {
        return true;
    }
    int read_snapshot_data(snapshot& s, const ulong offset, buffer& data) {
        return 0;
    }

    int read_logical_snp_obj(snapshot& s,
                             void*& user_snp_ctx,
                             ulong obj_id,
                             ptr<buffer>& data_out,
                             bool& is_last_obj)
    {
        is_last_obj = true;
        data_out = buffer::alloc(sizeof(ulong));
        data_out->put(obj_id);
        data_out->pos(0);
        return 0;
    }

    void free_user_snp_ctx(void*& user_snp_ctx) { }

    ptr<snapshot> last_snapshot() {
        std::lock_guard<std::mutex> ll(last_snapshot_lock_);
        return last_snapshot_;
    }

    ulong last_commit_index() {
        return last_commit_idx_;
    }

    void create_snapshot(snapshot& s,
                         async_result<bool>::handler_type& when_done)
    {
        {   std::lock_guard<std::mutex> ll(last_snapshot_lock_);
            // NOTE: We only handle logical snapshot.
            ptr<buffer> snp_buf = s.serialize();
            last_snapshot_ = snapshot::deserialize(*snp_buf);
        }
        ptr<std::exception> except(nullptr);
        bool ret = true;
        when_done(ret, except);
    }

private:
    ptr<snapshot> last_snapshot_;
    std::mutex last_snapshot_lock_;
    uint64_t last_commit_idx_;
};

struct bench_config {
    bench_config(size_t _srv_id = 1,
                 const std::string& _my_endpoint = "tcp://localhost:25000",
                 size_t _duration = 30,
                 size_t _iops = 5,
                 size_t _num_threads = 1,
                 size_t _payload_size = 128)
        : srv_id_(_srv_id)
        , my_endpoint_(_my_endpoint)
        , duration_(_duration)
        , iops_(_iops)
        , num_threads_(_num_threads)
        , payload_size_(_payload_size)
        {}

    size_t srv_id_;
    std::string my_endpoint_;
    size_t duration_;
    size_t iops_;
    size_t num_threads_;
    size_t payload_size_;
    std::vector<std::string> endpoints_;
};

/** Count replication work on the leader when a diagnostic run enables callbacks. */
struct replication_counts {
    /** Observe append requests and responses without taking the Raft or peer locks. */
    CbReturnCode observe(cb_func::Type type, cb_func::Param* param) {
        if (type == cb_func::SentAppendEntriesReq) {
            auto& request = *static_cast<req_msg*>(param->ctx);
            if (request.get_type() == msg_type::append_entries_request) {
                const size_t entries = request.log_entries().size();
                if (entries) {
                    data_batches.fetch_add(1, std::memory_order_relaxed);
                    log_entries.fetch_add(entries, std::memory_order_relaxed);
                } else {
                    empty_batches.fetch_add(1, std::memory_order_relaxed);
                }
            }
        } else if (type == cb_func::ReceivedAppendEntriesResp) {
            responses.fetch_add(1, std::memory_order_relaxed);
        }
        return CbReturnCode::Ok;
    }

    /** Clear bootstrap traffic before starting the benchmark clients. */
    void reset() {
        data_batches.store(0, std::memory_order_relaxed);
        log_entries.store(0, std::memory_order_relaxed);
        empty_batches.store(0, std::memory_order_relaxed);
        responses.store(0, std::memory_order_relaxed);
    }

    /** Print the counters after the benchmark clients have returned. */
    void report() const {
        _msg("benchmark replication: data_batches=%" PRIu64 " log_entries=%" PRIu64
             " empty_batches=%" PRIu64 " responses=%" PRIu64 "\n",
             data_batches.load(std::memory_order_relaxed), log_entries.load(std::memory_order_relaxed),
             empty_batches.load(std::memory_order_relaxed), responses.load(std::memory_order_relaxed));
    }

    /** Nonempty requests submitted across all peers. */
    std::atomic<uint64_t> data_batches{0};
    /** Log entries submitted across all peers, including repeats. */
    std::atomic<uint64_t> log_entries{0};
    /** Append requests that only carry heartbeat or commit progress. */
    std::atomic<uint64_t> empty_batches{0};
    /** Append responses delivered to Raft, including empty and declined responses. */
    std::atomic<uint64_t> responses{0};
};

struct server_stuff {
    server_stuff()
        : server_id_(1)
        , addr_("localhost")
        , port_(25000)
        {}

    dummy_sm* get_sm() {
        return static_cast<dummy_sm*>(sm_.get());
    }

    int server_id_;
    std::string addr_;
    int port_;

    // Endpoint: `tcp://<addr>:<port>`.
    std::string endpoint_;

    // Logger.
    ptr<logger_wrapper> log_wrap_;
    ptr<logger> raft_logger_;

    // State machine.
    ptr<state_machine> sm_;
    // State manager.
    ptr<state_mgr> smgr_;

    // ASIO things.
    ptr<asio_service> asio_svc_;
    ptr<rpc_listener> asio_listener_;

    // Raft server instance.
    ptr<raft_server> raft_instance_;

    /** Diagnostic counters retained by the server and its registered callback. */
    ptr<replication_counts> replication_;
};

/** Read an optional decimal benchmark setting, rejecting overflow and invalid values. */
uint64_t read_bench_setting(const char* name, uint64_t fallback, uint64_t maximum) {
    const char* value = std::getenv(name);
    if (!value) {
        return fallback;
    }
    if (*value < '0' || *value > '9') {
        throw std::invalid_argument(name);
    }
    char* end = nullptr;
    errno = 0;
    const auto parsed = std::strtoull(value, &end, 10);
    if (errno == ERANGE || *end || parsed > maximum) {
        throw std::invalid_argument(name);
    }
    return parsed;
}

/** Configure the same transport scheduling, Raft streaming limits, and TLS files on every voter. */
void configure_bench_transport(asio_service::options& options, raft_params& params) {
    options.thread_pool_size_ = read_bench_setting("NURAFT_BENCH_NETWORK_WORKERS", 32,
                                                   std::numeric_limits<uint32_t>::max());
    params.max_append_size_ = read_bench_setting("NURAFT_BENCH_MAX_APPEND_SIZE", params.max_append_size_,
                                                 std::numeric_limits<int32_t>::max());
    if (!params.max_append_size_) {
        throw std::invalid_argument("NURAFT_BENCH_MAX_APPEND_SIZE must be positive");
    }
    params.max_log_gap_in_stream_ = read_bench_setting("NURAFT_BENCH_STREAM_GAP", 0,
                                                      std::numeric_limits<int32_t>::max());
    params.max_bytes_in_flight_in_stream_ = read_bench_setting("NURAFT_BENCH_STREAM_BYTES", 0,
                                                              std::numeric_limits<int64_t>::max());
    params.min_streaming_batch_entries_ = read_bench_setting("NURAFT_BENCH_MIN_STREAM_BATCH", 0,
                                                              std::numeric_limits<uint32_t>::max());
    params.use_bg_thread_for_urgent_commit_ = read_bench_setting("NURAFT_BENCH_BACKGROUND_APPENDS", 1, 1) != 0;
    options.streaming_mode_ = params.max_log_gap_in_stream_ > 0;
#if NURAFT_MSQUIC_NATIVE_STREAMING
    options.quic_native_replication_ = read_bench_setting(
        "NURAFT_BENCH_NATIVE_STREAM", options.quic_native_replication_, 1) != 0;
#else
    if (read_bench_setting("NURAFT_BENCH_NATIVE_STREAM", 0, 1) != 0) {
        throw std::invalid_argument("NURAFT_BENCH_NATIVE_STREAM requires a native-streaming build");
    }
    options.quic_native_replication_ = false;
#endif
    options.quic_send_buffering_ = read_bench_setting("NURAFT_BENCH_QUIC_SEND_BUFFERING", 1, 1) != 0;
    options.quic_combine_append_frames_ = read_bench_setting("NURAFT_BENCH_COMBINE_APPEND_FRAMES", 0, 1) != 0;
    const auto metadata_bytes = read_bench_setting("NURAFT_BENCH_REQUEST_METADATA_BYTES", 0, 64 * 1024);
    if (metadata_bytes) {
        const std::string request_metadata(metadata_bytes, 'm');
        /** Include a fixed metadata payload without time spent in an application authenticator. */
        options.write_req_meta_ = [request_metadata](const asio_service::meta_cb_params&) { return request_metadata; };
        /** Require the complete request metadata after decoding on the peer. */
        options.read_req_meta_ = [request_metadata](const asio_service::meta_cb_params&, const std::string& data) {
            return data == request_metadata;
        };
    }
    if (std::getenv("NURAFT_BENCH_EMPTY_RESPONSE_METADATA")) {
        /** Exercise response metadata dispatch with the empty steady-state payload. */
        options.write_resp_meta_ = [](const asio_service::meta_cb_params&) { return std::string{}; };
        /** Accept the empty metadata callback used to exercise the metadata wire profile. */
        options.read_resp_meta_ = [](const asio_service::meta_cb_params&, const std::string& metadata) {
            return metadata.empty();
        };
        options.invoke_resp_cb_on_empty_meta_ = true;
    }

    const char* certificate = std::getenv("NURAFT_BENCH_TLS_CERT");
    const char* key = std::getenv("NURAFT_BENCH_TLS_KEY");
    const char* ca = std::getenv("NURAFT_BENCH_TLS_CA");
    if (certificate || key || ca) {
        if (!certificate || !*certificate || !key || !*key || !ca || !*ca) {
            throw std::invalid_argument("Set NURAFT_BENCH_TLS_CERT, NURAFT_BENCH_TLS_KEY and NURAFT_BENCH_TLS_CA");
        }
        options.enable_ssl_ = true;
        options.server_cert_file_ = certificate;
        options.server_key_file_ = key;
        options.root_cert_file_ = ca;
        // Use the same certificate identity for all voters when their routing names differ.
        if (const char* name = std::getenv("NURAFT_BENCH_TLS_SERVER_NAME")) {
            options.quic_tls_server_name_ = name;
        }
    }
}

int init_raft(server_stuff& stuff) {
    // Create logger for this server.
    std::string log_file_name = "./srv" +
                                std::to_string( stuff.server_id_ ) +
                                ".log";
    stuff.log_wrap_ = cs_new<logger_wrapper>( log_file_name, 4 );
    stuff.raft_logger_ = stuff.log_wrap_;

    // Create state manager and state machine.
    stuff.smgr_ = cs_new<TestMgr>( stuff.server_id_,
                                   stuff.endpoint_ );
    stuff.sm_ = cs_new<dummy_sm>();

    // Start ASIO service.
    asio_service::options asio_opt;
    raft_params params;
    try {
        configure_bench_transport(asio_opt, params);
    } catch (const std::invalid_argument& setting) {
        std::cerr << "Invalid benchmark setting: " << setting.what() << std::endl;
        return -1;
    }
    stuff.asio_svc_ = cs_new<asio_service>(asio_opt, stuff.raft_logger_);

    stuff.asio_listener_ =
        stuff.asio_svc_->create_rpc_listener( stuff.port_,
                                              stuff.raft_logger_ );
    if (!stuff.asio_listener_) {
        return -1;
    }
    ptr<delayed_task_scheduler> scheduler = stuff.asio_svc_;
    ptr<rpc_client_factory> rpc_cli_factory = stuff.asio_svc_;

    // Set parameters and start Raft server.
    params.heart_beat_interval_ = 500;
    params.election_timeout_lower_bound_ = 1000;
    params.election_timeout_upper_bound_ = 2000;
    params.reserved_log_items_ = 10000000;
    params.snapshot_distance_ = 100000;
    params.client_req_timeout_ = 4000;
    params.return_method_ = raft_params::blocking;
    _msg("transport settings: network_workers=%zu stream_gap=%d stream_bytes=%" PRId64 " tls=%d "
         "max_append_entries=%d\n",
         asio_opt.thread_pool_size_, params.max_log_gap_in_stream_, params.max_bytes_in_flight_in_stream_,
         asio_opt.enable_ssl_, params.max_append_size_);
    _msg("benchmark replication settings: minimum_stream_batch=%u native_stream=%d send_buffering=%d "
         "combine_frames=%d background_appends=%d request_metadata_bytes=%" PRIu64 "\n",
         params.min_streaming_batch_entries_, asio_opt.quic_native_replication_, asio_opt.quic_send_buffering_,
         asio_opt.quic_combine_append_frames_, params.use_bg_thread_for_urgent_commit_,
         read_bench_setting("NURAFT_BENCH_REQUEST_METADATA_BYTES", 0, 64 * 1024));
    context* ctx = new context( stuff.smgr_,
                                stuff.sm_,
                                stuff.asio_listener_,
                                stuff.raft_logger_,
                                rpc_cli_factory,
                                scheduler,
                                params );
    raft_server::init_options init;
    if (stuff.server_id_ == 1 && std::getenv("NURAFT_BENCH_REPLICATION_STATS")) {
        stuff.replication_ = cs_new<replication_counts>();
        const auto counters = stuff.replication_;
        /** Retain diagnostic counters for the lifetime of the registered Raft callback. */
        init.raft_callback_ = [counters](cb_func::Type type, cb_func::Param* param) {
            return counters->observe(type, param);
        };
    }
    stuff.raft_instance_ = cs_new<raft_server>(ctx, init);

    // Listen.
    stuff.asio_listener_->listen( stuff.raft_instance_ );

    // Wait until Raft server is ready (upto 10 seconds).
    const size_t MAX_TRY = 40;
    _msg("init Raft instance ");
    for (size_t ii=0; ii<MAX_TRY; ++ii) {
        if (stuff.raft_instance_->is_initialized()) {
            _msg(" done\n");
            return 0;
        }
        _msg(".");
        fflush(stdout);
        TestSuite::sleep_ms(250);
    }
    std::cout << " FAILED" << std::endl;
    return -1;
}

/** Wait for committed membership before a benchmark can count any writes. */
int add_servers(server_stuff& stuff, const bench_config& config) {
    size_t num_srvs = config.endpoints_.size();
    for (size_t ii=0; ii<num_srvs; ++ii) {
        int server_id_to_add = ii + 2;
        _msg("add server %d ", server_id_to_add);

        srv_config srv_conf_to_add( server_id_to_add,
                                    1,
                                    config.endpoints_[ii],
                                    std::string(),
                                    false,
                                    50 );
        ptr<raft_result> ret = stuff.raft_instance_->add_srv(srv_conf_to_add);
        if (!ret->get_accepted()) {
            _msg(" .. failed");
            return -1;
        }

        // Wait until it appears in server list.
        const size_t MAX_TRY = 40;
        for (size_t jj=0; jj<MAX_TRY; ++jj) {
            fflush(stdout);
            _msg(".");
            TestSuite::sleep_ms(250);
            ptr<srv_config> conf =
                stuff.raft_instance_->get_srv_config(server_id_to_add);
            if (conf) {
                _msg(" done\n");
                break;
            }
        }
        if (!stuff.raft_instance_->get_srv_config(server_id_to_add)) {
            _msg(" timed out waiting for committed membership\n");
            return -1;
        }
    }

    return 0;
}

struct worker_params : public TestSuite::ThreadArgs {
    worker_params(const bench_config& _config,
                  server_stuff& _stuff)
        : config_(_config)
        , stuff_(_stuff)
        , stop_signal_(false)
        , num_ops_done_(0)
        , wg_(config_.iops_)
        {}
    const bench_config& config_;
    server_stuff& stuff_;
    std::atomic<bool> stop_signal_;
    std::atomic<uint64_t> num_ops_done_;
    TestSuite::WorkloadGenerator wg_;
    std::mutex wg_lock_;
};

int worker_func(TestSuite::ThreadArgs* _args) {
    worker_params* args = static_cast<worker_params*>(_args);

    ptr<buffer> msg = buffer::alloc(args->config_.payload_size_);
    msg->put( (byte)0x0 );

    while (!args->stop_signal_) {
        size_t num_ops = 0;
        {   std::lock_guard<std::mutex> l(args->wg_lock_);
            num_ops = args->wg_.getNumOpsToDo();
        }
        if (!num_ops) {
            TestSuite::sleep_ms(1);
            continue;
        }

        TestSuite::Timer timer;

        msg->pos(0);
        ptr<raft_result> ret =
            args->stuff_.raft_instance_->append_entries( {msg} );
        global_lat.addLatency("rep", timer.getTimeUs());

        CHK_TRUE( ret->get_accepted() );
        CHK_EQ( cmd_result_code::OK, ret->get_result_code() );
        CHK_NONNULL( ret->get() );

        {   std::lock_guard<std::mutex> l(args->wg_lock_);
            args->wg_.addNumOpsDone(1);
        }
        args->num_ops_done_.fetch_add(1);
    }

    return 0;
}

void worker_killer_func(TestSuite::ThreadArgs* _args) {
    worker_params* args = static_cast<worker_params*>(_args);
    args->stop_signal_ = true;
}

void print_config(const bench_config& config) {
    _msg("-----\n");
    _msg("server id: %zu\n", config.srv_id_);
    _msg("run duration: %zu seconds\n", config.duration_);
    if (config.srv_id_ == 1) {
        _msg("traffic: %zu ops/sec\n", config.iops_);
        _msg("%zu threads\n", config.num_threads_);
        _msg("payload size: %zu bytes\n", config.payload_size_);
    }
    _msg("-----\n");
}

void write_latency_distribution() {
    std::string filename = "raft_latency_" + TestSuite::getTimeStringPlain() + ".log";
    std::ofstream fs;
    fs.open(filename);
    if (!fs.good()) return;

    for (size_t ii=0; ii<=99; ++ii) {
        fs << ii << "\t" << global_lat.getPercentile("rep", ii) << std::endl;
    }
    fs << 99.9 << "\t" << global_lat.getPercentile("rep", 99.9) << std::endl;
    fs << 99.99 << "\t" << global_lat.getPercentile("rep", 99.99) << std::endl;
    fs << 99.999 << "\t" << global_lat.getPercentile("rep", 99.999) << std::endl;
    fs.close();
}

/** Stop Raft and drain its listener before releasing the transport and logger. */
void stop_bench_voter(server_stuff& stuff) {
    stuff.raft_instance_->shutdown();
    stuff.asio_listener_->stop();
    stuff.asio_listener_->shutdown();
    stuff.asio_svc_->stop();
}

/** Exercise steady-state appends and wait for every follower before collecting measurements. */
int warm_up_replication(server_stuff& stuff, const bench_config& config) {
    const auto writes = read_bench_setting("NURAFT_BENCH_WARMUP_WRITES", 0, 1000000);
    if (!writes) {
        return 0;
    }
    auto& server = *stuff.raft_instance_;
    const auto payload = buffer::alloc(config.payload_size_);
    std::memset(payload->data_begin(), 0, payload->size());
    for (size_t index = 0; index < writes; ++index) {
        auto result = server.append_entries({payload});
        if (!result->get_accepted() || result->get_result_code() != cmd_result_code::OK) {
            std::cerr << "Warmup append did not commit\n";
            return -1;
        }
    }
    const auto last = server.get_last_log_idx();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        const auto peers = server.get_peer_info_all();
        if (peers.size() == config.endpoints_.size() &&
            std::all_of(peers.begin(), peers.end(), [last](const raft_server::peer_info& peer) {
                return peer.last_log_idx_ >= last;
            })) {
            _msg("benchmark warmup: all peers reached index %" PRIu64 "\n", last);
            return 0;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::cerr << "A follower lagged behind the benchmark warmup\n";
    return -1;
}

int bench_main(const bench_config& config) {
    server_stuff stuff;
    stuff.server_id_ = config.srv_id_;
    stuff.endpoint_ = config.my_endpoint_;

    size_t pos = config.my_endpoint_.rfind(":");
    if (pos == std::string::npos) {
        std::cerr << "wrong endpoint: " << config.my_endpoint_ << std::endl;
        return -1;
    }
    stuff.port_ = atoi( config.my_endpoint_.substr(pos + 1).c_str() );
    if (stuff.port_ < 1000) {
        std::cerr << "wrong port (should be >= 1000): "
                  << stuff.port_ << std::endl;
        return -1;
    }

    print_config(config);

    CHK_Z( init_raft(stuff) );
    _msg("-----\n");

    if (stuff.server_id_ > 1) {
        // Followers serve replication for the requested lifetime.
        TestSuite::sleep_sec(config.duration_, "ready");
        stop_bench_voter(stuff);
        return 0;
    }

    // Leader.
    CHK_Z( add_servers(stuff, config) );
    CHK_Z( warm_up_replication(stuff, config) );
    _msg("-----\n");

    if (stuff.replication_) {
        stuff.replication_->reset();
    }
    worker_params param(config, stuff);
#ifndef _WIN32
    struct rusage usage_begin = {};
    struct rusage usage_end = {};
    const bool have_usage_begin = getrusage(RUSAGE_SELF, &usage_begin) == 0;
#endif
    TestSuite::Timer duration_timer(config.duration_ * 1000);
    std::vector<TestSuite::ThreadHolder> h_workers(config.num_threads_);
    for (size_t ii=0; ii<h_workers.size(); ++ii) {
        TestSuite::ThreadHolder& h_worker = h_workers[ii];
        h_worker.spawn(&param, worker_func, worker_killer_func);
    }

    TestSuite::Displayer dd(1, 3);
    dd.init();
    std::vector<size_t> col_width(3, 15);
    dd.setWidth(col_width);
    while (!duration_timer.timeout()) {
        TestSuite::sleep_ms(80);
        uint64_t cur_us = duration_timer.getTimeUs();
        if (!cur_us) continue;

        uint64_t cur_ops = param.num_ops_done_;

        dd.set( 0, 0, "%zu/%zu", cur_us / 1000000, config.duration_ );
        dd.set( 0, 1, "%zu", cur_ops );
        dd.set( 0, 2, "%s ops/s", TestSuite::throughputStr(cur_ops, cur_us).c_str() );
        dd.print();
    }
    param.stop_signal_ = true;

    bool workers_succeeded = true;
    for (size_t ii=0; ii<h_workers.size(); ++ii) {
        TestSuite::ThreadHolder& tt = h_workers[ii];
        tt.join();
        workers_succeeded = (tt.getResult() == 0) && workers_succeeded;
    }

    const uint64_t elapsed_us = duration_timer.getTimeUs();
    _msg("benchmark result: commits=%" PRIu64 " elapsed_us=%" PRIu64 " p99_us=%" PRIu64 "\n",
         param.num_ops_done_.load(), elapsed_us, global_lat.getPercentile("rep", 99));
#ifndef _WIN32
    if (have_usage_begin && getrusage(RUSAGE_SELF, &usage_end) == 0) {
        const auto user_us = (usage_end.ru_utime.tv_sec - usage_begin.ru_utime.tv_sec) * 1000000L
                           + usage_end.ru_utime.tv_usec - usage_begin.ru_utime.tv_usec;
        const auto system_us = (usage_end.ru_stime.tv_sec - usage_begin.ru_stime.tv_sec) * 1000000L
                             + usage_end.ru_stime.tv_usec - usage_begin.ru_stime.tv_usec;
        _msg("benchmark leader usage: cpu_us=%ld voluntary_switches=%ld involuntary_switches=%ld\n",
             user_us + system_us, usage_end.ru_nvcsw - usage_begin.ru_nvcsw,
             usage_end.ru_nivcsw - usage_begin.ru_nivcsw);
    }
#endif
    if (stuff.replication_) {
        stuff.replication_->report();
    }
#ifdef NURAFT_USE_MSQUIC
    _msg("benchmark MsQuic replication streams used: %" PRIu64 "\n", quic_replication_streams_used());
#endif
    _msg("-----\n");
    TestSuite::_msg("%15s%10s%10s%10s%10s%10s\n",
                    "OP", "p50", "p95", "p99", "p99.9", "p99.99");

    TestSuite::_msg("%15s%10s%10s%10s%10s%10s\n",
        "replication",
        TestSuite::usToString
        ( global_lat.getPercentile("rep", 50) ).c_str(),
        TestSuite::usToString
        ( global_lat.getPercentile("rep", 95) ).c_str(),
        TestSuite::usToString
        ( global_lat.getPercentile("rep", 99) ).c_str(),
        TestSuite::usToString
        ( global_lat.getPercentile("rep", 99.9) ).c_str(),
        TestSuite::usToString
        ( global_lat.getPercentile("rep", 99.99) ).c_str());
    _msg("-----\n");

    write_latency_distribution();

    stop_bench_voter(stuff);
    return workers_succeeded && param.num_ops_done_.load() ? 0 : -1;
}


void usage(int argc, char** argv) {
    std::stringstream ss;
    ss <<
    "Usage: \n" <<
    "    - Leader:\n" <<
    "    raft_bench 1 <address:port>\n"
    "               <duration> <IOPS> <# threads> <payload size>\n"
    "               <server 2 addr:port> <server 3 addr:port> ...\n" <<
    std::endl <<
    "    - Follower:\n" <<
    "    raft_bench <server ID> <address:port>\n" <<
    std::endl;

    std::cout << ss.str();
    exit(0);
}

/** Validate limits and derive the leader or follower configuration from the command line. */
bench_config parse_config(int argc, char** argv) {
    // 0      1           2          3
    // <exec> <server ID> <endpoint> <duration>
    // 4      5             6              7         8
    // <IOPS> <# pipelines> <payload size> <S2 addr> <S3 addr> ...
    if (argc < 4) usage(argc, argv);

    size_t srv_id = atoi( argv[1] );
    if (srv_id < 1) {
        std::cout << "server ID should be greater than zero." << std::endl;
        exit(0);
    }

    std::string my_endpoint = argv[2];
    if (my_endpoint.find("tcp://") == std::string::npos) {
        my_endpoint = "tcp://" + my_endpoint;
    }

    size_t duration = atoi( argv[3] );
    if (duration < 1) {
        std::cout << "duration should be greater than zero." << std::endl;
        exit(0);
    }

    if (srv_id > 1) {
        // Follower.
        return bench_config(srv_id, my_endpoint, duration);
    }

    if (argc < 7) usage(argc, argv);

    size_t iops = atoi( argv[4] );
    if (iops < 1 || iops > 1000000) {
        std::cout << "valid IOPS range: 1 - 1M." << std::endl;
        exit(0);
    }

    // At 12 ms RTT, measuring 30,000 commits/s requires more than 360 synchronous clients.
    constexpr size_t max_bench_threads = 1024;
    size_t num_threads = atoi( argv[5] );
    if (num_threads < 1 || num_threads > max_bench_threads) {
        std::cout << "valid thread number range: 1 - " << max_bench_threads << '.' << std::endl;
        exit(EXIT_FAILURE);
    }

    size_t payload_size = atoi( argv[6] );
    if (payload_size < 1 || payload_size > 16*1024*1024) {
        std::cout << "valid payload size range: 1 byte - 16 MB." << std::endl;
        exit(0);
    }

    bench_config ret(srv_id, my_endpoint, duration, iops, num_threads, payload_size);

    for (int ii=7; ii<argc; ++ii) {
        std::string cur_endpoint = argv[ii];
        if (cur_endpoint.find("tcp://") == std::string::npos) {
            cur_endpoint = "tcp://" + cur_endpoint;
        }
        ret.endpoints_.push_back(cur_endpoint);
    }

    return ret;
}

}; // namespace raft_bench;
using namespace raft_bench;

/** Run the selected benchmark role and propagate setup failures to the harness. */
int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    bench_config config  = parse_config(argc, argv);

    ts.options.printTestMessage = true;

    int result = 0;
    /** Keep TestSuite's diagnostics while giving the caller the actual setup result. */
    ts.doTest("bench main", [&result](const bench_config& settings) {
        result = bench_main(settings);
        return result;
    }, config);
    return result ? EXIT_FAILURE : EXIT_SUCCESS;
}


