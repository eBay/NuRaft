/************************************************************************
Copyright 2026 sdg-28
Author/Developer(s): sdg-28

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

// Regression test for issue #695: leader fatal exit when handling
// RECEIVING_SNAPSHOT from a follower that still has uncommitted tail logs.
//
// Two deterministic FakeNetwork scenarios:
//   n8  : the follower's reported next_log_idx (16) is beyond the new
//         leader's log end (cur_nxt_idx = 14). Without the use-site clamp
//         in create_append_entries_req(), the leader aborts with
//         N8_peer_last_log_idx_too_large.
//   n16 : the follower's reported next_log_idx (12) is within the leader's
//         log end, but its implied last_log_idx (11) is beyond the leader's
//         last snapshot (10). Without the clamp, the leader aborts with
//         N16_snapshot_for_peer_not_found.
//
// A fatal exit is captured instead of calling abort(), so the test process
// reports a regular assertion failure and can run both scenarios.

#include "debugging_options.hxx"
#include "fake_network.hxx"
#include "raft_package_fake.hxx"

#include "test_common.h"

#include <csetjmp>
#include <string>
#include <vector>

using namespace nuraft;
using namespace raft_functional_common;

namespace next_log_idx_clamp_test {

jmp_buf g_recovery;
int g_captured_exit_code = 0;

// Records the fatal exit code and returns to the scenario driver instead of
// calling abort().
// Note on longjmp: FakeNetwork and these scenarios run on the test's single
// thread, and a fatal exit only occurs on an unfixed build (i.e., when the
// test is already failing). Resuming here skips stack unwinding of the
// aborted scenario; the test process exits right after reporting the failure.
struct CapturingMgr : TestMgr {
    CapturingMgr(int id, const std::string& endpoint)
        : TestMgr(id, endpoint) {}

    void system_exit(const int exit_code) override {
        g_captured_exit_code = exit_code;
        longjmp(g_recovery, 1);
    }
};

void append_async(RaftPkg& leader, const std::string& payload) {
    ptr<buffer> msg = buffer::alloc(payload.size() + 1);
    msg->put(payload);
    msg->pos(0);
    std::vector<ptr<buffer>> batch = {msg};
    leader.raftServer->append_entries(batch);
}

// Swaps in CapturingMgr after the context is created and before the
// raft_server is constructed.
void install_capturing_mgr(RaftPkg* pkg) {
    pkg->sMgr = cs_new<CapturingMgr>(pkg->myId, pkg->myEndpoint);
    pkg->ctx->state_mgr_ = pkg->sMgr;
}

// Drives one scenario. Returns the captured fatal exit code (0 = survived).
int run_scenario(bool n8_mode) {
    reset_log_files();
    g_captured_exit_code = 0;

    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();
    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    raft_params params;
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(5);
    params.with_log_sync_stopping_gap(1);
    params.return_method_ = raft_params::async_handler;
    params.use_bg_thread_for_urgent_commit_ = false;

    CHK_Z(launch_servers(pkgs, &params, false, cb_default,
                         install_capturing_mgr));
    CHK_Z(make_group(pkgs));

    // Step 1: isolate S1 with an uncommitted tail.
    s1.fNet->goesOffline();
    const size_t tail = n8_mode ? 12 : 8;
    for (size_t i = 0; i < tail; ++i) {
        append_async(s1, "s1_uncommitted_" + std::to_string(i));
    }
    s1.fNet->makeReqFailAll("S2");
    s1.fNet->makeReqFailAll("S3");

    // Step 2: elect S2 among {S2, S3}. S3's pre-vote is dropped so that it
    // steps into candidate state with hb_alive=false; it then grants S2's
    // pre-vote and vote deterministically, regardless of elapsed real time.
    s3.fTimer->invoke(timer_task_type::election_timer);
    s3.fNet->makeReqFailAll("S2");
    s3.fNet->makeReqFailAll("S1");
    s2.fTimer->invoke(timer_task_type::election_timer);
    s2.fNet->execReqResp();  // pre-vote
    s2.fNet->execReqResp();  // vote
    s2.fNet->execReqResp();  // initial append
    CHK_TRUE(s2.raftServer->is_leader());

    // Step 3: commit 8 entries on the majority -> snapshot at idx 10.
    for (size_t i = 0; i < 8; ++i) {
        append_async(s2, "maj_" + std::to_string(i));
        s2.fNet->execReqResp("S3");
        s2.fNet->execReqResp("S3");
        s2.fNet->makeReqFail("S1");
        CHK_Z(wait_for_sm_exec({&s2, &s3}, COMMIT_TIMEOUT_SEC));
    }

    // Step 4: S2 pushes S1 into receiving_snapshot (mid-transfer state).
    s1.fNet->goesOnline();
    for (int iter = 0; iter < 30 && !s1.raftServer->is_receiving_snapshot();
         ++iter) {
        s2.fTimer->invoke(timer_task_type::heartbeat_timer);
        s2.fNet->execReqResp("S1");
    }
    CHK_TRUE(s1.raftServer->is_receiving_snapshot());

    // Step 5: mid-snapshot failover to S3.
    s2.raftServer->yield_leadership(true, 3);
    s2.fNet->execReqResp("S3");
    s3.fTimer->invoke(timer_task_type::election_timer);
    s3.fNet->execReqResp("S2");
    s3.fNet->makeReqFail("S1");
    s3.fNet->execReqResp("S2");
    s3.fNet->makeReqFail("S1");
    s3.fNet->execReqResp("S2");
    CHK_TRUE(s3.raftServer->is_leader());

    // Step 6: let the new leader talk to the still-receiving follower.
    TestSuite::sleep_ms(60);
    for (int i = 0; i < 4; ++i) {
        s3.fTimer->invoke(timer_task_type::heartbeat_timer);
        s3.fNet->execReqResp("S1");
    }

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();
    return g_captured_exit_code;
}

int no_fatal_test(bool n8_mode) {
    int captured = 0;
    if (setjmp(g_recovery) == 0) {
        captured = run_scenario(n8_mode);
    } else {
        captured = g_captured_exit_code;
    }
    CHK_EQ(0, captured);
    return 0;
}

int n8_clamp_test() { return no_fatal_test(true); }

int n16_clamp_test() { return no_fatal_test(false); }

}  // namespace next_log_idx_clamp_test

using namespace next_log_idx_clamp_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);
    ts.options.printTestMessage = true;
    debugging_options::get_instance().disable_reconn_backoff_ = true;

    ts.doTest("next_log_idx clamp: n8 peer-last-log-too-large", n8_clamp_test);
    ts.doTest("next_log_idx clamp: n16 snapshot-not-found", n16_clamp_test);
    return 0;
}
