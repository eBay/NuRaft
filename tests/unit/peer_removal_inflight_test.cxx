/************************************************************************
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

#include "debugging_options.hxx"
#include "fake_network.hxx"
#include "raft_package_fake.hxx"

#include "raft_params.hxx"
#include "test_common.h"

#include <chrono>
#include <thread>

using namespace nuraft;
using namespace raft_functional_common;

namespace peer_removal_inflight_test {

// Remove S3 while an append_entries RPC to S3 is still in flight.
// The response of that RPC is held in FakeClient::pendingResps
// (delieverReqTo() without handleRespFrom()) until the leader has
// committed the configuration change and dropped the peer.
int remove_peer_with_inflight_rpc_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    std::vector<RaftPkg*> pkgs_new = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Remove S3 from the leader: leave request is sent to S3.
    ptr< cmd_result< ptr<buffer> > > ret =
        s1.raftServer->remove_srv( s3.getTestMgr()->get_srv_config()->get_id() );
    CHK_TRUE( ret->get_accepted() );

    // Leave req/resp: leader appends the new config and sends
    // append_entries to both S2 and S3.
    CHK_TRUE( s1.fNet->execReqResp(s3_addr) );

    // Deliver the append_entries to S3, but hold its response.
    CHK_EQ( 1, s1.fNet->getNumPendingReqs(s3_addr) );
    CHK_TRUE( s1.fNet->delieverReqTo(s3_addr) );
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s3_addr) );

    // Let S2 ack, so that the leader commits the config and
    // `reconfigure` drops S3 while S3's RPC is still in flight.
    CHK_TRUE( s1.fNet->execReqResp(s2_addr) );
    CHK_Z( wait_for_sm_exec(pkgs_new, COMMIT_TIMEOUT_SEC) );
    s1.fNet->execReqResp(s2_addr);

    // The held response must still be pending.
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s3_addr) );

    // The leader keeps S3 in `peers_` after the config commit
    // (`srv_to_leave_` is set, handle_commit.cxx:1123). It erases S3 only
    // when S3's own append_entries response shows catch-up
    // (handle_append_entries.cxx:1191) or on the response timeout
    // (handle_timeout.cxx:52). The held response is the catch-up path.
    CHK_EQ( 3, s1.raftServer->get_peer_info(3).id_ );

    // Route (a): S3's response stays queued while the leader times out
    // S3. The leader counts heartbeats with no answer since the leave
    // request (handle_timeout.cxx:106-119) and force-removes S3 at
    // leave_limit_ (5). Fire S1's heartbeat until that happens.
    for (int i = 0; i < 5 && s1.raftServer->get_peer_info(3).id_ != -1; ++i) {
        s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    }
    CHK_EQ( -1, s1.raftServer->get_peer_info(3).id_ );

    // The response to the append_entries sent before removal is still
    // queued. Delivering it now reaches handle_rpc_result with the peer
    // abandoned (peer.cxx:102, "ignore response").
    CHK_EQ( 1, s1.fNet->getNumPendingResps(s3_addr) );
    CHK_TRUE( s1.fNet->handleRespFrom(s3_addr) );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    f_base->destroy();
    return 0;
}

} // namespace peer_removal_inflight_test
using namespace peer_removal_inflight_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = true;

    // Disable reconnection timer for deterministic test.
    debugging_options::get_instance().disable_reconn_backoff_ = true;

    ts.doTest( "remove peer with inflight rpc test",
               remove_peer_with_inflight_rpc_test );

    return 0;
}
