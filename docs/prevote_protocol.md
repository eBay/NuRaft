Pre-Vote Protocol
=================

Why Is It Needed?
-----------------
The motivation is briefly described in [Diego's thesis](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf).

Suppose that we have 5 servers: `S1` to `S5`, and `S1` is the current leader. Now let's say there are a few network partitions so that only `{S1, S2, S3}`, `{S2, S3, S5}`, `{S4, S5}`, and `{S1, S4}` can communicate each other.
```
S1----S4
| \    |
|  S3  |
| /  \ |
S2----S5
```

Since `S5` cannot receive heartbeat from `S1`, it will initiate leader election with a newer term. `S5` can reach quorum so that it may become the next leader. After that, `S1` cannot receive heartbeats from the new leader `S5`; thus, it attempts to initiate another leader election. This series of events will eventually disrupt each other continuously.

Note that even though `S2, S3, and S4` reject the vote request from either `S1` or `S5`, it is still problematic since the vote request increases their terms which causes the denial of `append_entries` requests from the current leader. Once the leader realizes that a newer term exists, it immediately becomes a follower, which results in another leader election.

Pre-Vote Overview
-----------------
To address the above issue, each node sends "pre-vote" request before initiating an actual vote. The goal of the pre-vote request is simple: to check if voters are currently seeing a live leader. If a voter has recently received heartbeats from the leader before its election timer expires, that means the leader is possibly alive. Then the node rejects the pre-vote request, and the vote initiator will not move forward. As a result, the term of the node will remain the same.

Otherwise, the election timer of a voter has already expired, then the voter treats it as the leader's death so that it accepts the pre-vote request. Once the vote initiator receives acceptance from a majority of servers, it finally increases its term and initiates the actual vote.

When repeated pre-votes are rejected by a quorum, the initiator requests a
reconnection from its current leader or, if unknown, the last leader whose
AppendEntries it accepted. This leader ID is kept in memory only. A retained
peer entry is enough to attempt a reconnect, even if the cached leader has been
removed from the configuration. If no peer entry is found for the target, the
existing `system_exit(-22)` path is used.
The leader schedules a reconnect to the initiator; repeated requests do not
postpone an already scheduled reconnect. An accepted response means only that
the reconnect has been scheduled, not that heartbeat delivery has recovered.
RPC errors, rejected responses and busy connections retain their existing
handling and do not themselves trigger `system_exit(-22)`.

Now let's re-visit the above issue. `S5` will initiate pre-vote first. Since `S2`, `S3`, and `S4` keep receiving heartbeat from `S1`, they will always reject pre-vote requests, and there will be no disruption.

The overall process in this library is as follows:
```
Initiator   Voter(s)
|           |
X           |   raft_server::handle_election_timeout()
X           |   raft_server::request_prevote()
X---------->|   Send pre-vote request
|           X   raft_server::handle_prevote_req()
|<----------X   Send response
X           |   raft_server::handle_prevote_resp()
X           |   raft_server::initiate_vote()
X           |   raft_server::request_vote()
X---------->|   Send vote request
|           X   raft_server::handle_vote_req()
|<----------X   Send response
X           |   raft_server::handle_vote_resp()
X           |   raft_server::become_leader()
|           |
```


Downside
--------
When the leader is actually dead, to make pre-vote succeed, at least a majority of servers should have encountered election timeout. That makes the overall time taken by the leader election process longer.
