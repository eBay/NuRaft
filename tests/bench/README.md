Raft Benchmark
---------
Benchmark program to measure the performance of the pure Raft replication logic, excluding disk I/O and state machine overhead.

It uses
* In-memory Raft log store, based on `std::map`.
* Empty state machine which does nothing on commit.

How to Run
-----
* Parameters
```sh
$ ./raft_bench <server ID> <IP address:port> <benchmark duration in second> <input traffic (IOPS)> <number of threads> <payload size in byte> <server 2 IP address:port> <server 3 IP address:port> ...
```

* Run followers first
```sh
$ ./raft_bench 2 10.10.10.2:12345 3600
```
```sh
$ ./raft_bench 3 10.10.10.3:12345 3600
```
It will run follower 2 and 3 for an hour.

* Run leader
```sh
$ ./raft_bench 1 10.10.10.1:12345 30 100 2 256 10.10.10.2:12345 10.10.10.3:12345
```
It will
* Run the benchmark for 30 seconds.
* Target traffic: 100 requests/second.
* 2 client threads.
* Each payload size will be 256 bytes.

The leader accepts up to 1,024 client threads. With a 12 ms round trip,
use enough clients to keep the replication pipeline busy at the target
rate. Set `NURAFT_BENCH_BACKGROUND_APPENDS=0` to test append submission
on the caller's thread. The default uses Raft's background append path.
Set `NURAFT_BENCH_REQUEST_METADATA_BYTES` to send and verify that many bytes
of fixed metadata on each request. This setting exercises the request hooks
and wire format without running an application authenticator.
Set `NURAFT_BENCH_MAX_APPEND_SIZE` to match the maximum entries per append
in a deployment. The benchmark uses Raft's standard limit when unset.

After each run, **all followers MUST BE killed and then re-launched**.

Quick Benchmark Results
-----------------------
[Go to the page](../../docs/bench_results.md)
