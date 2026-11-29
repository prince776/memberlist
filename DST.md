# Deterministic simulation testing of hashicorp/memberlist

This fork (`prince776/memberlist`, branch `dst`) runs hashicorp/memberlist
under [go-dst-kit](https://github.com/prince776/go-dst-kit): a whole cluster of
real memberlist nodes, using the real `NetTransport` over simulated UDP and TCP,
in one process, deterministically, under injected faults, every failing run
replayable from its seed.

Base: upstream `master` at `5cd2c4b0fb09caea5de03aae1adb9c36374ef3e0`
(2026-10-12, "Bump actions/upload-artifact (#385)").

## Summary (2026-11-29: the adoption is concluded)

**Rounds run, in order:**
- the migration;
- faults and checks, each check shown to fail on a plant;
- the baseline (plain sweeps) and the blind benchmark;
- round 1 and baseline v2, aimed at the benchmark's issues;
- round 2: large clusters, key rollouts, the TCP-only transport, and a
  1,000-seed hunt;
- round 3, guided exploration (§21).

With every fix on, the 1,000-seed hunt is clean and every plant is
caught. Nothing has been posted upstream.

| # | Finding | Kind | Fails on upstream | Fix switch | Found by | Draft (§11) |
|---|---|---|---|---|---|---|
| S1 | `Node.State` is never maintained (a shadowed field): `Members()` and events say alive for left and dead nodes | bug | yes, always (`TestNodeStateInEvents`) | `fix-node-state` | reading the code; C21 in sweeps | no |
| S2, S3 | a refutation racing UpdateNode or Leave makes the update vanish, or Leave silently not leave | bug | yes (`TestRefutationRacesUpdateAndLeave`, 5/5) | `fix-retry-self-inc` | reading the code; a scripted test (rare in sweeps) | no |
| S4 | an ack for a restarted node's previous process completes its new process's probe of another node | bug | yes (`TestStaleAckAfterRestart`, 10/10) | `fix-random-seq` | baseline, plain | yes |
| S6 | `Members()` and `LocalNode()` return pointers memberlist later rewrites: a data race (#306) | bug | yes, `-race` on the real World (`TestMembersRace`) | `fix-copy-nodes` | reading the code; the race detector | no (it is #306) |
| S7 | `SendReliable` returns nil for messages the receiver drops, against "delivery is guaranteed" | contract mismatch, real loss | yes (`TestReliableLostAfterStall`, 10/10) | `fix-reliable-ack` | baseline, plain (251 losses) | yes |
| S10 | events after Shutdown, under the node lock: with a stopped `ChannelEventDelegate` reader, the lock stays held | bug (leak, hang) | yes (`TestEventAfterShutdownWedgesNodeLock`, 10/10) | `fix-s10-lock` | baseline, plain | yes |
| N3 | `GossipToTheDeadTime` helps only while a dead message is still queued | doc gap | a baseline scenario | doc fix | baseline, plain | yes |
| N4 | a reliable message to a node's old address reaches whoever holds that address now | bug | yes (`TestUserMessageToReusedAddress`) | `fix-user-msg-target` | round 1, plain (the moving class) | yes |
| N5 | a probe's TCP fallback can dial with no timeout, stalling the probe loop (#149's neighbour) | bug | yes (`TestFallbackDialWithoutTimeout`) | `fix-fallback-deadline` | round 1, plain (#149's configs) | yes |
| N6 | a meta no gossip packet holds: UpdateNode waits for good; accepted at Create, every alive of the node (its refutations too) spreads by push-pull alone, and never with push-pull off | bug | yes (`TestUpdateNodeMetaTooLargeForPacket`; `TestN6CreatePath`) | `fix-meta-fits-packet` (UpdateNode and Create) | UpdateNode: baseline v2, plain. Create: **guided only** (the join flood) | yes |
| N7 | a Join or push-pull under way at Shutdown pushes the shut-down instance's stale state | bug | yes (`TestJoinInFlightAfterShutdown`, 5/5) | `fix-join-in-flight` | round 2 hunt, plain | yes |
| N2 | incarnations aren't persisted: with push-pull off, observers keep a restarted node's old metadata indefinitely (seed 37) | design limit, user-visible | yes (join-flood seeds) | none: masked, counted | round 3, plain (the join flood) | yes |
| #132 | a MergeDelegate's refusal leaves the joiner believing it joined | bug (open issue) | yes (`fix-off:merge-refusal`, C16) | `fix-merge-refusal` | round 1, targeted | it is #132 |
| #149 | ProbeTimeout ≥ ProbeInterval leaves the TCP fallback no time | bug (open issue) | yes (C17) | `fix-fallback-deadline` | round 1, targeted | it is #149 |
| #217, #140 | Join after Leave on the same instance (a contract proposed by us) | contract (open issue) | yes (C20) | `fix-join-after-leave` | round 1, targeted | it is #217 |
| #312 | push-pull revives a gone node: a process that reaped it learns it alive from a third party | mechanism (open issue) | yes (`TestC19ChainedRevivalOneCycle`) | none (later candidate: `fix-reaped-tombstone`) | **guided only** (control 3) | it is #312 |

**Found only by guided exploration:**
- #312's mechanism after a detection, through an unstruck abstract-state
  fork two deep. Neither plain 1,000-seed hunt hit C19.
- N6 on the creation path, in the join flood, through an unstruck fork
  from the #311 progress level, once the refusal-count quantity was on.

On the five weak plants, guided tied or lost to plain (§21). These are
common bugs, which a sweep finds faster.

**The benchmark** (11 open issues, chosen before the work, §13):

| Score | Result |
|---|---|
| Blind | 0 of 11 |
| Targeted, found | 5: #132, #149, #217 and #140, #306 |
| Targeted, mechanism | #312: reached after a detection (guided), and counted for one cycle; its persistence ("for hours") was never seen |
| Not a bug | #75 |
| Fixed upstream since | #261 |
| Not reproduced | #229 |

**Not found, and why:**
- **#259** is out of reach in the hunt mix by construction. Concurrent
  push-pull handlers top out near 24, against the 128 it needs.
  `TestDSTJoinFlood` reaches 128 and the refusal path, and C24 held: no
  member went unresponsive, and C5 and C8 held for the target.
- **#311** is reached but doesn't fail. Its symptom short of C18 (a stale
  death that outlived a push-pull interval) showed in 70 of 1,000 hunt
  seeds. No stale death outlasted C18's bound. Its plant,
  `merge-ignores-dead-self`, is caught about once in 100 seeds.

**Open items:**
- **B:** `fix-reaped-tombstone`, a candidate for #312: keep a reaped
  node's incarnation, and refuse an alive at or below it. A design change
  for upstream.
- **The §11 drafts:** N2, N6 (with the creation path) and N7, with S4,
  S7, S10, N3, N4 and N5. None are posted.
- **C19's grace:** the TCP-only and slow-machine terms aren't built; each
  waits for a find that needs it.
- **Masks:** each listed in §20 and §21, to remove when its bug gets a
  fix: N2's three forms, and option A's one cycle for #312.

Section 20 covers round 2 and section 21 round 3. The rest of the
document is in the order the work was done.

## Contents

1. [The contract, from its users' side](#1-the-contract-from-its-users-side)
2. [Faults: in and out of the contract](#2-faults-in-and-out-of-the-contract)
3. [Wiring the World in](#3-wiring-the-world-in)
4. [Configurations drawn per seed](#4-configurations-drawn-per-seed)
5. [Workloads](#5-workloads)
6. [Checks and the bugs planted for them](#6-checks-and-the-bugs-planted-for-them)
7. [Bugs suspected from reading the code (before any sweep)](#7-bugs-suspected-from-reading-the-code-before-any-sweep)
8. [Library gaps in go-dst-kit](#8-library-gaps-in-go-dst-kit)
9. [Tests, tiers and cost](#9-tests-tiers-and-cost)
10. [Open decisions](#10-open-decisions)
11. [Upstream drafts (not posted)](#11-upstream-drafts-not-posted)
12. [The baseline](#12-the-baseline)
13. [The blind benchmark](#13-the-blind-benchmark)
14. [Findings](#14-findings)
15. [Future work](#15-future-work)
16. [Library lessons](#16-library-lessons-proposals-for-go-dst-kit-not-built)
17. [Proposal: the next round (historical)](#17-proposal-the-next-round-historical-built-as-rounds-1-and-2-1820)
18. [Round 1, as built](#18-round-1-as-built)
19. [Baseline v2: one combined sweep](#19-baseline-v2-one-combined-sweep)
20. [Round 2, as built](#20-round-2-as-built)
21. [Round 3: guided exploration](#21-round-3-guided-exploration-concluded)

## 1. The contract, from its users' side

memberlist's own docs promise little in writing ("eventually consistent but
converges quickly on average"; "network partitions are partially tolerated").
What Serf (and through it Consul and Nomad) relies on, stated as properties a
test can check:

| # | Property | Source |
|---|---|---|
| U1 | **Membership view.** `Members()` is the set of nodes this node believes alive or suspect; views converge across nodes once the network is quiet. | package doc, Serf's member table |
| U2 | **Events.** `EventDelegate` reports, per node, `NotifyJoin`/`NotifyLeave` alternating for each name, consistent with `Members()`, and `NotifyUpdate` when metadata changes. Serf builds its member table from these events alone. | event_delegate.go, Serf |
| U3 | **Completeness.** A failed node is marked dead by every live, connected node within a bound set by the configuration (probe round, suspicion timeout, dissemination). | SWIM, config docs |
| U4 | **Accuracy (Lifeguard).** A live, reachable node is not declared dead; under gray failure within the configured envelope (`ProbeTimeout` ≥ p99 RTT, moderate loss) false deaths are rare and short, and a falsely accused node refutes with a higher incarnation. | SWIM §4.2, Lifeguard, config docs |
| U5 | **Graceful leave.** After `Leave` returns nil, others mark the node *left* (not failed), and a left node does not come back as alive while its tombstone is held. | Leave doc, `dead.From == Node` rule |
| U6 | **Metadata.** `UpdateNode` re-advertises meta with a new incarnation; it reaches every node. | UpdateNode doc |
| U7 | **Rejoin after restart.** A restarted process with the same name (incarnation reset to 1) rejoins and refutes its old state. | aliveNode comments |
| U8 | **User messages.** Broadcasts piggybacked through `Delegate.GetBroadcasts` are best effort (bounded retransmits); `LocalState`/`MergeRemoteState` push-pull is the anti-entropy that makes user state converge. `SendBestEffort` may be lost or duplicated; `SendReliable` claims "delivery is guaranteed if no error is returned". | delegate.go, memberlist.go |
| U9 | **Join.** `Join` succeeds if one seed answered; a full state exchange follows. | Join doc |

Memberlist alone does **not** re-merge a cluster after a partition outlasts
suspicion + `GossipToTheDeadTime`: dead nodes are reaped, nothing is probed or
pushed to them, and gossip to the dead only carries queued broadcasts. Serf
covers this with its reconnect loop (rejoin failed members every
`ReconnectInterval`), Consul with retry-join. So the harness runs a Serf-like
agent around each node, and "convergence" is a property of memberlist plus
that agent. One scenario will show memberlist alone staying split (expected,
documented, not a bug).

## 2. Faults: in and out of the contract

memberlist keeps everything in memory: no disk, no external services.

| Fault (go-dst-kit) | In contract? | Notes |
|---|---|---|
| Crash / power loss, kill, restart (`Crash`, `Kill`) | In | A restart is a new process: incarnation back to 1, empty node map; the agent rejoins. Kill also closes its sockets (peers see EOF/RST at once), power loss is silent. Same for memberlist otherwise. |
| Permanent loss (`Loss`) | In | The completeness check's main input: a node gone for good must be marked dead everywhere within the bound. |
| Partitions, symmetric and one way (`Partition`) | In | Detection must be correct; merging after long partitions needs the agent's reconnect (above). One-way partitions are the classic asymmetric case SWIM's indirect probes address. |
| UDP loss, duplication, reordering; TCP resets; latency and spikes (`Network`) | In | Core of the packet contract ("best-effort"). |
| Gray failure: slow and lossy links, slow machines, heal resets (`Gray`) | In, with an envelope | Lifeguard's target. Strict accuracy checks only apply inside an envelope computed per seed (6, G1). Requires library gap L1: today UDP ignores slow and lossy links. |
| Pauses (`Pause`, 10ms to 2s) | In | Lifeguard's "slow message processing"; a paused node's socket keeps 256 datagrams. |
| UDP-only blackhole (firewall drops UDP, TCP still flows) | In (needs L4) | memberlist's TCP fallback ping exists for exactly this. |
| Clock offset | Irrelevant | memberlist only uses local durations; incarnations aren't time-based. Kept at defaults. |
| Clock drift | In up to a few hundred ppm | Scales its timeouts; Lifeguard/SWIM bounds assume similar rates. |
| Disk faults, fault points, service outages | N/A | Nothing to inject into. |
| Corrupted or forged packets, Byzantine peers | Out | CRC (protocol 5) and encryption exist, but the network model doesn't corrupt. |
| Two live processes with one name | Out | Names must be unique (Config doc). Restart under the same name is in. |
| Address change on restart, `DeadNodeReclaimTime` reuse | Later | Simnet hosts keep their names; a later scenario can move a node. |
| Wall-clock steps | Not modelled | Monotonic clock hides them anyway. |
| Partitions longer than suspicion + `GossipToTheDeadTime` without a rejoining user | Out for memberlist alone | Covered by the agent; see 1. |

## 3. Wiring the World in

**Migration.** Same as raft: `dstmigrate` for the mechanical part, hand edits
in `.dstmigrate/manual.py`, and `.dstmigrate/run.sh` re-running everything
from `5cd2c4b`. Substitutions: ~14 goroutine sites, the selects in
memberlist.go/state.go/net.go, `time.NewTicker`/`After`/`AfterFunc` (suspicion
and ack-handler timers), `time.Now`/`Since`, `sync.Mutex`/`RWMutex` (node,
ack, msg-queue, ticker, awareness, broadcast-queue locks), `math/rand/v2`
(stagger, `randomOffset`, `shuffleNodes`) and `crypto/rand` (AES-GCM nonces:
`dst.CryptoReader`). No map iteration reaches anything observable (the only
map range is a metrics gauge), so no map-order shim is needed.

- `Config.World *dst.World` (nil: real World) and `NetTransportConfig.World`.
  `newMemberlist` passes its World to the default `NetTransport`.
- **The real `NetTransport` is used in the simulation**, over `w.Net().Listen`
  and `w.Net().ListenPacket` (typed `*net.TCPListener`/`*net.UDPConn` become
  `net.Listener`/`net.PacketConn`; `SetReadBuffer` only when the conn is a
  `*net.UDPConn`). It's what Nomad and most Serf users run, and its UDP and
  TCP handling is part of what's under test. `MockTransport` stays for the
  upstream tests.
- **Addresses.** memberlist stores `net.IP` and dials `ip:port`, so simulated
  machines are named by IP literals (`10.0.0.1` ...), and nodes bind
  `BindAddr = their IP`. `Join` takes `ip:port` strings, so no DNS is touched
  (`resolveAddr` parses IPs first). Simnet's addresses are not `*net.UDPAddr`/
  `*net.TCPAddr`; memberlist only type-asserts in `NetTransport`
  (`Addr().(*net.TCPAddr)` for the bound port and IP, three places).
  Proposal: library gap L3 (IP-named hosts get real `*net.TCPAddr`/
  `*net.UDPAddr`), so NetTransport keeps those lines; fallback is a helper
  parsing `Addr().String()`. Outgoing datagrams use `net.ResolveUDPAddr` on an
  IP literal (pure parsing) and `WriteTo`, which simnet resolves by
  `String()`: works as is.
- **The public `Transport` interface stays as it is.** `PacketCh() <-chan
  *Packet` and `StreamCh() <-chan net.Conn` are implemented outside
  memberlist (Consul's WAN-federation transport wraps it). Proposal: an
  optional `WorldTransport` interface (`PacketChan() dst.Chan[*Packet]`,
  `StreamChan() dst.Chan[net.Conn]`) that `NetTransport` and `MockTransport`
  implement; memberlist uses it when present, else wraps the raw channels with
  `dst.RecvOnly` (real World only). Raft changed its public channel types
  instead; here that would break third-party transports for no gain.
  `ChannelEventDelegate` keeps its raw channel (real World only; the harness
  uses its own delegate).
- **Logging and metrics.** In simulation `Config.Logger` writes to a writer
  that drops lines unless `-dst.v` (then `w.Logf`, which doesn't yield, so
  `log.Logger`'s internal mutex is never held across a switch). go-metrics'
  global sink is a blackhole (no goroutines); `MeasureSince(time.Now())` gets
  virtual time after the rewrite.
- **Upstream suite on the real World.** It needs 127.0.0.x loopback aliases
  (`make subnet`, which uses `sudo ifconfig` on macOS). See decision D1.

### As built (phase 1)

- `.dstmigrate/run.sh` re-runs everything from `5cd2c4b`: dstmigrate
  (`-world 'Memberlist=$.world(),NetTransport=$.world(),...'`), then
  `.dstmigrate/manual.py`. Build against go-dst-kit through an uncommitted
  `go.work` (`use . ../go-dst-kit-memberlist`).
- `m.world()` and `t.world()` return `Config.World` /
  `NetTransportConfig.World`, else the real World: upstream's tests build
  `Memberlist{...}` and `NetTransport{...}` literals directly.
- Public API unchanged: `Transport` and `ChannelEventDelegate` keep their
  native channels (their tests receive through `dst.RecvOnly`);
  `WorldTransport` (`PacketChan`, `StreamChan`) is the optional extension.
- `encryptPayload` keeps its signature (real World nonces);
  `encryptPayloadRand` takes the World's `dst.CryptoReader`.
- Random helpers (`randomOffset`, `shuffleNodes`, `kRandomNodes`,
  `moveDeadNodes`) and `newSuspicion` take the World.
- Adapting memberlist found three gaps in dstmigrate, fixed and tested in
  go-dst-kit (`adopt/memberlist`): `nil` passed for a channel parameter;
  `nil` channel fields and elements in composite literals; math/rand/v2's
  generic `rand.N` and `crypto/rand.Reader` (left alone, they silently
  kept global randomness and broke replay), and now any rand function with
  no World equivalent is reported.
- Upstream's suite on the real World, this machine (no loopback aliases),
  `-skip TestMemberList_ResolveAddr_TCP_First` (a TCP DNS lookup that
  hangs here): the migrated tree and `5cd2c4b` agree test by test, 66 pass
  and the same 76 fail binding 127.0.0.x. The full run in Docker is the
  checkpoint gate (D1).

## 4. Configurations drawn per seed

Each seed draws one cluster configuration (all nodes alike unless noted), so
the sweeps cover what deployments run, not one config:

- **Base**: `DefaultLANConfig`, `DefaultWANConfig` or `DefaultLocalConfig`.
- **Time scale** s ∈ {1, 1/2, 1/5, 1/10} applied to every interval and timeout
  (probe, gossip, push-pull, TCP, suspicion via the probe interval,
  gossip-to-the-dead, the agent's reconnect), keeping their ratios. go-dst-kit
  draws fault timings on a fixed scale (partitions 10ms to 3s, crashes every
  0.5 to 4.5s, downtime 10ms to 2s); scaling the protocol is what varies the
  ratio that matters, fault length over protocol time constant (raft used
  /5). A floor keeps `ProbeTimeout` ≥ 20ms.
- **Lifeguard and SWIM knobs**: `SuspicionMult` 3 to 6,
  `SuspicionMaxTimeoutMult` 1 to 6, `AwarenessMaxMultiplier` {1 (off), 2, 4,
  8}, `IndirectChecks` 0 to 3, `DisableTcpPings` (a quarter of seeds),
  `RetransmitMult` 2 to 4, `GossipNodes` 2 to 4.
- **Protocol and codec**: `ProtocolVersion` 2 to 5, sometimes mixed across
  nodes (a rolling upgrade); compression on/off; encryption (fixed test key)
  on/off; a label sometimes.
- **Limits**: `HandoffQueueDepth` small (8) in some seeds (drops under
  load), `UDPBufferSize` 512 in some (more compound splitting).
- **Cluster size**: 1 to 9 nodes, sometimes 12 to 16 (Lifeguard's k
  confirmations need n ≥ 4; `kRandomNodes`' random path needs n ≥ 3k;
  `retransmitLimit` steps at n = 9).

Phases: one sweep per base config, each with fault and recovery phases sized
from that base's worst-case bounds at s = 1 (e.g. Local: about 30s faults,
60s recovery; WAN longer). Virtual time is cheap when nothing happens;
measured cost decides the final numbers.

## 5. Workloads

**The agent** (in each machine's start function, so it dies with the
process), doing what Serf/Consul do:

- On boot: `Create`, then retry-join a random subset of the other nodes'
  addresses until one answers (Consul `retry_join`), or stay alone if first.
- Reconnect (Serf): remember nodes reported failed (NotifyLeave while not
  left); every `ReconnectInterval` (30s × s) try `Join` to one at random.
- Random actions during the fault phase: `UpdateNode` (meta = boot number and
  a counter; timeout 5s × s as Serf's `BroadcastTimeout`, occasionally 0),
  `Leave` then `Shutdown` then come back later as a new process under the same
  name (graceful restart), user broadcasts through a Serf-style
  `TransmitLimitedQueue` in the delegate, user state as a last-writer-wins
  map in `LocalState`/`MergeRemoteState`, `SendBestEffort`/`SendReliable` to
  random members. `PingDelegate.AckPayload` carries the responder's name and
  process number (for check C15).
- Features (`h.Feature`) to leave some actions out per seed (no leaves, no
  meta updates, no user traffic), so quiet clusters are explored too.

**The model** (setup function, outside the machines, survives crashes): each
node's processes (boot number, up/shut down/left), each `Leave` with its
incarnation and result, each meta version written, each user write and
message sent, plus a fault timeline (library gap L2) recording when each
machine was up, paused or slow and which directed links were cut or
degraded.

**White-box access.** The harness lives in package memberlist (`dst_*_test.go`,
as for raft), so `Always` invariants read each node's `nodeMap` directly
between steps (no locks needed under the baton), and a few DST-only hooks
(`dsthook.go`, default no-ops) report events that leave no trace in state:
a suspicion timer firing, a refutation, an ack accepted for a sequence number.

## 6. Checks and the bugs planted for them

Every check gets a `dstbugs`-tagged switch (`bug("name")`, `DSTBUG`, as raft
and rosedb), shown to make it fail before any sweep counts as a baseline.

| # | Check | When | Planted bug that must trip it |
|---|---|---|---|
| C1 | Per observer and subject, (incarnation, state) only moves forward: higher incarnation, or same incarnation with Alive < Suspect < Dead/Left; except a reap or a reclaimed address | every step | `alive-equal-inc`: aliveNode accepts an alive at the *same* incarnation over suspect/dead |
| C2 | A node that hasn't left never holds itself non-alive | every step | `suspect-self`: suspectNode marks itself suspect instead of refuting |
| C3 | A refutation's incarnation is above the accusation's | at each refute (hook) | `refute-no-bump`: refute reuses the accused incarnation |
| C4 | Left only by leave: X held as Left anywhere means some process of X issued its leave at that incarnation | every step | `dead-as-left`: mergeState turns a remote Dead into Left |
| C5 | Convergence: within bound B of the recovery phase starting, every running node's view is exactly the running, not-left nodes, all alive, with the same incarnation and meta, and stays so | recovery, timed | `refute-no-broadcast`: refute updates state but queues nothing |
| C6 | Completeness: a node lost for good (or down longer than D) is marked dead by every live node connected to the rest within D | timed | `confirm-stops-timer`: Confirm stops the suspicion timer and never resets it |
| C7 | Suspicion floor: a node declares X dead from its own suspicion only after the configured minimum suspicion time on its own clock | at timer fire (hook) | `suspicion-elapsed-twice`: Confirm subtracts the elapsed time twice (dropping the `min` clamp alone would never show: Confirm stops counting at k, where the formula gives exactly `min`) |
| C8 / G1 | Accuracy in the envelope: in a seed whose faults stay inside the gray envelope (no crash or partition; link loss ≤ 5%; RTT with slow-link delay ≤ `ProbeTimeout`/2; stalls ≤ 50ms; pauses < half the minimum suspicion time; `IndirectChecks` ≥ 2 or TCP pings on), no live node is ever marked dead | every step | `no-indirect-relay`: handleIndirectPing never forwards the ack |
| C9 | Events: per node, Join/Leave alternate per name starting with Join; the members the events imply equal `Members()`; `NotifyUpdate` only for a member | each event, end | `join-on-suspect`: NotifyJoin also fires on Suspect → Alive |
| C10 | No resurrection: once every live node held X as left, no node holds X alive again unless X started a new process | every step | `alive-overrides-left`: aliveNode accepts an equal incarnation over Left |
| C11 | User state converges: every running node's LWW map equals the model's latest writes within bound B | recovery, timed | `pushpull-drops-userstate`: the initiator drops the remote user state |
| C12 | Leave: when `Leave` returns nil and the node stays reachable, every connected node marks it Left (not Dead) within B; and once `Leave` returns, with or without error, the node holds itself Left | timed / hook | `leave-from-empty`: Leave's dead message has an empty From (others mark it dead) |
| C13 | UpdateNode: once it returns (any result), the local node's meta is the new meta; after nil, every node gets it within B (covered by C5) | at return | `update-skips-local`: UpdateNode broadcasts without updating local state |
| C14 | `SendReliable`/`SendBestEffort`: messages arrive intact, only at the named node; a `SendReliable` that returned nil to a target that stayed up and connected arrives | end | `reliable-drops-tail`: sendUserMsg writes a truncated buffer |
| C15 | Acks: a direct probe of X that `NotifyPingComplete` reports came from X (the ack payload names the responder) | each ping completion | `ack-any-seq`: invokeAckHandler accepts an ack for seq-1 |

Bounds B and D are computed per seed from the drawn config and size n, e.g.
D ≈ 2·n·ProbeInterval·AwarenessMax + SuspicionMaxTimeoutMult·min +
a few gossip intervals, with slack; each sweep also reports the measured
maximum so the bounds can be tightened with evidence rather than guessed.
Before blaming memberlist for a bound violation, check the bound against the
drawn configuration first (raft's lesson: early failures are mostly harness
timing).

Coverage (`h.Expect`): node declared dead; false suspicion refuted; indirect
probe succeeded; nack received; TCP fallback succeeded; suspicion confirmed
by others; restarted node rejoined and refuted; graceful leave seen as left;
partition merged by the agent's reconnect; meta update propagated; user
write delivered only through push-pull; seed in the gray envelope.

Not hard checks (reported as counts): false-death rate and time to detect,
per config, to compare Lifeguard settings.

### As built (phase 2)

Files: `dst_cluster_test.go` (cluster, per-seed knobs, processes),
`dst_agent_test.go` (the Serf-like agent), `dst_workload_test.go`
(workload and the Delegate/PingDelegate model), `dst_checks_test.go` (C1 to
C5, C9 to C11, C14), `dst_accuracy_test.go` (C7, C8 and the envelope),
`dst_test.go` (sweeps and the envelope report), `dst_bugs_test.go` (plants),
`dst_s4_test.go` (S4). Hooks into memberlist go through `dsthooks.go`, an
unexported `Config.dstHooks` (no API change, nil in production), wired in
by `.dstmigrate/manual.py`, as are the plants:

- `changed`: after a node-map entry changes or is reaped;
- `refuted`: at each refutation;
- `declared`: when a suspicion times out.

Checks that read node maps run at each change rather than at every step:
it is the same check, since nothing else writes the map, and it made the
sweeps 5x faster.

| # | As built | Plant (`-tags dstbugs`) | Caught |
|---|---|---|---|
| C1 | as designed (Dead and Left both terminal at one incarnation) | `alive-equal-inc` | 4 of 4 seeds |
| C2 | as designed | `suspect-self` | 3 of 4 |
| C3 | as designed | `refute-no-bump` | 4 of 4 |
| C4 | as designed (`leftAt`, lowest incarnation a process of X left at) | `dead-as-left` | 1 of 4 |
| C5 | timed from the start of recovery, bound B logged against the measured time; weakened under persistent gray (below) | `pushpull-skips-new` (the designed `refute-no-broadcast`, and a stuck-dead node, both healed by memberlist itself: a peer reaps the node after GossipToTheDeadTime and re-adds it as new. That is why C3 is a hook check of its own.) | 4 of 8 |
| C6 | in TestDSTLoss (losses only): each machine lost for good is held dead or forgotten by every process running when it went, within D = 2·n·ProbeInterval·AwarenessMax + the maximum suspicion timeout + 1s; polled, the detection time logged against D | `confirm-stops-timer` (a confirmation stops the suspicion timer for good) | 1 of 6 |
| C7 | at the timer: elapsed ≥ max(min, max − (max−min)·log(c+1)/log(k+1)), less 1ms rounding and 0.2% clock rate | `suspicion-early` (the timer's first timeout halved) | 3 of 4 |
| C8 | strict accuracy inside the envelope (below), checked at the end against the timeline | `false-deaths` (5% of acked probes suspect anyway, and a late timer kills a refuted node) | 1 of 9 |
| C9 | as designed | `join-on-suspect` | 3 of 4 |
| C10 | a process seen Left, then alive at a higher incarnation with no newer process. Counts only leaves at or above the name's highest incarnation so far (N2) | `merge-bumps-inc` (push-pull forges a refutation) | 3 of 4 |
| C11 | LWW map converges after membership does, required only where links allow push-pull (below) | `pushpull-no-userstate` | 4 of 4 |
| C12 | once Leave returns, the node holds itself Left | `leave-stale-inc` (Leave's dead message one incarnation old: S3's effect) | 2 of 4 |
| C13 | once UpdateNode returns, the local meta is the new one; an UpdateNode still blocked after B fails | `update-stale-inc` (S2's effect) | 3 of 4 |
| C14 | integrity (only made messages, only at the named node, a reliable one at most once); delivery of a nil-returning SendReliable only over links neither lossy nor slow, target up, not cut and same process for 2·TCPTimeout, no resets in the seed. Losses outside that are counted (S7) | `reliable-drops-tail` | 1 of 8 |
| C15 | the ack payload names the probed node; strict with S4's candidate fix on, counted upstream | `ack-any-seq` | 1 of 4 |

Plants run with the candidate fixes on, so a known upstream bug can't trip
a check before the planted one does.

**The accuracy envelope (C8, D5)** is the Lifeguard math over the seed's
drawn links and machines. A seed is inside if the expected number of false
deaths over the run is at most 1e-3, given:

- the chance a probe of j by i fails every way: the direct ping (both UDP
  directions, delays inside ProbeTimeout), the TCP fallback (protocol ≥ 3
  on both, any segment loss or reset counted fatal) and all k indirect
  probes;
- the chance the suspicion then isn't refuted in time: all λ =
  RetransmitMult·⌈log10(n+1)⌉ transmissions of the suspect or the
  refutation lost, or the refutation's epidemic missing a node that holds
  the suspicion (residue about e^(−λ·n/(n−1)·(1−p))).

Relays and push-pull are ignored, so the envelope is conservative. Pauses,
crashes, cuts and young or departed processes excuse a single declaration,
from the timeline (L2).

Two harness lessons shaped it:

1. A first, cruder envelope ("most links good") failed on Gray seed 9. A
   refutation with λ = 3 spent all three transmissions on a UDP-blocked
   link and a 10%-loss link, which is Lifeguard behaving as designed.
2. On Gray seed 19, a node on clean links missed a refutation that 28
   random gossip sends never reached: the epidemic residue, about 1%
   there. Hence its term.

**Timeouts raised to the network, and the envelope (50 seeds per class,
`DST_REPORT=1 go test -run TestDSTEnvelopeReport`, quick configuration):**

| Class | Timeouts raised | Inside the envelope | Raised and inside | C5 weakened / not required | C11 not required |
|---|---|---|---|---|---|
| Network | 12 (24%) | 23 (46%) | 7 of 12 | 0 / 0 | 0 |
| Gray | 0 | 16 (32%) | 0 of 0 | 0 / 1 | 4 |
| Everything | 12 (24%) | 9 (18%) | 4 of 12 | 1 / 1 | 3 |
| Smoke, Crashes, Partitions, Pauses (20 seeds) | 0 | 100% | | 0 / 0 | 0 |

**What the raises are.** The harness raises ProbeTimeout to the seed's
p99 RTT, 2·(MinLatency + 4.6·MeanLatency). It then raises ProbeInterval to
at least 2·ProbeTimeout, and TCPTimeout to at least 5·RTT.

**Why raises happen.** Raises happen only where Network's latency draws
exceed the Local config's timeouts. That is memberlist's documented
operating condition: ProbeTimeout ≥ RTT.

**Raises don't push seeds out.** 58% of raised Network seeds are inside
the envelope, against 46% of all Network seeds. Seeds fall outside on loss
and gray links, not because of the raise.

**Share inside the envelope.** Gray is at the D5 floor (32%) and
Everything below it (18%), as compounding faults would put it. Widening
the Gray draws, so more seeds are mild, is a go-dst-kit change and is
proposed, not made (section 8).

**C5 and C11 under persistent gray.** Slow links and slow machines outlast
the faults, so some seeds stay out of contract in recovery. In those seeds
a link is slower than ProbeTimeout, or a node runs protocol 2 with no TCP
fallback, so probes keep failing.

C5 then weakens to "the member set is right", and drops only if the
recovery-phase model expects false deaths. Gray seed 48 expects 371:
node5, on protocol 2, can never probe node6. C11 needs the links fast
enough for push-pull (3 round trips within TCPTimeout) to connect the
cluster. Its bound grows with that graph's diameter and minimum degree.
Each such seed is logged and counted, and the table above shows how rare
they are.

**Harness lessons (none a memberlist finding):**

| # | Symptom | Cause | Fix |
|---|---|---|---|
| H1 | Network seed 4: C5 after a 40ms latency spike | the Local config's 20ms ProbeTimeout against a 40ms one-way latency: out of the documented contract | timeouts raised to the network (above), counted |
| H2 | C10 fired on every plant | the check tracked "everyone holds X left", which a fast restart invalidates | per-observer Left → alive at a higher incarnation, with leaves attributed by incarnation |
| H3 | C15 fired in the default build | a real bug: S4 | counted upstream, strict with the fix |
| H4 | C14 on a 254ms slow link | the receiver's stream read timed out: S7, not a broken promise of the harness's making | delivery required only over fast links |
| H5 | C8 on Smoke seed 12, no faults | a process that had left and shut down kept its suspicion timer (N1) | declarations by shut-down processes ignored, counted |
| H6 | C8 after a refutation never arrived | the envelope's model missed the retransmit limit and the epidemic residue | the model above |
| H7 | C11 on Gray seed 20 | every push-pull of one node timed out on slow links | C11 conditioned on push-pull-capable links |
| H9 | first full tier: C8 on Partitions/AgentOff seed 18 | a suspicion started at a third node cut off from the accused, then spread | any cut touching the accused or the suspecter excuses |
| H10 | first full tier: Loss seed 2, "workload too slow" | C6 slept until D, which at WAN full scale outlasts the recovery phase | C6 polls |
| H11 | first full tier: Gray/Everything seed 19 | 10M-step limit at t=15m | full tier gets 100M steps |
| H12 | baseline: C13 in Crashes, Loss, AgentOff, Everything (9 seeds) | the watchdog held UpdateNode calls of processes crashed, killed or lost mid-call | skipped, but a call blocked for more than B before its process died still fails; counted ("C13 relaxed") |
| H13 | baseline: C8 in Partitions seed 87 | memberlist merges push-pull's stale Dead as a suspicion, so an excused partition's declarations travel on for a push-pull interval | excuse window plus one push-pull interval; counted when it alone excuses ("C8 relaxed") |
| H14 | baseline: C5 in AgentOff seed 97 | the D4 isolation limit counted on GossipToTheDeadTime (N3) | limit = the minimum suspicion timeout |
| H8 | a node's workload never ran | the actions loop started before the fault phase and exited | wait for the fault phase |

## 7. Bugs suspected from reading the code (before any sweep)

Written down on 2026-11-27, before any simulation ran, from the code and
memberlist's own tests only.

| # | Suspicion | Confidence | How a test would show it |
|---|---|---|---|
| S1 | **`Node.State` is never maintained.** `nodeState` embeds `Node` and declares its own `State`, which shadows `Node.State`; every update writes the outer field, so `Members()`, `LocalNode()` and the `Node` passed to `NotifyJoin`/`NotifyLeave`/`NotifyUpdate` always say `StateAlive` (0), even for a node that left or failed. A user can't tell leave from failure through the documented field. | High (by inspection) | Unit test: NotifyLeave for a left node and a failed node; both show StateAlive. |
| S2 | **UpdateNode loses its update when a refutation races it.** It draws `nextIncarnation()` (K) outside `nodeLock`; a refute in between takes K+1 and sets the local incarnation to K+1; UpdateNode's `aliveNode` then bails ("strictly less and this is about us"): the new meta is never applied or sent, its notify channel never fires, so UpdateNode times out, or **blocks forever with timeout 0**. Two concurrent UpdateNode calls do the same to the one that drew the lower incarnation. | Medium (narrow window, reachable with lock interleavings) | C13; a scripted DST test with a suspicion of the local node during UpdateNode. |
| S3 | **Leave can silently not leave.** Same pattern: Leave reads its incarnation N, releases the lock, then calls `deadNode` with N; a refute in between (incarnation N+1) makes `deadNode` drop it as old. Leave sets `leave=1` but nothing is broadcast and the node stays Alive; it times out, and from then on it ignores alives about itself but still refutes suspicions (suspectNode doesn't check hasLeft), so after Shutdown it is seen as *failed*, not left. | Medium | C12 second clause. |
| S4 | **Acks aren't bound to the probed node, and sequence numbers restart at 0 on restart.** An ack carries only `SeqNo`; after a restart the counter starts again, so a delayed ack meant for the old process's probe of W can complete the new process's probe of X (a dead X looks alive). Same for the relayed ack in indirect probes. | Low to medium (needs a datagram outliving a short restart; go-dst-kit's downtimes go down to 10ms) | C15. Candidate fix: a random initial sequence number. |
| S5 | **No re-merge after a long partition** without a rejoining user (section 1). | High; expected behaviour | Scenario test, documented, not a bug. |
| S6 | **Data race on returned nodes.** `Members()` and `LocalNode()` return pointers into the node map that `aliveNode` later rewrites under the lock (Addr, Port, Meta, versions); a caller reading them races with memberlist. | Medium | A `-race` test on the real World. |
| S7 | **`SendReliable` overpromises.** "Delivery is guaranteed if no error is returned", but it returns once the bytes are written to the socket, with no acknowledgement: a receiver that crashes or a connection reset after the write loses the message. | High as a doc/contract mismatch | C14, with a kill right after the write. |
| S8 | Refutations are queued under the key `me.Addr.String()` while other broadcasts about the node use its name, so a refute doesn't invalidate a queued name-keyed alive or dead about itself (both keep being gossiped). Harmless while incarnations order them; noted as a smell. | Low | Possibly via C1/C10. |
| S9 | A push-pull arriving between `newMemberlist` starting its listeners and `setAlive` can create the local node's entry from the remote's view (state Dead, remote's meta); harmless with the same address, but with a changed address `setAlive` hits "Conflicting address" and the node starts with itself not alive. | Low (address changes are out for now) | Later scenario. |

### Status after phase 2 (historical; the summary at the top is current)

- **S4: confirmed, a real upstream bug.**
  - *Seen:* in a sweep (TestDSTEverything seed 14 completed a probe of
    node3 with node2's ack).
  - *Isolated:* `TestStaleAckAfterRestart` (`-tags dstbugs`). A pings B
    while B is paused. A is killed and restarted, and its new process
    pings C, which runs no memberlist at all. B resumes and acks the old
    ping, with the same sequence number, 1.
  - *Upstream:* A's Ping of C succeeds on 10 of 10 seeds.
  - *With the candidate fix* `fix-random-seq` (sequence numbers start at
    random): 0 of 10.
  - *Effect:* a dead or absent node looks alive for a probe. Lifeguard
    tolerates one such probe, but it delays failure detection, and it
    happens with any restart quicker than a peer's pause.
  - *Frequency:* in the quick sweeps it occurs about once per 20
    Everything seeds.
  - *Upstream draft:* section 11; nothing is posted.
- **S7: confirmed, a doc/contract mismatch with a real loss.**
  - *The promise:* SendReliable's doc says "Delivery is guaranteed if no
    error is returned".
  - *The connection:* sendUserMsg opens a fresh TCP connection to the
    target (`DialAddressTimeout`, TCPTimeout) and makes one `conn.Write`
    of the label header, the userMsg type, the msgpack header and the
    payload. It returns its result and closes. No reply is ever read.
  - *What happens to the write:* `Write` returns nil as soon as the bytes
    are in the sender's socket buffer.
  - *The receiver:* `handleConn` gives the whole exchange one deadline,
    TCPTimeout from accepting the connection, covering the label read and
    the message read. If the bytes come later, it logs "failed to receive
    and remove the stream label header: … i/o timeout" or "failed to
    receive", closes, and the message is dropped. The sender has already
    returned nil, and the reset its bytes draw arrives after that.
  - *When bytes come late:*
    - a lost segment: TCP retransmits after at least 200ms, doubling;
      seen in Gray seed 9 on a 10%-loss link with TCPTimeout 200ms;
    - a slow link;
    - the sender stalling between connecting and writing (GC, CPU);
    - the receiver stalling after accepting.

    With the default timeouts (1s Local, 10s LAN) it takes several lost
    segments in a row, or a long stall, but every one of these is inside
    the fault contract.
  - *Isolated:* `TestReliableLostAfterStall` (`-tags dstbugs`). A's
    sending goroutine stalls for 2×TCPTimeout after connecting. Upstream,
    SendReliable returns nil and B never gets the message, on 10 of 10
    seeds.
  - *Candidate fix* `fix-reliable-ack`: B writes a one-byte ack after
    handing the message to its delegate, and SendReliable waits up to
    TCPTimeout for it. With it, SendReliable reports an error on 10 of 10
    seeds. As a wire change, upstream would gate it on the protocol
    version. Correcting the doc alone would be the minimal fix.
  - *Sweeps:* the harness counts such losses and logs each one with its
    links and timeout. The baseline's counts go in section 12.
- **S1, S2, S3, S6, S8, S9:** no dedicated test yet. C12 and C13 have
  plants modelled on S3's and S2's effects, and none fired in the default
  build so far.
- **S10 (was N1): events after Shutdown wedge the node lock. A finding.**
  - *What:* after `Shutdown` returns, memberlist goroutines keep running
    and call the EventDelegate. They are suspicion timers, and packet and
    stream handlers already in flight (a push-pull merge, say).
    `ChannelEventDelegate` sends on its channel under the node lock and
    "will block until an event can be sent". An application whose reader
    stops at Shutdown therefore leaves a goroutine blocked with the node
    lock held, for good. The instance leaks, and any later call that takes
    the lock (`Members`, `NumMembers`, `LocalNode`) hangs.
  - *Why the pattern is natural:* half the reason is that
    ChannelEventDelegate's doc doesn't tell users to keep reading after
    Shutdown. Shutdown's own doc ("stop any background maintenance") also
    suggests nothing more will come.
  - *Rate (40 quick seeds each):*
    - Everything: 478 of 919 graceful Shutdowns (52%) were followed by at
      least one event, about 5 each: 2,388 events, of which NotifyJoin
      1,206, NotifyLeave 789 and NotifyUpdate 393.
    - Smoke: 69 of 995 (7%).
    - The baseline's totals ("N1: an event delivered after Shutdown",
      814 to 16,981 per class) count events, not Shutdowns.
  - *Evidence:* `TestEventAfterShutdownWedgesNodeLock` (`-tags dstbugs`).
    1. A's reader stops when Shutdown returns.
    2. A's running suspicion of B times out and sends NotifyLeave(B)
       under the lock.
    3. A later `NumMembers` on A waits on the lock for good, stuck on
       "lock (read)": 10 of 10 seeds.

    Hand-broken with the reader kept alive: B is marked dead after
    Shutdown on 10 of 10, nothing wedges, and the test fails as it
    should. In the sweeps, nodeLock is never held blocked, by
    construction: the harness's EventDelegate is a direct call.
  - *Candidate fixes* (`dstfixes.go`, each behind a switch; the default
    build delivers events exactly as upstream). `TestEventAfterShutdownWedgesNodeLock`
    runs each in two scenarios, 10 seeds each. *Natural* is the one
    above. *Forced* forces the check-then-act race: the NotifyLeave(B)
    delivery itself, at a `notifying` hook past any check, starts A's
    Shutdown, waits until it has begun, then delivers.

    | Switch | What | Natural | Forced |
    |---|---|---|---|
    | (upstream) | | wedges 10/10 | wedges 10/10 |
    | `fix-s10-check` | skip an event once Shutdown has begun (atomic check at the site) | holds | **wedges 10/10**: a delivery past the check still blocks |
    | `fix-s10-lock` (the coordinator's (a)) | Shutdown sets `closing` under nodeLock; every delivery checks it under nodeLock | holds | holds |
    | `fix-s10-unlock` (b) | queue under nodeLock, deliver after the unlock, in order, under an event lock of its own | holds | holds |

    Hand-broken:
    - `closing` set outside the lock: the forced race wedges, 10/10.
    - `unlock` delivering in place: both scenarios wedge, 10/10.
  - *Which to keep: a trade-off, not a clear winner.* Both hold against
    the forced race; each has a cost the test doesn't show.
    - (a) `fix-s10-lock`: nothing is left blocked. The node lock already
      serializes the flag with every delivery: a delivery in progress
      holds the lock, so Shutdown returns only after it (its reader still
      running), and none starts after it. Its cost: Shutdown now takes
      the node lock, so a Shutdown called from inside an event callback
      (which runs under that lock) deadlocks. Upstream it doesn't:
      upstream Shutdown never takes the node lock.
    - (b) `fix-s10-unlock`: the node lock is free, and callbacks run
      outside it, so a callback may even call `Members()`, which upstream
      deadlocks. Its cost: a delivery to a stopped reader still blocks its
      goroutine for good, and later deliveries queue behind it on the
      event lock. It leaks goroutines instead of hanging the API.
    - Any fix that makes Shutdown wait for an in-flight delivery deadlocks
      when Shutdown is called from inside that delivery. Closing the leak
      means waiting, and keeping Shutdown-from-callback safe means not
      waiting.
- **N2 (documented-shape limitation):** incarnations aren't persisted. A
  new process that leaves before it caught up with its predecessor's
  incarnation can be overridden by the predecessor's alive, still in
  gossip or in another node's push-pull. Peers then see it alive, and
  later failed rather than left. Found under the harness's fast
  restart-then-leave churn (a restart, then a leave 300ms later).
  Classified as out of what memberlist promises; C10 excludes such leaves
  and counts them.
  - **Its user-visible impact (round 3, TestDSTJoinFlood):** with
    push-pull off, an observer keeps a restarted node's old metadata
    indefinitely.
    - Seed 37: node21's process at boot 11 announces meta "11:0" at
      incarnation 1, the same incarnation its predecessor used. An
      observer still holds "10:0", 41.6s into recovery, and it doesn't
      change before the bound.
    - An alive at an equal incarnation is ignored, and without push-pull
      the new process never sees the stale entry to refute above it.
    - It happened in 6 of the sweep's 200 seeds, held 30–58s and still
      held at the bound. Metadata is where Consul and Serf put tags and
      roles. Draft in §11.
    - With push-pull on, the entry clears only when that observer and the
      node push-pull with each other. That took longer than C5's bound in
      3 more seeds (73, 78, 158).

- **N3 (doc gap):** GossipToTheDeadTime's doc says "we will still try
  to gossip to it. This gives it a chance to refute." The chance exists
  only while a dead broadcast about the node is still queued.
  - *Trigger:* a quiet cluster (no other broadcasts pending), and every
    dead broadcast spent during the partition. Each is sent λ times to
    random peers within a few gossip intervals.
  - *What follows:* after the heal nothing reaches the side declared
    dead. `gossip()` returns when nothing is queued, dead nodes aren't
    probed, and push-pull picks live peers. Without an external Join
    (Serf's reconnect), the split stays.
  - *Seen:* the baseline's AgentOff seed 97. A 3.05s partition split 5
    nodes 2/3 and both sides declared the other dead; 62s into recovery
    they were still split.
  - *Consequence for the checks:* a split heals on its own only from an
    isolation shorter than the minimum suspicion timeout. D4's
    "suspicion + GossipToTheDeadTime" was too generous, and the
    coordinator accepted the correction.

## 8. Library gaps in go-dst-kit

In `~/projects/go-dst-kit-memberlist` (branch `adopt/memberlist`), each
generic, composable and tested with laws; nothing memberlist-specific.

| # | Gap | Why memberlist needs it | Priority |
|---|---|---|---|
| L1 | **UDP on gray links**: a slow link delays its datagrams; a lossy link loses them (no retransmission, unlike TCP); drawn from the same per-link draws, so TCP and UDP on one link degrade together. | Today UDP ignores `Links`, so `Faults.Gray` can't touch memberlist's probes, which is Lifeguard's whole subject. | Required |
| L2 | **A fault timeline** the test can query: per machine up/down/paused/slow intervals, per directed pair cut intervals, each link's drawn behaviour (simnet's `Link` exposed through the Harness). | Accuracy and completeness checks are conditional ("X was up and reachable throughout", "the seed stayed in the envelope"); without it the harness would re-derive the nemesis's decisions. | Required |
| L3 | **IP-named hosts get `*net.TCPAddr`/`*net.UDPAddr`** addresses (listeners, conns, ReadFrom). | `ln.Addr().(*net.TCPAddr).Port` is idiomatic Go; keeps NetTransport unedited. | Recommended, small |
| L4 | **UDP-only blackholes** on some links (a firewall or security group dropping UDP while TCP flows), as a Gray share. | memberlist's TCP fallback ping exists for this case. | Recommended, small |
| L5 | Datagrams above an MTU are fragmented, each fragment lost independently. | Users raise `UDPBufferSize`; big compound gossip packets would be lost more. | Later |
| L6 | dstmigrate gaps found while migrating. | As with raft (11 gaps) and rosedb. | As found |
| L7 | Proposed, not built: **milder Gray draws more often** (e.g. a share of Gray seeds with only one or two of slow links, lossy links, UDP blocks, slow machines), so more seeds sit inside an accuracy envelope (D5: Gray is at 32%). | Strict accuracy checks need seeds where gray failure is present but survivable. | For the coordinator |

Not needed: a swarm time scale (the config's time scale does it, section 4),
disk or fault-point work.

## 9. Tests, tiers and cost

- Quick tier (after each change, under a minute with `GOMAXPROCS=4`): Local
  base at s = 1/5, 20 seeds each of smoke (scheduling only), crashes,
  partitions; plus the plant checks.
- Full tier (before commits, in the background): every base, every fault
  class including gray and loss, 200 seeds.
- Plants: `TestDSTChecksCatchBugs` (`-tags dstbugs`), one sub-test per
  switch, asserting the right check fails on some seed among N and the
  correct build passes the same seeds.
- Suspected bugs: a dedicated test each, failing on upstream, passing with a
  `fix("...")` switch on, in the `dstbugs` build so the default build stays
  green.
- Sweeps longer than about 5 minutes are announced to the coordinator first.

**Agent off (D4).** TestDSTAgentOff runs crashes, partitions and pauses
with no reconnect, keeping retry-join at boot. C5 stays strict whenever
no cut or pause outlasted min suspicion + GossipToTheDeadTime/2. Longer
isolations are S5, counted: 1 of 20 quick seeds.

**Full tier** (`DST_FULL=1 go test -run TestDSTFull`, about 20 minutes):
every base (local, LAN, WAN), scale up to 1, the 9 fault classes (Smoke,
Crashes, Partitions, Network, Pauses, Gray, Loss, AgentOff, Everything), a
60s fault phase and 15 minutes of recovery. The first run (2026-11-28,
20 seeds per class) found three harness issues (H9–H11) and no memberlist
failure. Every seed passes after the fixes.

As built: the quick tier is `go test -run '^TestDST(Smoke|Crashes|Partitions|Network|Pauses|Gray|Everything)$' .`
(Local base, s ≤ 1/5, 20 seeds each, 1 to 2 minutes at GOMAXPROCS=4), and
`go test -tags dstbugs -run '^(TestDSTChecksCatchBugs|TestStaleAckAfterRestart)$' .`
(about 40s). Replay: `go test -run '^TestDSTGray$' -dst.seed=N -dst.v .`.
Build against go-dst-kit through an uncommitted `go.work`
(`use . ../go-dst-kit-memberlist`). Upstream's tests need 127.0.0.N aliases,
so locally only some run; the full suite runs in Docker at checkpoints.

## 10. Decisions

Approved by the coordinator, 2026-11-27:

- **D1** Docker (`golang:1.25`) for upstream's suite, at checkpoints only
  (after the migration, before each merge), announced like a long sweep;
  everyday: compare the migrated suite's failures with the unmigrated
  baseline.
- **D2** Optional `WorldTransport`; `Transport` unchanged.
- **D3** Build L1, L3, L4 in the worktree, laws tested both ways, existing
  seeds unchanged with the features off (own streams, draws last). L2 with
  a minimal API, reviewed first: `m.Downtime()`, `m.Pauses()`, `m.Slow()`,
  `h.Cut(from, to)`, `h.Link(from, to)`, `Interval{From, To}` (To zero
  while open), proven faithful both ways (`[timeline-is-faithful]`).
- **D4** The Serf-like agent is harness, not system under test: minimal,
  modelling only what Serf documents (retry-join; reconnect to failed
  members at Serf's default interval and timeout, drawn per seed).
  Convergence after long partitions depends on it; checks for partitions
  shorter than suspicion + `GossipToTheDeadTime` must hold with it off, so
  some seeds run without it. No reported bug may depend on a quirk of it.
- **D5** Strict accuracy only inside the per-seed envelope (derived from
  the Lifeguard math), counts outside; report the share of seeds inside;
  under about 30%, widen the gray draws, or the check is near vacuous.
- S7 (`SendReliable`): check the doc's exact wording before calling it a
  bug; "delivered to the peer's socket" may be all TCP promises.

### Originally proposed (for the record)


- **D1. Upstream suite on the real World.** It needs loopback aliases
  127.0.0.2+ (`make subnet` runs `sudo ifconfig lo0 alias ...` on macOS; not
  set up on this machine). Options: (a) run the suite in a `golang:1.25`
  Docker container, where all of 127.0.0.0/8 routes (Docker is available;
  needs pulling the public image; proposed); (b) Prince runs `make subnet`
  once (aliases last until reboot); (c) run only what passes without them and
  compare against the unmigrated baseline (same failures before and after).
- **D2. Transport API**: optional `WorldTransport` interface (proposed) vs
  changing `PacketCh`/`StreamCh` to `dst.Chan` as raft did.
- **D3. Library gaps L1 to L4**: OK to build all four in the worktree?
- **D4. The agent**: a Serf-like reconnect/retry-join around memberlist is
  part of the system under test for convergence (otherwise S5 makes
  convergence after long partitions impossible by design).
- **D5. Envelope-conditioned accuracy (G1)**: strict "no false death" only
  inside a per-seed envelope, counts outside it. The per-probe false-death
  chance inside it is around 1e-8 by the arithmetic (direct ping lost ~10%,
  all of ≥2 relays failing ~4%, TCP fallback failing ~1%, no refutation
  before the minimum suspicion time ~1e-3), so a few hundred probes per seed
  keep false failures near 1e-5 per seed.

## 11. Upstream drafts (not posted)

Drafts only. Nothing goes to hashicorp/memberlist from this work.

### S4: an ack meant for a node's previous process completes its new process's probe

**Summary.** `ackResp` carries only a sequence number. A process's
sequence numbers start at 0 (`Memberlist.sequenceNum`), so after a quick
restart a delayed ack for one of the previous process's probes matches the
new process's probe with the same number. If that probe is of another
node, the other node is reported alive: `Ping` returns success, and
`probeNode` skips the suspicion, though the probed node may be dead.

**Reproduction.** `TestStaleAckAfterRestart` in
`prince776/memberlist@dst`, `dst_s4_test.go`, using go-dst-kit's simulated
network, so it is deterministic per seed. Three machines:

1. A pings B while B is paused (a GC or VM stall). The ping waits in B's
   socket.
2. A's process is killed and restarted.
3. The new process pings C, a host with no memberlist running.
4. B resumes and acks the old ping, sequence number 1.

On upstream, A's `Ping` of C succeeds on 10 of 10 seeds. With the
candidate fix, it fails on all 10, as it must.

**How often.** In randomized simulation (crashes, kills, pauses,
partitions, loss, gray links), a probe completed by another node's ack
occurs about once per 20 seeds of the combined fault class.

**Impact.** A failed node can look alive for a probe interval, delaying its
detection. Lifeguard tolerates a single missed suspicion, so the effect is
one round of delay, not a stuck member. Indirect-probe relays (their own
sequence numbers) have the same exposure.

**Candidate fix.** Start each process's sequence number at a random value
(`m.sequenceNum = rand.Uint32()` in `newMemberlist`), making a collision
across restarts about 2^-32 per stale ack. A stronger fix would bind the
ack to the probed node (echo the target's name in `ackResp`), but that is
a wire change.

### S10: events delivered after Shutdown can wedge the node lock

**Summary.** After `Shutdown` returns, memberlist goroutines still running
keep calling the EventDelegate: suspicion timers, and packet and stream
handlers already in flight (a push-pull merge, say). Events are delivered
while the node lock is held. With `ChannelEventDelegate`, which "will block
until an event can be sent", an application that stops reading its channel
at Shutdown leaves a goroutine blocked holding the node lock for good. The
instance leaks, and a later `Members`, `NumMembers` or `LocalNode` on it
hangs. Neither Shutdown's doc ("stop any background maintenance of network
activity") nor ChannelEventDelegate's tells users to keep reading after
Shutdown, so stopping there is natural.

**How often.** In randomized simulation, 52% of graceful Shutdowns under
the combined fault class were followed by at least one event, about 5
each.

**Reproduction.** `TestEventAfterShutdownWedgesNodeLock` in
`prince776/memberlist@dst`, `dst_s10_test.go`, with go-dst-kit's simulated
network, so it's deterministic per seed. With the reader stopped at
Shutdown, a later `NumMembers` wedges on 10 of 10 seeds.

**Proposed fix.** Deliver events after releasing the node lock:
1. Queue them under the lock and deliver them after the unlock, in order,
   under a separate event lock.
2. Document on `ChannelEventDelegate` that the channel must be drained
   until the Memberlist is no longer used, Shutdown included.

The fix holds, 10 of 10 seeds, including with the race forced where a
delivery is past every check when Shutdown begins. Callbacks then also run
outside the node lock, so a delegate may call `Members()`, which
deadlocks today.

**Alternatives considered.**
- *Skip events once Shutdown has begun* (an atomic check at the delivery
  site). It is check-then-act, and the forced race still wedges it on 10
  of 10 seeds.
- *Shutdown sets a closing flag under the node lock, checked at each
  delivery.* It also holds, and leaves nothing blocked. But Shutdown then
  takes the node lock, so a Shutdown called from inside an event callback
  (which runs under that lock) deadlocks, where today it doesn't.

The proposed fix trades that for a goroutine that stays blocked on a
reader that stopped, and the doc line covers it.

### S7: SendReliable can return nil for a message the receiver drops

**Summary.** `SendReliable`'s doc says "Delivery is guaranteed if no
error is returned". It returns as soon as `conn.Write` has buffered the
message on a fresh TCP connection, and nothing acknowledges it. The
receiver (`handleConn`) gives the whole exchange one deadline, TCPTimeout
from accepting the connection. If the bytes arrive later, its read fails
("failed to receive and remove the stream label header: … i/o timeout"),
and it closes the connection and drops the message. The sender has
already returned nil. The reset its bytes draw comes back after that.

Bytes arrive late when:
- a segment is lost (TCP retransmits after at least 200ms, doubling);
- the link is slow;
- the sender stalls between connecting and writing (GC, CPU);
- the receiver stalls after accepting.

**Reproduction.** `TestReliableLostAfterStall` in
`prince776/memberlist@dst`, `dst_s7_test.go`: the sending goroutine stalls
for 2×TCPTimeout after connecting. SendReliable returns nil and the
message never arrives, on 10 of 10 seeds.

**How often.** In randomized simulation, at full time scale:
- 88 per 200 seeds with gray links;
- 149 per 200 seeds with every fault class;
- a few with only crashes or pauses (2 to 6 per 200).

**Proposed fix.** Either one of these:
- Make it true: the receiver writes a one-byte acknowledgement once it has
  handed the message to the delegate, and SendReliable waits up to
  TCPTimeout for it, returning an error otherwise. With it, the
  reproduction gets an error on 10 of 10 seeds. It is a wire change, so it
  would be gated on the protocol version.
- Make the doc match: "nil means the message was written to the
  connection; it may still be lost if the receiver doesn't read it within
  TCPTimeout".

### N4: a reliable message to a node's old address reaches whoever holds it now

**Summary.** `SendReliable`'s doc says it will "target a user message at
the given node" and that "delivery is guaranteed if no error is
returned". The stream carries no name of its target, so the message goes
to whichever node answers at the target's last known address. When that
node has gone and another holds the address, the other node's
`NotifyMsg` gets the message. With fix S7's acknowledgement in place,
the sender would even get nil, because the wrong node acks it.

Address reuse is routine in Kubernetes, where a rescheduled pod's IP is
handed to another pod, and with any IP pool. Pings already check their
target's name ("Got ping for unexpected node"); user messages don't.

**Contract.**
- The docs promise delivery "to the given node": that is contract.
- That the receiver should check the name is our proposal, after what
  pings do.
- Best-effort messages (`SendBestEffort`, UDP) carry no name either. We
  propose nothing for them beyond documenting it.

**Reproduction.**
- **Real network:** `TestUserMessageToReusedAddressReal` in
  `prince776/memberlist@dst`, `dst_n4_test.go`, over real UDP and TCP on
  localhost. a and b join; b is shut down without Leave, and c starts on
  b's port before a notices; `a.SendReliable(b, …)` is delivered to c's
  delegate. Its core, against upstream's API:

  ```go
  a, _ := memberlist.Create(conf("a", 0))
  b, _ := memberlist.Create(conf("b", 0))
  b.Join([]string{a.LocalNode().Address()})
  bNode := *findMember(a, "b")  // a copy of a's view of b
  port := int(b.LocalNode().Port)
  b.Shutdown()                  // no Leave: a still holds b alive
  c, _ := memberlist.Create(confWithDelegate("c", port, recorder))
  a.SendReliable(&bNode, []byte("for b"))
  // recorder (c's Delegate.NotifyMsg) receives "for b"
  ```
- **Simulated:** `TestUserMessageToReusedAddress` misdelivers in 5 of 5
  seeds.
- **Seen in randomized simulation,** where nodes move between addresses
  as Kubernetes does:
  - a misdelivered reliable message in 1 of 100 seeds;
  - 7 misdelivered best-effort datagrams in 300 seeds.

**Proposed fix.**
- `userMsgHeader` gains the target's name, encoded only when non-empty
  (`codec:",omitempty"`), so old receivers ignore it and old senders omit
  it.
- The receiver drops a message naming another node and returns an error,
  as it does for pings.
- Both reproductions pass with the fix: c gets nothing. With S7's
  acknowledgement as well, `SendReliable` returns an error.
- Mixed versions keep today's behaviour.

### N5: a probe's TCP fallback can dial with no timeout

**Summary.** `probeNode` gives the fallback ping the probe's deadline,
the probe's start plus the awareness-scaled ProbeInterval (#149). Its
dial timeout is `Until(deadline)`, and a zero timeout means none, as with
`net.Dialer`.
- **When the deadline is exactly now:** the direct wait ends when the ack
  handler expires, which is the deadline exactly, whenever ProbeTimeout ≥
  the scaled ProbeInterval. The fallback then dials with no timeout, and
  the probe loop waits on it. For a host that lost power, that lasts until
  TCP gives up: minutes, with no node probed and no failure detected
  meanwhile.
- **When the deadline is just past:** a value just below zero fails the
  dial at once, which is #149's milder symptom.

On a real clock, `Until` rarely comes out exactly zero. Coarse clocks
make it likelier, and it is a latent hang either way.

**Contract.** None stated; a probe loop that can stall for minutes
contradicts the failure detector's documented role. Ours to propose: a
non-positive time left means the fallback is skipped.

**Reproduction.** `TestFallbackDialWithoutTimeout`
(`prince776/memberlist@dst`, `dst_fallback_test.go`). ProbeTimeout is
200ms and ProbeInterval 150ms, and b loses power. Upstream, a doesn't
suspect b within 10s in 5 of 5 seeds; every fallback started with exactly
0 left. Randomized simulation hit it in 2 of 20 seeds of a loss sweep.

**Proposed fix.** Either one of these:
- Treat time left ≤ 0 as expired in `sendPingAndWaitForAck`, and skip
  the dial.
- #149's own proposal: the fallback's deadline is ProbeInterval from its
  own start. With it, the reproduction suspects b within 2s in 5 of 5
  seeds.

### N6: UpdateNode waits for good on a meta no gossip packet holds

*Found by baseline v2 (§19); built in round 2 (§20). The contract below
is proposed by us.*

**Summary.** `UpdateNode` queues the node's new alive message and waits
for its broadcast to finish. Gossip fills each packet from
UDPBufferSize, less the compound, label and encryption overheads, and
`TransmitLimitedQueue.GetBroadcasts` skips a message larger than what is
left. Nothing else ever sends it.
- **The config:** meta near MetaMaxSize (512 bytes) makes an alive of
  about 550 bytes, which a 512-byte UDPBufferSize can't hold. memberlist
  accepts both settings, and says neither depends on the other.
- **With timeout 0:** `UpdateNode` never returns. The goroutine that
  called it is stuck until a later update or leave of the same node
  invalidates the broadcast.
- **With a timeout:** it returns "timeout waiting for update broadcast".
  Only push-pull spreads the new meta, and with push-pull off nothing
  does.

**Contract.** None stated. Ours to propose: `UpdateNode` returns once
its update is broadcast, or returns an error saying why it can't be.

**Reproduction.** `TestUpdateNodeMetaTooLargeForPacket`
(`prince776/memberlist@dst`, `dst_n6_test.go`). Two nodes run with
UDPBufferSize 512, and b sets 500 bytes of meta and calls
`UpdateNode(0)`. Upstream, it hasn't returned 15s later in 5 of 5 seeds.
With 100 bytes of meta it returns nil (the test's check against
vacuity). Randomized simulation hit it in 4 of 100 seeds of a cell, with
big state and the 512-byte buffer drawn together.

**Proposed fix (ours).** In `UpdateNode`, encode the alive, and return an
error when it won't fit a gossip packet, using gossip's own budget:
UDPBufferSize less the compound, label and encryption overheads. That is
`fix-meta-fits-packet`. With it, the reproduction returns the error at
once in 5 of 5 seeds.

The alternative is to validate at Create that a MetaMaxSize alive fits
UDPBufferSize. That would reject 512-byte buffers that work with small
meta, so the check at `UpdateNode` is the narrower one. A third option
is to keep the update and send it by push-pull only, which changes what
"broadcast" means and needs maintainers' input.

**The creation path, and what it costs (round 3).** Create accepts the
same oversized meta: `Delegate.NodeMeta` at setAlive, with no check
against UDPBufferSize. Every alive of such a node then carries a meta no
gossip packet holds, its refutations included. Its incarnation changes
spread by push-pull alone, and with push-pull off they never do. Peers
keep suspecting a node whose refutations don't arrive, or hold it at an
old incarnation.
- **Found by guided exploration** (§21, the join flood). The path is
  `88/@321390:1038224948625977791`, an unstruck fork from the #311
  progress level.
- **What happened:** 24 nodes, a 501-byte meta, a 512-byte buffer,
  push-pull on. node14 refuted 2.3s before the end. Its new incarnation
  had reached 2 of 23 peers by the end, and 5s later still hadn't reached
  the rest.
- **The fix is extended:** `fix-meta-fits-packet` now also makes Create
  (setAlive) refuse such a meta, with the same check as `UpdateNode`.
  `upstream-meta-fits-packet-create` turns off only that half, for its
  test.
- **The test:** `TestN6CreatePath` replays the path. It fails C19 with
  the creation half off, and passes with it on: Create refuses the meta,
  and the harness goes on with small meta.
- **The argument:** this is N6's strongest. A node with such a meta can't
  refute by gossip. Unlike UpdateNode, the node itself called no API that
  could have failed: its configuration was accepted.

### N7: a Join in flight keeps pushing state after Shutdown

*Found by round 2's hunt (§20, seed 51). The contract below is proposed
by us.*

**Summary.** `Join` tries its addresses in turn, each a push-pull with a
TCPTimeout dial. It checks nothing between them. If `Shutdown` runs
while it waits on a slow address, as when an agent's retry-join races
its own shutdown, the Join goes on through the rest. Each successful
exchange pushes the shut-down instance's node table, which is stale by
then. `pushPullNode` doesn't check either, so a periodic push-pull whose
tick fired just before Shutdown can also start after it. That path
follows from the code; the hunt's case was a Join.
- **In the hunt (seed 51):** the Join had also outlived a Leave just
  before the Shutdown. The stale table still held a node lost for good
  as alive. The receiver had already held it dead, and took it alive again,
  1.6s after every running process had detected the loss.
- **More generally:** a node that has shut down shouldn't speak. Its
  pushed state can revive the dead, advertise itself as alive again, or
  reintroduce old metadata.

**Contract.** None stated. `Shutdown`'s doc says it "will stop any
background maintenance of network activity". A Join the user started is
not background, but its later exchanges come after the user asked the
instance to stop. Ours to propose: once `Shutdown` has happened, no
exchange starts on the instance's behalf. An in-flight `Join` stops
before its next address and returns an error. After `Leave` alone it is
C20's contract and `fix-join-after-leave`'s.

**Reproduction.** `TestJoinInFlightAfterShutdown`
(`prince776/memberlist@dst`, `dst_n7_test.go`):
- b joins [a machine cut off from it, a], and shuts down 10ms in, while
  the first dial waits.
- Upstream, a learns b alive from b's push after the Shutdown, in 5 of 5
  seeds.
- With no Shutdown, a learns b in 5 of 5 (the test's check against
  vacuity).

**Proposed fix (ours).** `fix-join-in-flight`, and with it the
reproduction is 0 of 5. It has two parts:
- in `Join`'s loop, before each address: if the instance has shut down,
  return what was contacted so far, with an error;
- in `pushPullNode` itself, the same check, which covers the periodic
  push-pull too.

An exchange already under way when Shutdown comes is left to finish.

### N3: GossipToTheDeadTime's "chance to refute" needs a queued dead message

**Summary.** The doc says "GossipToTheDeadTime is the interval after which
a node has died that we will still try to gossip to it. This gives it a
chance to refute." But gossip only carries broadcasts still queued.
`gossip()` returns when nothing is pending, dead nodes aren't probed, and
push-pull picks live peers. A dead message is spent after λ =
RetransmitMult·⌈log10(n+1)⌉ transmissions, within a few gossip intervals.

So after a partition during which both sides declared the other dead,
nothing reaches either side once it heals, in a quiet cluster. The split
stays until something external calls Join (Serf's reconnect does).

**Reproduction.** The baseline's AgentOff seed 97 (5 nodes, LAN ×0.2): a
3.05s partition both sides declared, still split 62s into recovery.

**Proposed fix.** The doc says the chance exists only while a dead
broadcast about the node is still queued, and that healing splits needs a
rejoin (Serf's reconnect).

A behaviour change would be to keep gossiping dead nodes within
GossipToTheDeadTime even with nothing queued, or to re-queue a dead
message for them; that is beyond a doc fix.

### Draft: N2 — a restarted node's metadata can stay stale (not posted)

**Title:** With push-pull disabled, peers can keep a restarted node's old
metadata indefinitely, because incarnations restart.

**What happens:**
- A node's process restarts. Memberlist starts incarnations again (at 1),
  so the new process announces its alive, with its new Meta, at an
  incarnation its predecessor already used.
- A peer that holds the predecessor alive at that incarnation ignores the
  new alive: aliveNode drops an alive whose incarnation isn't higher,
  unless it's about the local node.
- Without push-pull (PushPullInterval 0), nothing shows the new process
  the peer's stale entry, so it never refutes above it. The peer keeps
  the old Meta. For Consul or Serf that means the old tags and roles.
- With push-pull on, it clears only when that peer and the node exchange
  state with each other.

**Reproduced:** deterministic simulation (go-dst-kit), 16–32 nodes, mass
restarts, push-pull off. In 6 of 200 seeds, a peer held a restarted
node's previous Meta for the rest of the run: 30–58s into recovery, at
the same incarnation the new process announced.

**Possible directions:**
- Persist the incarnation across restarts, or start it from a clock.
- Or treat an alive at an equal incarnation with different Meta as a
  conflict to resolve, not as old news.
- Or document that PushPullInterval 0 gives up metadata convergence
  across restarts.

## 12. The baseline

Plain exploration only (no guided search), the full tier: every base
(local, LAN, WAN, drawn per seed), time scale up to 1, a 60s fault phase
and 15 minutes of recovery, 200 seeds per class from seed 1, KeepGoing,
GOMAXPROCS=4. go-dst-kit c61037a (main, with L7: mild gray seeds).

### First run (memberlist 72d99c5): 13 failures, all harness

| Class | Failed | Seeds | Check | Cause | Fix |
|---|---|---|---|---|---|
| Crashes | 3 | 54, 89, 116 | C13 | the watchdog held UpdateNode calls of processes crashed or killed mid-call (H12) | skip calls of dead processes, still failing one blocked for more than B before its process died |
| Loss | 1 | 116 | C13 | same, a lost machine | same |
| AgentOff | 2 | 31, 54 | C13 | same | same |
| Everything | 3 | 26, 89, 181 | C13 | same | same |
| Partitions | 1 | 87 | C8 | a declaration downstream of an excused partition: push-pull's stale Dead, merged as a suspicion (H13) | excuse window plus a push-pull interval |
| AgentOff | 1 | 97 | C5 | dead broadcasts spent during a 3.05s partition; nothing crosses after the heal (H14, N3) | AgentOff limit: the minimum suspicion timeout |
| Smoke, Network, Pauses, Gray | 0 | | | | |

Each failing seed was replayed on the fixed harness and passes.

The disk filled for a few minutes during Pauses, but that class passed
200 of 200 with no I/O error, so it wasn't rerun.

### Confirmation run (memberlist 929eb4e): 0 failures

The fixes changed checks, so all 9 classes were rerun on the fixed
harness. This is the baseline as reported.

| Class | Failed | Sim / wall | Inside envelope | Timeouts raised | S4 | S7 losses | Events after Shutdown (S10) | Lost machines detected (C6) |
|---|---|---|---|---|---|---|---|---|
| Smoke | 0 | 53h20m / 12m45s | 200 | 0 | 0 | 0 | 814 | |
| Crashes | 0 | 53h20m / 15m34s | 200 | 0 | 0 | 3 | 1,472 | |
| Partitions | 0 | 53h20m / 13m41s | 200 | 0 | 0 | 1 | 3,455 | |
| Network | 0 | 53h20m / 8m03s | 101 | 28 | 0 | 0 | 13,498 | |
| Pauses | 0 | 53h20m / 7m25s | 200 | 0 | 0 | 2 | 1,525 | |
| Gray | 0 | 53h20m / 9m45s | 98 | 0 | 0 | 88 | 6,298 | |
| Loss | 0 | 53h20m / 3m43s | 200 | 0 | 0 | 2 | 2,696 | 386 of 386 |
| AgentOff | 0 | 53h20m / 7m22s | 200 | 0 | 1 | 6 | 4,493 | |
| Everything | 0 | 53h20m / 8m46s | 48 | 28 | 0 | 149 | 16,981 | |

S4 and S7 are counted occurrences, not failures: they're known upstream
bugs, which the checks count in the default build. S10's column counts
events, not Shutdowns (rates in section 7). "Inside envelope" is out of
200 seeds; the rest are outside it, and C8 isn't strict there.

**Relaxations.** Counts are seeds of 200 that lean on each, measured once
per seed by `DST_RELAX=… go test -run TestDSTRelaxationReport` on the
regenerated migration, 68cd9ac. That rerun of 5 classes × 200 seeds
also had 0 failures. No relaxation fires on more than 7% of a class's
seeds.

| Relaxation (mechanism) | Crashes | Partitions | Loss | AgentOff | Everything | Others |
|---|---|---|---|---|---|---|
| C13: an UpdateNode of a process that died mid-call (H12) | 14 | 0 | 2 | 14 | 12 | 0 |
| C8: excused only by the push-pull interval (H13) | 0 | 1 | 0 | 1 | 0 | 0 |
| C5 not required: isolated longer than the minimum suspicion timeout, agent off (H14, N3) | | | | 3 | | |
| C5 weakened or not required under persistent gray (out of contract) | 0 | 0 | 0 | 0 | 0 | 0 |
| C11 not required: links too slow for push-pull | 0 | 0 | 0 | 0 | 5 | Gray 4 |

**What the baseline finds in memberlist.** All four findings were
confirmed before or alongside the baseline, each with a dedicated test
that fails upstream and a candidate fix or a plan for one:

| # | Finding | Kind | Evidence |
|---|---|---|---|
| S4 | an ack for a restarted node's previous process completes its new process's probe of another node | bug | `TestStaleAckAfterRestart`; fix `fix-random-seq` |
| S7 | SendReliable returns nil for messages the receiver drops (one read deadline of TCPTimeout from accept) | doc/contract mismatch, real loss | `TestReliableLostAfterStall`; fix `fix-reliable-ack` |
| S10 | events after Shutdown; with ChannelEventDelegate and a reader that stops at Shutdown, the node lock stays held | bug (leak, hang) | `TestEventAfterShutdownWedgesNodeLock`; fix `fix-s10-lock` holds under the forced race (the atomic check doesn't) |
| N3 | GossipToTheDeadTime only helps while a dead broadcast is still queued | doc gap | baseline AgentOff seed 97 |

Not findings: N2 (incarnations aren't persisted: a documented-shape
limitation) and S5 (no re-merge without a rejoin: by design).

The baseline found no failure of a memberlist safety check (C1–C4,
C9, C10, C12, C14's integrity half) or liveness check (C5, C6, C11, C13),
and no strict accuracy failure (C8) inside the envelope.

**Not yet tested:** S1, S2, S3, S6, S8, S9.

## 13. The blind benchmark

Memberlist's open upstream issues chosen by the coordinator before this
work started, released after the baseline report (2026-11-28). They were
read on GitHub, read-only; nothing was posted. The benchmark is a floor,
not a score: the counts below say what the baseline could and couldn't
see, not how well it did.

| Issue | Summary | Class | Notes |
|---|---|---|---|
| #312 | full TCP sync (push-pull) revives a gone node for hours | reachable, not hit; mechanism seen | push-pull carries third parties' state; the baseline saw the mirror image (stale Dead merged as a suspicion, Partitions seed 87, H13) and, rightly for C8, excused it. Revival of a node held dead or reaped isn't checked: C1 restarts history at a reap, C6 stops at the first detection, C10 covers leavers only |
| #311 | incarnations don't recover during mass restarts; nodes see live ones as dead | reachable, not hit; root cause seen (N2) | the same root cause as N2, incarnations not persisted, with the opposite symptom (a stale dead overrides a new process's alive) |
| #229 | after a node is killed and restarted, rejoin fails ("handler queue full", failed acks) | not reproduced | kill, mark dead, restart and rejoin happen thousands of times in Crashes and Everything, always converging; the report has no reproducer, and "handler queue full" points at the application (a slow delegate) |
| #217 | a node can't rejoin after Leave | reachable, not hit | Join after Leave on the same instance isn't in the workload, which does Leave, Shutdown, new process (Serf's pattern). Leave sets `leave` for good; no doc promises a rejoin, so likely a doc gap |
| #140 | same as #217 (its duplicate) | reachable, not hit | as #217 |
| #132 | a MergeDelegate's refusal leaves the joiner believing it joined | reachable, not hit | still in the code at base: handleConn sends its local state before merging, so the joiner's push-pull succeeds whatever the merge decides. The harness sets no MergeDelegate |
| #75 | one gossip round sends different broadcasts to each peer | not a bug | each peer's GetBroadcasts consumes transmits; by design. The same accounting is behind λ in C8's envelope and N3 |
| #259 | "Too many pending push/pull requests", the member unresponsive | reachable, not hit | needs more than 128 concurrent incoming push-pulls: a large cluster, or slow delegates (LocalState, MergeRemoteState). A possible link to S10: a wedged node lock would pile push-pull handlers up the same way (unverified) |
| #149 | ProbeTimeout ≥ ProbeInterval leaves the TCP fallback no time | reachable, not hit, excluded by the harness | still in the code at base: the fallback's deadline is the probe's start + ProbeInterval, so it gets PI − PT. The harness clamps ProbeInterval ≥ 2·ProbeTimeout, and C8's envelope already counts the fallback's budget as PI − PT |
| #306 | data race: `Members()` returns pointers aliveNode later writes | predicted, not tested (S6) | written down as S6 from the code before any sweep. DST runs one goroutine at a time and can't see data races; it needs a `-race` test on the real World |
| #261 | data race in invokeAckHandler (the ack timer assigned after the handler is published) | fixed upstream since | in v0.3.1 `ah.timer` was set after `ah` entered the map; at base 5cd2c4b the timer is built before (8c0d992, #350, in v0.6.0) |

**Counts** (11 issues, #140 and #217 being one report and its duplicate):
- **Found by the baseline:** 0.
- **Root cause or mechanism seen but not identified as that issue:** 2
  (#311 through N2; #312 through H13's push-pull staleness).
- **Predicted from the code, untested:** 1 (#306, S6).
- **Reachable but not hit:** 7 (#312, #311, #217, #140, #132, #259, #149).
- **Not reproduced:** 1 (#229).
- **Not a bug:** 1 (#75).
- **Fixed upstream since:** 1 (#261).

The four findings of the baseline (S4, S7, S10, N3) aren't among the open
issues, as far as their titles and bodies show.

**What the baseline would have needed, per issue (no new sweeps yet):**
- **#312:** a check that a machine every live process has held dead or
  lost is never held alive again unless it restarted (C10, generalized
  from leavers to deaths), plus a spread of detection times: larger
  clusters, or a GossipToTheDeadTime short against detection, so one
  process still holds a gone node alive after others have reaped it.
- **#311:**
  - a mass-restart fault: most machines restarted within seconds, which
    the nemesis, one crash at a time, never does;
  - a time-bounded "no live node held dead" check through recovery, not
    only at its end;
  - seeds with push-pull off (PushPullInterval 0), since push-pull heals
    it within C5's bound.
- **#217, #140:** a workload operation, Join after Leave on the same
  instance, and a decision on what it should do (the contract is silent).
- **#132:** a MergeDelegate that refuses some joins, and a check that Join
  returns nil only if the remote accepted the joiner.
- **#259:** clusters past 128 concurrent push-pulls, or a delegate-latency
  fault (slow LocalState and MergeRemoteState), and a check on refused
  push-pulls; also the S10 test, extended to count them.
- **#149:** configurations with ProbeTimeout ≥ ProbeInterval (dropping the
  clamp), together with UDP-blocked links where only the TCP fallback
  gets through. C8 inside the envelope would then show it, once the
  envelope stops crediting a fallback with no budget.
- **#306:** a `-race` test on the real World, calling `Members()` while
  gossip runs.

## 14. Findings

The adoption's conclusions about memberlist (base 5cd2c4b). Each finding
has a test that fails on upstream code, and a fix behind a switch
(`dstbugs.Fix`, `-tags dstbugs`) that passes it; the default build keeps upstream
behaviour. Upstream drafts are in section 11, drafts only, never posted.

| # | Mechanism | Test that fails upstream | Fix switch, and its result | Draft |
|---|---|---|---|---|
| S4 | an ack carries only a sequence number, and sequence numbers restart at 0, so after a restart a delayed ack for the old process's probe completes the new process's probe of another node: a dead or absent node looks alive for a probe | `TestStaleAckAfterRestart`: A's Ping of C (no memberlist there) succeeds on 10 of 10 seeds | `fix-random-seq` (random first sequence number): fails as it must on 10 of 10 | §11 S4 |
| S7 | SendReliable returns once the bytes are buffered, unacknowledged; the receiver's single read deadline (TCPTimeout from accept) drops late bytes, contradicting "delivery is guaranteed if no error is returned" | `TestReliableLostAfterStall`: nil returned and the message lost on 10 of 10 | `fix-reliable-ack` (receiver acks after NotifyMsg, sender waits): an error on 10 of 10 | §11 S7 |
| S10 | events are delivered after Shutdown, under the node lock; with ChannelEventDelegate and a reader that stopped at Shutdown, the lock stays held, and the instance leaks and hangs callers | `TestEventAfterShutdownWedgesNodeLock`: NumMembers wedges on 10 of 10, naturally and with the check-then-act race forced | `fix-s10-unlock` (deliver after the unlock; proposed): holds 10 of 10 in both. `fix-s10-lock` holds too, at a cost; `fix-s10-check` fails the forced race 10 of 10 | §11 S10 |
| N3 | a split both sides declared dead doesn't heal without a rejoin; GossipToTheDeadTime only helps while a dead message is queued | baseline AgentOff seed 97 (a scenario, not yet a dedicated test) | doc fix | §11 N3 |
| N6 (round 2) | gossip skips a message larger than a packet, so with meta near MetaMaxSize and a 512-byte UDPBufferSize, UpdateNode's alive is never broadcast: UpdateNode(0) waits for good | `TestUpdateNodeMetaTooLargeForPacket`: still waiting after 15s in 5 of 5 | `fix-meta-fits-packet` (ours: UpdateNode errors when the alive can't fit): the error at once, 5 of 5 | §11 N6 |
| N7 (round 2) | a Join (or a push-pull whose tick came just before) starts exchanges after Shutdown and pushes the shut-down instance's stale state; in the hunt, it revived a node lost for good | `TestJoinInFlightAfterShutdown`: a learns b from its push after b's Shutdown in 5 of 5 | `fix-join-in-flight` (ours: Join's loop and pushPullNode stop once shut down): 0 of 5 | §11 N7 |

Rates in the baseline (9 classes × 200 seeds, full tier):
- S4: 1 (about 1 per 20 Everything seeds in the quick tier).
- S7: 251 losses in all.
- S10: events after Shutdown in every class, 52% of graceful Shutdowns
  under all faults.

**By design, not findings:**
- **N2:** incarnations aren't persisted. A new process that leaves before
  it caught up with its predecessor's incarnation can be overridden by
  the predecessor's alive.
- **S5:** no re-merge of a split without a rejoin. That's what Serf's
  reconnect is for.

**The baseline's own result:**
- No safety check failed (C1–C4, C9, C10, C12, C14's integrity).
- No liveness check failed (C5, C6, C11, C13).
- No strict accuracy failure (C8) inside the envelope.
- 1,800 seeds in all.

## 15. Future work

In priority order, cheapest first; none of it is built.

1. **A refusing MergeDelegate (#132).** A per-seed MergeDelegate that
   refuses some joins (by name or meta), and a check: Join returns nil
   only if the remote accepted the joiner. The code at base sends state
   before merging, so it would likely fail at once.
2. **ProbeTimeout ≥ ProbeInterval (#149).** Drop the harness's
   PI ≥ 2·PT clamp for a share of seeds, with UDP-blocked links where only
   the TCP fallback gets through. The envelope must then stop crediting a
   fallback with no time budget (PI − PT ≤ 0), and C8 or a direct
   "fallback succeeds when TCP works" check would show it.
3. **A mass-restart fault (#311).** Most machines restarted within seconds
   (the library proposal below). With it, a time-bounded "no live node held
   dead, unexcused, for longer than X" check through recovery, and seeds
   with push-pull off, since push-pull heals within C5's bound.
4. **C10 generalized to deaths (#312).** Once every live process has held
   a machine dead or lost, none holds it alive again unless it restarted.
   Also spread-out detection: GossipToTheDeadTime short against
   detection, and the larger clusters the harness can afford.
5. **S2 and S3** (UpdateNode and Leave losing to a racing refutation): a
   scripted test that suspects the local node during the call. C12 and
   C13 already catch their effects (plants), and nothing fired in the
   baseline.
6. **S1** (`Node.State` never maintained): a unit test on NotifyLeave's
   Node for a left and a failed node. Cheap, but it needs no simulation.
7. **Join after Leave on one instance (#217, #140):** a workload
   operation, and first a decision on what it should do, since the
   contract is silent.
8. **Slow delegates and many push-pulls (#259):** a delegate-latency fault
   (LocalState, MergeRemoteState) and a check on refused push-pulls; and
   the S10 test extended to count refusals with the lock wedged.
9. **S6 and #306** (data races on returned nodes): a `-race` test on the
   real World. Out of DST's reach: it runs one goroutine at a time.
10. **S8, S9:** S8 (refute queued under the address key) through C1 and
    C10 under heavier gossip; S9 (push-pull before setAlive) with address
    changes, which are out for now.
11. **N3 as a dedicated test:** the seed-97 scenario scripted, with a
    switch for the behavioural alternative.

## 16. Library lessons (proposals for go-dst-kit, not built)

Generic pieces this adoption needed or found missing. Nothing has gone
into the library beyond L1–L4, L7 and the dstmigrate fixes already merged.

- **P1. A mass-restart nemesis.** Faults.MassRestart: in a share of seeds,
  restart most or all machines within a short window, a rolling deploy or
  a power event, drawn from its own stream like L7. Memberlist's #311
  needs it; any system with restart-time state (raft terms, leases) gains
  from it.
- **P2. Delegate or callback latency as a fault.** A way to stall an
  adopter's callbacks (`w.Buggify`-style points the harness wraps around
  them) so slow-consumer bugs (#259, S10) show without a hand-written
  stall. It may just be a documented pattern rather than an API.
- **P3. Dead-process bookkeeping in Harness.** Twice the harness needed to
  ask "was this process's machine down, and from when?" (C13's dead-call
  rule, C14's delivery, C8's excuses). A `Machine.Incarnation()` (boot
  count) and `Machine.DownAt(t)` would save adopters the downtime-interval
  arithmetic.
- **P4. Per-seed relaxation counting.** `Sometimes` counts occurrences;
  "how many seeds leaned on this" needs `Result.Coverage` and a test of
  one's own (`TestDSTRelaxationReport`). A `SometimesOnce` per run, or a
  per-seed count column in the sweep summary, would make "does a relaxed
  check fire on most seeds?" a one-liner.
- **P5. A stuck-goroutine report naming the lock holder.** In S10 the
  report showed the waiter ("lock (read)"), not the goroutine holding the
  lock. Naming holders for dst.Mutex and RWMutex would have made the wedge
  obvious at once.
- **P6. A documented "envelope" recipe.** Not an API: a doc page on
  conditioning strict checks on per-seed fault draws (the timeline plus a
  probability model), and on counting what falls outside, so the next
  gossip or consensus adopter doesn't rediscover it.
- **P7. Why simulation finds zero-duration bugs** (from N5, section 18).
  This is a lesson, not a library gap (decided 2026-11-28).
  - **The mechanism.** Virtual time makes deadline arithmetic exact, so
    `Until(deadline)` comes out exactly 0. A "zero means no timeout" API
    then waits forever, where a real clock almost always gives a small
    negative value, meaning expired.
  - **It's a bug in the code under test.** Zero meaning "none" is that
    code's latent edge; the simulation only makes it likely.
  - **No change to go-dst-kit.**
    - No jitter on wake: it would hide such bugs and make the World less
      exact.
    - No lint: "zero means none" is a property of each API, not of the
      World.
  - **N5 stays a finding**, with an upstream draft (section 11).

## 17. Proposal: the next round (historical: built as rounds 1 and 2, §18–20)

As raft did: a more faithful world and more checks first, each check
shown to fail on a planted bug (or on upstream code, with a fix switch
that passes it), then the baseline again, then the benchmark rescored.
Guided exploration waits for raft's phase 4.

"Lives in" is H (harness, in this fork) or L (go-dst-kit, needing
Prince's OK). Checks continue the C numbering. "Proof it can fail" is the
planted bug, or upstream itself where upstream is expected to fail; then
a fix switch must pass it, so the check is shown both ways.

### 17.1 The items, cheapest first

| # | Item | Lives in | Check | Proof it can fail |
|---|---|---|---|---|
| A1 | **A refusing MergeDelegate (#132).** Each process gets a MergeDelegate; a share of seeds adds 1–2 *foreign* nodes (meta `dc=other`, Consul's datacenter or segment mismatch) that cluster members refuse | H | **C16 (join agreement):** Join returning nil means some contacted member accepted the joiner and holds it; a refused node is never held alive by a member that refused it, and holds no member that refused it after Join returned | Upstream expected to fail the first half (handleConn sends its state before merging). Fix switch `fix-merge-refusal` (merge before replying, error to the joiner); plant `merge-ignores-refusal` (the refusing side keeps the joiner) for the second half |
| A2 | **ProbeTimeout ≥ ProbeInterval (#149).** A share of seeds drops the clamp ProbeInterval ≥ 2·ProbeTimeout. In those seeds C8's envelope stops crediting a TCP fallback with no budget (PI − PT ≤ 0). Plus a scenario test: 2 nodes, UDP blocked both ways, TCP fine | H | **C17 (fallback works):** with TCP pings on and protocol ≥ 3 on both ends, a prober never declares dead a target it can reach over TCP within the fallback's time, which is ProbeInterval from when the fallback starts (#149's proposal; the doc gives no other) | Upstream expected to fail in the PT ≥ PI seeds and the scenario. Fix switch `fix-fallback-deadline` (the deadline set when the fallback starts). Plant `fallback-never` (the fallback skipped) fails C17 in ordinary configs |
| A3 | **Mass restarts (#311).** The P1 nemesis below, as a new fault class, also with push-pull off (PushPullInterval 0) in a share of seeds | L (P1) + H | **C18 (no stale death):** through recovery, a node up and in one process for longer than W is held dead by no running process for longer than S = 2·pushPullScale + max suspicion + 1s (with push-pull off, S is the end of recovery, and the issue's symptom is C5 failing) | Plant `merge-ignores-dead-self` (mergeState drops a remote Dead about the local node, so it never refutes) |
| A4 | **No revival (#312).** C10 generalized from leavers to deaths, plus seeds that spread detection out (GossipToTheDeadTime short against detection, larger clusters, A9) | H | **C19:** once every running process has held a machine's current process dead or forgotten it, no process holds that process alive again; only a new process (a restart) may come back | Plant `merge-revives-dead` (a remote Dead at incarnation k merged as alive at k+1: C1 sees a forward move, C19 a revival) |
| A5 | **Join after Leave on one instance (#217, #140),** a workload operation. Proposed contract: *Leave is final for the instance; a later Join returns an error* (`errLeft`, and Serf's pattern: a new instance). The alternative, a real rejoin, would have to clear `leave`, bump the incarnation and re-announce; it's more than these issues ask | H | **C20:** Join after Leave returns an error, or (under the alternative) the node is an alive member everywhere within B | Upstream expected to fail (nil returned, the node stays Left everywhere); fix switch `fix-join-after-leave` (return `errLeft`) |
| A6 | **S2 and S3, scripted.** A hook between UpdateNode's (and Leave's) incarnation draw and its aliveNode (deadNode) call suspects the local node and waits for the refutation | H | C13 and C12, as built | Upstream expected to fail: UpdateNode(0) blocks for good, or Leave doesn't leave. Fix switch `fix-inc-under-lock` (the incarnation taken under the node lock). The plants `update-stale-inc` and `leave-stale-inc` already prove C13 and C12 |
| A7 | **S1** (`Node.State` never maintained) | H | **C21:** the Node an event or `Members()` hands out has `State` equal to the node map's (Left for a leaver, Dead for a failure) | Upstream fails always (the field shadows it); fix switch `fix-node-state` |

### 17.2 More faithful to real deployments

What Consul (through Serf), Alertmanager, Nomad and Grafana's dskit
(Mimir, Loki, Tempo) do that the harness doesn't, in rough order of
likely yield per cost:

| # | Item | Lives in | Check | Proof it can fail |
|---|---|---|---|---|
| A8 | **Key rotation** (Consul and Serf: InstallKey, UseKey, RemoveKey, rolled node by node), and turning encryption on in a live cluster (GossipVerifyIncoming/Outgoing off, then on: Consul's documented procedure) | H | C5 through the rotation; **C22:** no packet or stream encrypted only with a removed key is accepted | Plant `keyring-keeps-removed` (RemoveKey leaves the key usable) |
| A9 | **Larger clusters.** n up to 32 in a share of seeds (today 1–9), with bounds and the envelope scaling. Detection spread (A4), dissemination residue and push-pull scaling only show past ~10 | H | all, as built | the existing plants, rerun at n ≥ 16 |
| A10 | **Big state.** Meta near MetaMaxSize (512 bytes), and push-pull user state of hundreds of KB (dskit's KV rings, Alertmanager's silences and notification log); exercises TCPTimeout on big payloads (S7), UDPBufferSize and compression | H | C11, C14, as built | `pushpull-no-userstate` (exists); plant `meta-truncated` |
| A11 | **A TCP-only transport** (dskit's TCPTransport sends packets over TCP): a WorldTransport whose packets travel as short TCP exchanges. Changes failure modes completely: no datagram loss, connect timeouts instead | H (the WorldTransport hook exists) | all, as built | the existing plants under the new transport |
| A12 | **Address changes on restart** (Kubernetes pods: same name, new IP), with DeadNodeReclaimTime and a ConflictDelegate; IP reuse by a different name | H (a node moving to a spare machine) | **C23:** a name has one live address in every view once converged; a reclaimed name isn't resurrected at its old address. Also S9, out until now | Plant `reclaim-ignores-time` (reclaims before DeadNodeReclaimTime) |
| A13 | **AliveDelegate refusals** (Consul rejects nodes of another segment) | H | C16's second half, for alives | Plant `alive-delegate-ignored` |
| A14 | **Delegate latency** (slow NotifyMsg, LocalState, MergeRemoteState, event delivery): Alertmanager's and dskit's delegates do real work. For #259, with many push-pulls; and S10's wedge piling up push-pulls | L (P2) or H (a wrapper) | **C24:** a member stays responsive (probes acked, push-pull served) while its delegate is slow but bounded; refused push-pulls counted | Plant `pushpull-handler-leaks` (the pending counter never decremented) |
| A15 | **Periodic rejoin** (dskit's rejoin interval, Alertmanager's reconnect timeout) alongside Serf's reconnect | H (agent variant) | C5 with each agent | as A3 |
| A16 | **Data races** (S6, #306): a short `-race` test on the real World, calling Members() and LocalNode() while gossip runs | H (not DST) | the race detector | it fails upstream; fix switch `fix-copy-nodes` (copies out) |

Not proposed: datagram fragmentation (L5, low yield at 1400-byte
buffers) and clock steps (go-dst-kit models offsets and drift, not steps;
memberlist times durations on one clock, so steps matter little; P7 if
another adopter needs them).

### 17.3 P1: a mass-restart nemesis, in detail (needs Prince's OK)

**API (dsttest):**

```go
type Faults struct {
	...
	// MassRestart restarts most of the crashable machines at once, now
	// and then: a rolling deploy or a power event. Crash and Kill decide
	// the kind (crash: unsynced disk writes lost; kill: the host stays
	// up); with neither, crashes. Lost and NeverCrash machines are spared.
	MassRestart bool
}

type Swarm struct {
	...
	MassRestartEvery  time.Duration // mean time between mass restarts (0: none)
	MassRestartShare  float64       // share of the crashable machines each takes down, 0.5 to 1
	MassRestartSpread time.Duration // the window their crashes fall in: 0 (a power event) to 10s (a fast rolling deploy)
	MassRestartDown   time.Duration // mean time each stays down
}
```

- **Draws:** from a stream of their own, seeded from the seed, as L7, and
  whatever Faults says. Every other field of every seed is unchanged.
- **Schedule:** only in the fault phase. At each mass restart the nemesis
  picks ⌈share·k⌉ of the k crashable machines, gives each a crash time
  uniform in [t, t+spread], and restarts each after its own downtime
  (exponential, mean MassRestartDown).
- **Visibility:** the event log says `nemesis: mass restart (6 of 8
  within 1.2s)`. The downtimes appear in Machine.Downtime (L2) as any
  crash.

**Law (dsttest's Verified, an added entry):**
- `[mass-restart]` With Faults.MassRestart, across seeds:
  - each mass restart takes at least ⌈MassRestartShare·k⌉ of the k
    crashable machines down within MassRestartSpread of its start, and
    each one comes back;
  - none is a NeverCrash or lost machine, and none happens in the
    recovery phase;
  - without the fault, none happens;
  - every Swarm field but the MassRestart ones, and every seed's other
    fault times, are what the seed draws without it.

**Negative test (TestMassRestart):**
1. A sweep of 60 seeds with MassRestart and Crash on. From the timeline
   (Downtime intervals, independent of the nemesis's own bookkeeping),
   group the downs into events; each must have the share within the
   spread.
2. Against vacuity, some seed has every crashable machine down at once
   (overlapping downtimes), and some seed spreads its event over more
   than a second.
3. NeverCrash machines never go down, and nothing goes down in recovery.
4. The draw compared with the noMassRestart switch (as TestGrayMild):
   identical seeds apart from the new fields, and identical crash and
   partition times.

**Hand-breaks**, each to fail the test:
- the share ignored (one machine per event);
- the draws moved onto the main stream;
- an event scheduled into recovery;
- a NeverCrash machine taken.

### 17.4 The rerun plan

1. **Build in the order above.** Each check is shown to fail (plant, or
   upstream with its fix passing) before it counts. Quick tier after each
   item, the full tier for each new class in the background, one at a
   time, only when the machine is free.
2. **Baseline v2.** The 9 classes as before, plus new classes, 200 seeds
   each from seed 1, full tier, about 4 hours at GOMAXPROCS=4:
   - MassRestart, with push-pull on and off;
   - Foreign (A1, A13);
   - KeyRotation (A8);
   - Large (A9, with A10's big state);
   - TCPTransport (A11);
   - Moving (A12).

   Every failure is classified as before, every relaxation counted per
   seed, and the first run reported next to its confirmation run.
3. **The benchmark rescored.** The same 11 issues, in two columns:
   - **blind:** the 0 of 11, unchanged and always shown;
   - **targeted:** found after the list was known.

   A targeted find is marked as aimed (A1 to A7) or incidental (found by
   A8 to A16, or by a check not aimed at it), since the list was known
   either way. Findings new to the rerun that aren't benchmark issues
   join section 14 as before.
4. **Report** per item: built, its proof shown, its baseline counts, and
   what it found.

## 18. Round 1, as built

Prince's answers on section 17 (2026-11-28):
- **Round 1:** A1–A7, A10, A12, A14 (a harness wrapper, not P2) and A16.
- **Round 2, decided after baseline v2:** A8, A9, A11, A13, A15.
- **P1** is approved as specified. It is built in go-dst-kit (`ae1a124`,
  merged into main; a doc note in `676fb7b`).
- **The Join-after-Leave contract** is "Join errors" (`errLeft`).

Every new check is shown to fail, either by a plant (`TestDSTChecksCatchBugs`)
or by upstream code under the check made strict. In the second case a
candidate fix switch passes it, and an `upstream-…` switch keeps upstream's
behaviour with the check as strict as the fix makes it (`fixed()` in
dsthooks.go). In the default build, each check that only a fix satisfies
only counts. Scripted tests (`-tags dstbugs`) show each upstream behaviour
directly, both ways.

**Contracts proposed by us.** memberlist's docs state none of these:
- **C16:** a nil Join means some contacted member accepted the joiner.
- **C17:** the TCP fallback gets ProbeInterval from its own start. This
  is #149's own proposal.
- **C20:** Join after Leave returns an error. This is Prince's choice for
  #217 and #140.

Any upstream draft built on them must say so.

**C16 against the docs.** Join's doc says it returns "the number of hosts
successfully contacted and an error if none could be reached. If an error
is returned, the node did not successfully join the cluster." That
promises error ⇒ not joined, not the converse. A refused join still
*contacted* its host, so upstream's nil doesn't contradict the doc's
words. MergeDelegate's doc says it is "allowed to cancel the join", and
it does cancel it on the refusing side only. So #132 is a contract gap
named by a maintainer in the issue, not a doc violation. Upstream's
failure of C16 is reported as that, not as a bug.

| # | Item | Check | Shown to fail by | Where |
|---|---|---|---|---|
| A1 | **#132:** a Foreign class with 1–2 nodes of another datacenter (meta `dc2/`). Every member's MergeDelegate refuses a join whose peers include one; theirs accept anything, as in #132's asymmetric case. Members retry-join members only. | **C16:** a foreign node's Join of the members returns (0, error). **C5 split:** with the fix strict, the foreign nodes converge to a cluster of their own. | Upstream under the strict check (`upstream-merge-refusal` → C16). Plants `join-counts-failures` (Join counts a failed host) → C16, and `merge-ignores-refusal` (the refusing side merges anyway) → C5. Fix `fix-merge-refusal` asks the MergeDelegate before sending local state. | `TestDSTForeign` |
| A2 | **#149:** in a quarter of the seeds, ProbeInterval = ProbeTimeout × 0.5–1. The envelope (C8) credits the fallback with what upstream gives it (PI − PT; nothing when PT ≥ PI), or a whole PI with the fix. The direct ping's wait is min(PT, PI), since the ack handler expires at PI. | **C17:** a TCP fallback starts with at least ProbeInterval left (`fallback` hook). | `upstream-fallback-deadline` → C17. `TestFallbackAfterLongProbeTimeout`: b's datagrams are dropped and its TCP works. Upstream at PT 200ms, PI 150ms, a suspects b in 5/5 seeds; at PI 1s, in none. With `fix-fallback-deadline`, none in either. With the plant `fallback-never` too, 5/5. | all classes |
| A3 | **#311:** the MassRestart class (`Faults.MassRestart` and `Kill`). Push-pull is off in a quarter of its seeds, and retry-join lists only the first 1–3 nodes, as Consul's agents list the servers. Without that, a restarted node's join push-pulls with everyone and heals every stale death at once. A node alone rejoins the seeds, as dskit does. | **C18 (stale death):** where convergence is required (C5 at B, C19 at the end) and fails because a running process holds a running node dead or has forgotten it, the failure is a stale death. Equal incarnations make processes indistinguishable to C5, so C5 can pass in between. As first proposed (a separate bound S), C18 was weaker than C5: B fails first. | `merge-ignores-dead-self` (push-pull's news of our own death ignored) → C18 | `TestDSTMassRestart` |
| A4 | **#312** | **C19:** (a) once every process has detected a lost machine (C6), a process that has held it not alive since never holds it alive again. (b) A cluster that converged strictly in recovery is still converged at the end. | `pushpull-revives-dead` (push-pull sends dead as alive) → C19a, Loss class. `late-silent-suspicion` (a harness plant: a silent suspicion 50ms before the end, too late to be corrected) → C19b. An earlier plant, a silent death 10s before the end, was corrected by push-pull: the node refutes, so it wasn't a fault. | all |
| A5 | **#217, #140:** after Leave, half the time, Join(others). | **C20:** it returns an error. | `upstream-join-after-leave` → C20. Fix `fix-join-after-leave` returns `errLeft`. | all |
| A6 | **S2, S3, scripted:** the `selfRace` hook runs between the incarnation draw and its use. | C13, C12 | `TestRefutationRacesUpdateAndLeave`. Upstream, UpdateNode times out with the meta unapplied and Leave leaves the node alive, in 5/5 seeds. `fix-retry-self-inc` (re-advertise above a racing refutation) fixes both in 5/5; under `upstream-retry-self-inc` the test fails. | scripted |
| A7 | **S1** | **C21:** an event's Node and Members()'s say the node map's state. | `upstream-node-state` → C21. `TestNodeStateInEvents`: upstream says alive for a left and a dead node; `fix-node-state` says left and dead. | all |
| A10 | **Big state** in a quarter of the seeds: meta near MetaMaxSize, and each user write padded to 20KB. simnet has no bandwidth, so this tests sizes and buffers, not transfer time. | **C5 gains:** one incarnation, one meta. | `meta-truncated` (another node's meta stored truncated) → C5. Truncating it in push-pull instead heals itself: the node refutes an alive about itself whose meta isn't its own. | all |
| A12 | **The Moving class**, Kubernetes-like. Two spares; a node whose machine goes down comes back on a spare half the time (same name, new address), and its machine later hosts another node. DeadNodeReclaimTime is 0 or 1–10s (scaled), and a ConflictDelegate counts conflicts. C1 allows a reclaim: a Left name, or a Dead one with reclaim on, taken at a new address at any incarnation, as memberlist allows. C8 excuses a declaration about the accused's old address. | **C23:** (a) at convergence, one live address per name; (b) a process that held a moved node at its new address never holds it alive elsewhere while it runs there. | `reclaim-ignores-state` (an address change taken at an equal or higher incarnation while alive) → C23b | `TestDSTMoving` |
| A14 | **Slow delegates** in a quarter of the seeds: LocalState and MergeRemoteState each sleep up to TCPTimeout/4. The docs ask only NotifyMsg and GetBroadcasts not to block. | **C24:** a push-pull is refused as "too many" only when maxPushPullRequests handlers run (`pushPull` hook). | `TestPushPullRefusedOnlyWhenFull`: 200 push-pulls 2ms apart against a 50ms MergeRemoteState. Upstream refuses none; with `pushpull-handler-leaks` (the counter never decremented), C24's condition fires. | all |
| A16 | **S6, #306** | the race detector, on the real World | `DST_RACE=1 TestMembersRace` builds the package with `-race` twice. Upstream reports a data race; `fix-copy-nodes` (Members() and LocalNode() return copies) reports none. | real World |

**Natural hits counted rather than failed:**
- **S2 and S3:** with the fixes' changed timing, Everything seed 4 dropped
  an UpdateNode raced by a refutation (of a stale alive from an earlier
  process of the node, N2). C13 and C12 now count such a drop when the
  local incarnation went above the one drawn (the `selfRace` hook), and
  fail it with `fix-retry-self-inc` on. The plants `update-stale-inc` and
  `leave-stale-inc` still fail them: their local incarnation doesn't
  rise.
- **N4 (new, the Moving class):** a SendReliable to a node at an address
  it has left, now another node's, is delivered to that other node.
  memberlist checks a ping's target name, but not a user message's.
  Kubernetes reuses pod IPs, so senders with a stale view hand messages
  to the wrong node.
  - **Test:** `TestUserMessageToReusedAddress`. b's process is killed and
    a new node, c, starts at b's address; upstream, a's SendReliable to b
    reaches c in 5/5 seeds.
  - **Candidate fix:** `fix-user-msg-target`. The reliable message's
    header names its target (`Node`, omitted when empty, so old peers
    decode it), and the receiver drops a message for another node. c gets
    nothing. With `fix-reliable-ack` as well, SendReliable returns an
    error.
  - **In the sweeps:** with the fix strict, a misdelivered reliable
    message fails C14. Best-effort datagrams carry no name and stay
    counted.

- **N5 (new, A2's configs):** a TCP fallback dials with no timeout.
  - **Mechanism.** The fallback's dial timeout is `Until(deadline)`, and
    a zero timeout means none, as with net.Dialer. With ProbeTimeout at or
    above the awareness-scaled ProbeInterval, the direct wait ends when
    the ack handler expires, which is exactly the deadline. On virtual
    time `Until` is then exactly 0, and the probe loop waits on a dial to a
    silent host until TCP gives up.
  - **Seen in:** Loss seeds 15 and 17, where one process detected no loss
    at all.
  - **Test:** `TestFallbackDialWithoutTimeout`. Upstream, a stays
    unsuspecting of a powered-off b for over 10s in 5/5 seeds;
    `fix-fallback-deadline` suspects it within 2s.
  - **How likely for real.** A real clock almost never reads the deadline
    exactly: `Until` comes out a little negative and the dial fails at
    once. So this is a latent upstream edge (a ≤ 0 timeout should mean
    expired) that virtual time makes likely.
  - **In the sweeps:** counted (`N5: …`). C5 and C6 aren't required in a
    seed where it happened.
  - **For the library:** lesson P7 (section 16). It explains why
    simulation finds such bugs; the library doesn't change.

**Harness lessons (H15–H17):**
- **H15.** C5 counted a cluster as converged while a restarted machine
  was still booting (no memberlist yet). It now waits for booting
  processes.
- **H16.** With join seeds, a node whose every peer left and came back
  elsewhere stays alone. Serf has no rejoin, so this is not memberlist's
  doing; the agent now rejoins the seeds when alone.
- **H17.** C1 must allow memberlist's documented reclaims.

**The plant suite after round 1:** 26 plants. Three needed changes.
- `false-deaths` is now caught by C8 or C19. Its false deaths go on in
  recovery, so C19's end check sees some seeds first.
- `merge-ignores-dead-self` gets 100 seeds and is caught in 2 of 29: stale
  deaths are rare in the quick tier, a weak plant.
- C18 calls a node "forgotten" only if the holder reaped it. Before this,
  `pushpull-skips-new`, a node never learned, was mislabelled a stale
  death; C5 catches it again.

**Not built:** baseline v2 and the rescore (section 17.4). They wait for
the machine to be free.

## 19. Baseline v2: one combined sweep

Prince's rule (2026-11-28): no per-class sweeps. Baseline v2 is one
combined sweep, `dst_combined_test.go`, after raft's
`dst_phase3_test.go`.

**The sweep:**
- **Faults:** `AllFaults` with Kill, Loss and MassRestart, and the swarm
  switches classes off per seed.
- **Scenario,** from a stream of its own ("combined scenario"):
  - plain (half the seeds), foreign nodes (a quarter), moving nodes (a
    quarter);
  - join seeds, with push-pull off in a quarter of those, in a third;
  - no agent in a sixth.
- **Knobs,** drawn as before: ProbeTimeout ≥ ProbeInterval, big state,
  slow delegates, DeadNodeReclaimTime.
- **Tier:** the quick tier (Local at a fifth of its timescale or less;
  10s of faults, 60s of recovery).

**The cells:**
- **The hunt:** 300 seeds with every candidate fix on. Every failure is
  logged for classification. Coverage is recorded, and the hunt fails if
  an Expect-ed marker is never reached: every scenario and knob, mass
  restarts, losses, moves, refusals, fallbacks, slow delegates, C6
  detections, and a seed inside C8's envelope.
- **Each plant (24):** every fix plus the plant. `update-stale-inc` and
  `leave-stale-inc` run without `fix-retry-self-inc`, which re-advertises
  above them and masks them.
- **Each real bug whose fix makes a check strict (7):** every fix plus its
  `upstream-` switch.
- **Stopping:** a cell runs until its fifth failing seed (in chunks of
  25) or 100 seeds. Output: one TSV line per cell, with seeds run,
  failures, the first failing seed, which checks caught it, and markers
  never reached.

**Changes the combined mix needed:**
- **C6** was strict only in seeds with no other faults, which almost
  never come up in a combined sweep. It is now strict per detector: it
  excuses a process that was paused since the loss, is slow, or hit N5.
  Other faults only make probes of a lost node fail sooner.
- **Losses** never take a join seed: with every seed gone, no restarted
  node finds the cluster. They also never take a machine in a moving
  seed.
- **C9** doesn't hold a process to its events once Shutdown has begun.
  S10's `fix-s10-lock` delivers none then.
- **C23's second half** counts, rather than fails, a name held dead or
  left at its new address and then reclaimed by an alive from the old
  one. memberlist's reclaim can't tell a stale alive from a new node.
  C5 still requires one address at the end.
- **S4's fix** now goes through `fixed()`, so `upstream-random-seq` works.
- **C19's premise** (every process has detected the loss) excuses no
  process, unlike C6, and is taken lazily, at the first moment it holds.
  Loss seed 8 showed why: a paused process still held the lost node
  alive, while every other process had detected it. Its push-pull then
  revived the node at a process that had reaped it, which is #312's
  mechanism. Before every process has detected a loss, that is counted
  (`#312: a lost node held alive again …`), not failed.

**Cost:**
- **Measured:** 50 seeds (the hunt's setting) took 43–135s at
  GOMAXPROCS=2 on the shared machine, 0.9–2.7s per seed, depending on
  load.
- **Estimate:** the hunt is 300 seeds; the 31 other cells about 775 at
  roughly 25 each, since scenario-bound plants need more seeds and weak
  ones the full 100. That is about 1,075 seeds: 16–48 minutes at
  GOMAXPROCS=2, and about 8–12 at 4 on a free machine.

**Quick check:**
- **`TestDSTCombinedSweep`** (50 seeds, every fix on): green.
- **Three trial cells** at 25 seeds:
  - `alive-equal-inc`: caught by C1 from seed 1;
  - `fix-off:fix-node-state`: caught by C21 from seed 1;
  - `merge-ignores-refusal`: caught in 3 seeds from seed 11, by C5 twice
    and once by the workload running past recovery.

The per-class quick sweeps (section 9) stay as fast iteration tests; the
baseline is the combined sweep alone.

### Results (2026-11-28)

Two full runs at GOMAXPROCS=4:
- **First run:** 16.6 min, over the 15-minute line.
- **Confirmation run:** 25.3 min, slowed by a raft run alongside.

Afterwards the hunt ran again on its own with C19's bounded grace window:
2m51s.

**The first run's hunt failed 4 of 300 seeds, all harness, all fixed:**
- **85 and 184 (C21):** the check compared Members()'s Nodes, which are
  copies under `fix-copy-nodes`, with a node map that had changed since
  the copy. It now compares only if the map didn't change in between
  (a per-process change count).
- **51 (C19):** a restarted process's join push-pull read node1's state
  before the loss was detected, and merged it after its process stalled.
  The state was in flight, not a revival. C19 now has a grace window
  (below).
- **124 (C18):** with join seeds, two restarted nodes knew only each
  other: every seed they had joined had left, and come back not knowing
  them. The "alone" rejoin (H16) didn't fire for two. They now rejoin the
  seeds whenever they hold no seed alive (below).

The same seed-51 and C21 failures also showed in plant cells
(`merge-ignores-dead-self`, `reliable-drops-tail`, `pushpull-handler-leaks`,
`fallback-never` and three fix-off cells), counted against them.

**The hunt after the fixes:** 0 failures in 300 seeds, twice (in the
confirmation run, and alone with the bounded grace). No Expect-ed marker
went unreached. Counted, not failed:
- 8 times, #312's mechanism;
- 7 best-effort N4 misdeliveries;
- 30 rejoins of the seeds;
- 54 seeds (18%) inside C8's envelope;
- one use of C19's grace window.

**The confirmation run, by cell:**

| Cell | Ran | Failed | First | Caught by |
|---|---|---|---|---|
| none (the hunt) | 300 | 0 | | |
| alive-equal-inc | 25 | 23 | 1 | C1 |
| suspect-self | 25 | 21 | 2 | C2 |
| refute-no-bump | 25 | 22 | 1 | C3 |
| pushpull-skips-new | 25 | 8 | 1 | C5 5, C18 1, C19 1, slow workload 1 |
| dead-as-left | 50 | 6 | 11 | C4 |
| confirm-stops-timer | 25 | 5 | 2 | C6 4, C5 1 |
| pushpull-revives-dead | 50 | 5 | 2 | C19 |
| late-silent-suspicion | 50 | 18 | 1 | C19 |
| **merge-ignores-dead-self** | 100 | **0** | | |
| meta-truncated | 50 | 6 | 27 | C5 3, C13 2 (N6), slow workload 1 |
| reclaim-ignores-state | 100 | 6 | 4 | C23 5, C1 1 |
| suspicion-early | 25 | 21 | 1 | C7 |
| false-deaths | 50 | 10 | 2 | C8 4, C19 3, C13 2 (N6), C18 1 |
| join-on-suspect | 25 | 18 | 2 | C9 |
| merge-bumps-inc | 25 | 7 | 1 | C10 4, C19 2, C5 1 |
| pushpull-no-userstate | 25 | 9 | 2 | C11 |
| leave-stale-inc | 25 | 13 | 1 | C12 |
| update-stale-inc | 25 | 11 | 1 | C13 |
| **reliable-drops-tail** | 100 | **0** | | |
| ack-any-seq | 25 | 11 | 3 | C15 |
| join-counts-failures | 25 | 5 | 5 | C16 4, C19 1 |
| merge-ignores-refusal | 50 | 9 | 11 | C5 6, C13 1 (N6), C19 1, slow workload 1 |
| **pushpull-handler-leaks** | 100 | **0** | | |
| **fallback-never** | 100 | **0** | | (never reached: "a TCP fallback ping started", which the plant removes) |
| **fix-off: S4** (random-seq) | 100 | **2** | 81 | C13 2 (N6), C15 never |
| fix-off: S1 (node-state) | 25 | 25 | 1 | C21 |
| fix-off: #132 (merge-refusal) | 50 | 11 | 11 | C16 |
| fix-off: #149 (fallback-deadline) | 25 | 22 | 1 | C17 |
| fix-off: #217 (join-after-leave) | 25 | 12 | 1 | C20 |
| **fix-off: S2/S3** (retry-self-inc) | 100 | **1** | 4 | C13 |
| **fix-off: N4** (user-msg-target) | 100 | **1** | 63 | C14 |

`pushpull-no-userstate` showed 5 replays that diverged, in both runs. The
cause was harness: C11 named the first differing key in map order, so
two runs of one seed reported different errors. It now sorts the keys,
and a rerun shows 0.

**Weak (under 5 failures in 100 seeds), and why:**
- **merge-ignores-dead-self (#311), 0.** The plant blocks only
  push-pull's news of a node's own death. A restarted node still refutes
  the dead message gossiped to it, and with downtimes of 10ms–3s and at
  most 9 nodes, that message almost always finds it. #311 needs the dead
  gossip to miss the new process entirely: thousands of nodes in the
  issue.
- **reliable-drops-tail (C14), 0.** C14 requires delivery only over a
  clean path (no resets, fast links, no downtime or cut), because of S7.
  In a combined mix, almost no message has one.
- **pushpull-handler-leaks (C24), 0.** It needs 128 incoming push-pulls
  at one node, and a quick-tier run makes 10–30. Only the scripted test
  catches it.
- **fallback-never, 0.** Nothing in a sweep depends on the fallback
  being tried. C17 watches the deadline of a fallback that starts, and C8
  is strict only inside the envelope (18% of seeds), rarely together with
  a UDP-blocked link.
- **S4 (fix-off), 2, neither by C15.** S4 needs an ack held in a paused
  peer's buffer across the prober's restart, which is rare in the mix.
- **S2/S3 (fix-off), 1.** The refutation has to land between
  UpdateNode's draw and its apply.
- **N4 (fix-off), 1.** It needs a moving seed and a reliable send to a
  stale address.

**N6 (new, candidate): a meta that can't fit a packet hangs
UpdateNode(0).** Meta near MetaMaxSize (512 bytes, big state) with
`UDPBufferSize` 512 means the alive message never fits a gossip packet.
UpdateNode with no timeout then blocks for good, and C13 reports it.
- **Seen:** at seeds 27, 50, 81 and 88, all big state with a 512-byte
  buffer, across cells. The hunt's timing missed it.
- **Contract:** memberlist validates neither size against the other.
  `UDPBufferSize`'s doc suggests 1400 and doesn't forbid 512.
- **Next:** a decision for round 2.

**C19's grace window, justified.**
- **Its length** is TCPTimeout + λ·GossipInterval + the slowest link's
  added latency, plus however long the observer was paused since the
  detection. Each term comes from memberlist's code:
  - both ends of a push-pull read under a deadline of TCPTimeout from the
    exchange's start, so a snapshot is at most TCPTimeout old when read;
  - a gossiped alive leaves its queue within λ rounds, one transmit per
    gossip interval;
  - a merge can be late only by its process's pauses and stalls.
- **The first version was looser:** any pause of the observer since the
  detection excused it, with no bound. It is replaced.
- **The plant is still caught.** Over the same 100 seeds, run to the end,
  `pushpull-revives-dead` fails in 16 without the window and 11 with it.
- **#312's mechanism is still counted:** 8 times in 300 hunt seeds,
  before and after.

**C18's rejoin, justified.** A node that holds no seed alive rejoins the
seeds; one that holds a seed alive doesn't.
- **What real agents do:**
  - dskit's memberlist KV (Mimir, Loki, Tempo) rejoins its join members
    every `rejoin_interval`, unconditionally;
  - Consul has `retry_join` at start, and Serf reconnects only failed
    members, never left ones.

  So ours is narrower than dskit's.
- **It masks nothing #311 needs:** over the same 100 seeds,
  `merge-ignores-dead-self` fails 0 times with the rejoin and 0 without
  (`harness-no-seed-rejoin`). It is weak either way.

**The benchmark, rescored by counts (targeted, next to the blind 0 of
11).**
- **Blind (v1):** 0 found, 11 issues.
- **Targeted (v2):** every hit below was aimed (A1–A7, A16). None came
  incidentally.
  - **Found, 5 issues:**
    - #132, by C16 (`fix-off:merge-refusal`: 11 in 50, from seed 11);
    - #149, by C17 (22 in 25, from seed 1), along with N5;
    - #217 and #140, by C20 (12 in 25, from seed 1), on a contract we
      proposed;
    - #306, by the `-race` test on the real World, outside DST.
  - **Mechanism counted, not failed, 1:** #312 (8 in 300 seeds, before
    every process detected the loss).
  - **Reachable, not hit, 2:**
    - #311: its plant gets 0 in 100;
    - #259: no refusal; it needs 128 push-pulls.
  - **Unchanged:** #229 not reproduced, #75 not a bug, #261 fixed
    upstream.

**Size, for the next full run:** the hunt and the cells run as two
separate runs, each under 15 minutes. The hunt takes 3–5 minutes; the
cells about 12 on a free machine, and more with raft alongside. The
plants' 100-seed budget stays, since "weak" is defined against it.

## 20. Round 2, as built

Approved after baseline v2: R1–R9 (from §19), with A8, A9, A11, A13 and
A15 from §17. N6 is a finding (§11's draft). Also in this round, the port
to go-dst-kit main (ea370c9): its `dstbugs` package, named checks, and
`dsttest.Plants`.

### What was built

| Item | What | Check | Plant / proof |
|---|---|---|---|
| R1, A9 | **Large clusters:** `clusterSpec.large` draws 16–32 nodes; `TestDSTLarge`; a tenth of the hunt's seeds. At least a fifth of the default intervals for them | the marker "a stale death outlived a push-pull interval" (#311's symptom short of C18) | the existing plants, in the hunt's share |
| R2 | **C14 strict under `fix-reliable-ack`:** with the fix, nil means the receiver acked after its delegate had the message, so a missing delivery fails whatever the path. S7's relaxation (clean paths only) is upstream's alone | C14 (Final) | `reliable-acks-undelivered`: acks, never delivers |
| R3 | **C25:** a probe that failed directly and indirectly, having decided on a TCP fallback (TCP pings on, protocol ≥ 3), tried it before counting the failure. Hooks `fallbackWanted`, `fallbackDone` | C25 | `fallback-never` (was weak: its marker went away; now caught) |
| R4 | **#259's reach:** join storms (a third of mass seeds: retry-join every TCPTimeout/2, delegates a quarter to a half of TCPTimeout slow); the push-pull handler high-water mark as a `Harness.Progress` quantity, and markers at 16, 32, 64 and 128 | C24, as built | the high-water mark, reported |
| R5 | **N4's reach:** in moving seeds, half the sends go to a member the sender still holds at an address its node has left | N4, as built | counted misdeliveries |
| R6 | **S2/S3's reach:** an agent re-tags (UpdateNode at once) after half its node's refutations | C13, as built | counted S2 hits |
| R7 | S4 stays scripted-only | | |
| R8 | **N6:** C13's watchdog counts an UpdateNode waiting on an alive no gossip packet holds (upstream); with `fix-meta-fits-packet` UpdateNode errors at once, and a wait fails | C13 | `TestUpdateNodeMetaTooLargeForPacket` (fails upstream, passes with the fix; hand-broken with `upstream-meta-fits-packet`) |
| R9 | **Per-seed marker counts:** the hunt logs each marker's times and seeds; every cell appends `cell, marker, seeds, ran, times` to `<out>.coverage`; progress high-water marks logged | | |
| A8 | **Key rollouts** (a quarter of seeds, `TestDSTKeys`): *rotate* where encryption is drawn on (Install, Use, Remove, live, node by node) and *enable* where off (Consul's procedure: three rolling restarts, verify flags off, outgoing on, incoming on). Then an **intruder** holding only k0 (or no key) joins every node, on and on | **C22:** no node holds the intruder | `keyring-keeps-removed` (RemoveKey reports success and keeps the key) |
| A11 | **TCP-only transport** (`tcpTransport`, a sixth of seeds, `TestDSTTCPTransport`): each packet a dial, a write and a close, as dskit's TCPTransport; its 2s timeouts scaled. C8's model treats a packet as a reset-prone handshake and write | all, as built | the existing plants, in its share |
| A13 | **AliveDelegate refusals** (half the foreign seeds): each side's AliveDelegate refuses the other's alives, with no MergeDelegate, as the docs say a MergeDelegate alone can't stop passive merging. Joins across succeed; the two stay apart | **C26:** a node never holds one its AliveDelegate refuses | `alive-delegate-ignored` |
| A15 | **Periodic rejoin** (half the seeds): the join seeds every 5–20s scaled, alongside Serf's reconnect | C5, as built | |

### The port to go-dst-kit main

- **Switches:** `dstbugs.Bug` and `dstbugs.Fix` replace the fork's own
  `bug()`; `dstbugs.go` and `dstbugs_on.go` are gone. Planted bugs and the
  `upstream-`/`harness-` switches are in `$DSTBUG`, candidate fixes in
  `$DSTFIX`. The fix names keep their `fix-` prefix, so this document's
  names still match. `fixed(name)` is `Fix(name) && !Bug("upstream-…")`.
  Tests set both with `setSwitches`; the combined sweep's override is now
  `DST_SWITCHES`.
- **Named checks:** every check that was an `h.Failf("Cn: …")` in a hook
  or workload goroutine records its first violation (`cluster.failf`).
  An `h.Always` per check, named "C1 an entry only moves forward" and so
  on (`dst_names_test.go`), reports it at the next step. The Finals are
  "C8 strict accuracy inside the envelope", "C14 reliable messages
  delivered", "C18 no stale death at the end" and "C19 still converged at
  the end". The end check, which was one Final returning C18 or C19, is
  now two Finals over one diagnosis.
- **The plant table is on `dsttest.Plants`:** a no-plant sweep that must
  pass, then each plant with KeepGoing, so every failing seed is
  classified and the counts are real. It runs in two groups: every fix
  on, and the three plants that need `fix-reliable-ack` and
  `fix-retry-self-inc` off. `TestDSTPlantReplay` replays one plant as an
  ordinary run (`-dst.seed`, `-dst.v`).
- **The migration is reproduced with main's dstmigrate:** main rewrites
  `rand.Int64N` durations to `dst.N` and `net.Pipe` to `dst.NetPipe`, so
  the regenerated `state.go`, `mock_transport.go` and four upstream test
  files are taken as they come. `run.sh` reproduces the tree byte for
  byte again.

### Harness changes the new mix forced

- **C8's model ignored the latency tail.** It took a probe as certain to
  succeed when the p99 round trip fit its wait. Large seed 4 (29 nodes,
  ProbeInterval 21ms < ProbeTimeout) failed C8: about 4e-4 of probes run
  past their wait, a few times per recovery at that probe rate, and with
  λ = 4 the refutation missed a node. The model now adds the chance that
  k writes' latencies (MinLatency plus the capped exponential tail) exceed
  the wait (direct: 2 writes; TCP fallback and indirect: 4). That seed is
  now outside the envelope, as it should be.
- **C19's second half** is no longer required when false suspicions are
  expected in flight at the end: failed probes per second across all
  pairs, times the longest suspicion, over 1e-3. No pair flaps, but the
  cluster does.
- **C5 with push-pull off** no longer requires every node to hold every
  other at its latest incarnation. Without anti-entropy, an alive that
  gossip's retransmit limit didn't carry stays missing (large seed 3:
  20 nodes, retransmit 3). This is counted. Membership stays strict, and
  a stale death is still C18.
- **C5 and C11 undecided at the end:** when the run ends inside a check's
  bound, the check goroutine returns, counted ("C11 undecided: its bound
  outlasts the run"). It used to outlive the run and read as a stuck or
  slow workload, which is what "slow workload" meant in §19's table.
  Plants made it visible: the classification now requires every failing
  seed to fail a named check.
- **Large seeds' cost:** 32 nodes at a tenth of the default intervals
  took 10M steps for 44s simulated. Their scale is now at least 0.2,
  about 20s of CPU a seed, against about 1.3s for a small one.
- **Plants that other checks also catch, in some seeds** (KeepGoing
  showed these; the first failure alone had hidden them):
  - `pushpull-skips-new`: also C18, C5's diagnosis;
  - `merge-ignores-dead-self`: also C5, when a process started after
    everyone held the node dead and never learned it at all;
  - `false-deaths`: also the C18 end check;
  - `merge-bumps-inc`: also C5.

### The paused hunt's six failures, classified

All six were replayed (`TestDSTCombinedSweep -dst.seed=N`, which now uses
the hunt's large share).
- **Seeds 72 and 77 (C19), harness:**
  - C19's premise skipped processes started after the loss, though C19
    says "every running process". A restarted process can take the lost
    node alive from a snapshot sent before the detection, and pass it on.
  - The premise (`allDetected`) now covers every running process. Both
    seeds pass, with the grace window unchanged.
- **Seed 51 (C19): N7, a memberlist candidate** (draft in §11):
  - **The trace:** at the revival, no running process held node15 alive.
    The traced push came from node9's process 2. It had left and shut
    down 1.5s earlier, with a retry-join still in flight. Join checks
    nothing between addresses, so it kept dialing them and pushed the
    shut-down instance's stale table.
  - **Classified as neither** a gap in the grace window nor #312.
  - **Built:**
    - `fix-join-in-flight`;
    - a hook (`pushedAfterShutdown`);
    - **C27:** a shut-down instance sends no state. Strict with the fix;
      counted upstream, where C19 is then not required for that seed;
    - the scripted `TestJoinInFlightAfterShutdown`;
    - the fix-off cell and the plant row `upstream-join-in-flight`.
  - **Seed 51 now:**
    - passes with the fix;
    - fails C27 under `upstream-join-in-flight` (at 0.39s);
    - is counted with the fix off.
- **Seeds 62 and 85 (stuck), harness:** in A8's enable mode, a process
  that was down or paused when its rolling-restart turn came never
  reached the last stage. The key driver waited on it past the run. It
  now restarts stragglers during the fault phase, and otherwise stops
  when the faults end, counted ("key rollout unfinished when the faults
  ended").
- **Seed 85, next: a bug in S7's candidate fix.** The sender took any
  first byte back as the ack. During the live encryption rollout, a
  receiver refused a plaintext stream with an error response, and the
  sender read that as delivered. C14 (strict under the fix, R2) caught
  it. The ack is now `0xac`, a byte no message type shares, and the
  sender checks it.
- **Seed 20 (step limit), cost:** 25 nodes with ProbeInterval below
  ProbeTimeout ran at about 180k steps per simulated second. Large
  clusters no longer draw #149's probe-ratio configs, which small
  clusters cover, and the combined sweep's MaxSteps is 20M.

**The rerun hunt's two failures (300 seeds, 3:51), classified:**
- **Seed 235 (C11), harness:** a restarted process restarts its Lamport
  clock. Two of one node's processes wrote the same key at the same clock
  with different values, and the LWW tie never broke, so the states never
  converged. Enable mode's rolling restarts made it likelier. The tie now
  breaks on the value.
- **Seed 146 (C18), out of contract:** push-pull was off and there was no
  agent (about 1 seed in 72). Nothing in memberlist then repairs a
  restarted process's missed alive: there is no anti-entropy and no
  reconnect. As with D4's long isolations, C5 is not required there, and
  the case is counted ("C5 not required: push-pull off and no agent").
- **TestDSTLarge seed 3, plain build (from the default-build run),
  harness:** push-pull was off, and node12 had falsely declared node18
  dead. Serf's reconnect picks one failed member at random each round,
  and missed node18 nine rounds running among three failed members. That
  has no bound. With push-pull off, the agent is the only repair, so it
  now tries every failed member each round, as dskit's rejoin does its
  seeds.
- **Upstream's suite, in Docker (`golang:1.25`, `-skip '^TestDST'`):**
  `ok` in 41s. Natively on macOS, about 76 tests fail to bind 127.0.0.x
  without loopback aliases, and `TestMemberList_ResolveAddr_TCP_First`
  hangs, as in phase 1 (D1).

**The large share:** a twentieth of the hunt (about 15 of 300 seeds),
with `TestDSTLarge` as their main home. The plant cells keep small
clusters.


### The plant table on dsttest.Plants (2026-11-28)

Four runs at GOMAXPROCS=4, alongside other suites, each with its own no-plant baseline, all green:
- **every fix on, part A:** 15:05;
- **part B:** 11:39;
- **without fix-reliable-ack and fix-retry-self-inc, plus `upstream-join-after-leave`:** 5:27;
- **the two re-widened rows:** 2:04.

Each plant ran 20 seeds (`merge-ignores-dead-self` 100) with KeepGoing. Every failing seed failed one of the plant's named checks; the first is shown.

| Plant | Failed | First seed, by |
|---|---|---|
| `ack-any-seq` | 11 of 20 | 3, C15 |
| `alive-delegate-ignored` | 14 of 20 | 1, C26 |
| `alive-equal-inc` | 18 of 20 | 1, C1 |
| `confirm-stops-timer` | 6 of 20 | 1, C6 |
| `dead-as-left` | 3 of 20 | 17, C4 |
| `fallback-never` | 17 of 20 | 1, C25 |
| `false-deaths` | 13 of 20 | 1, C18 |
| `join-counts-failures` | 6 of 20 | 9, C16 |
| `join-on-suspect` | 17 of 20 | 1, C9 |
| `keyring-keeps-removed` | 5 of 20 | 3, C22 |
| `late-silent-suspicion` | 14 of 20 | 1, C19 |
| `leave-stale-inc` | 12 of 20 | 1, C12 |
| `merge-bumps-inc` | 10 of 20 | 1, C10 |
| `merge-ignores-dead-self` | 2 of 100 | 59, C5 |
| `merge-ignores-refusal` | 3 of 20 | 9, C5 |
| `meta-truncated` | 4 of 20 | 3, C5 |
| `pushpull-handler-leaks` | 6 of 20 | 2, C24 |
| `pushpull-no-userstate` | 10 of 20 | 1, C11 |
| `pushpull-revives-dead` | 7 of 20 | 1, C19 |
| `pushpull-skips-new` | 8 of 20 | 1, C5 |
| `reclaim-ignores-state` | 2 of 20 | 4, C23 |
| `refute-no-bump` | 19 of 20 | 1, C3 |
| `reliable-acks-undelivered` | 9 of 20 | 6, C14 |
| `reliable-drops-tail` | 2 of 20 | 6, C14 |
| `suspect-self` | 18 of 20 | 1, C2 |
| `suspicion-early` | 16 of 20 | 1, C7 |
| `update-stale-inc` | 10 of 20 | 1, C13 |
| `upstream-fallback-deadline` | 17 of 20 | 1, C17 |
| `upstream-join-after-leave` | 12 of 20 | 1, C20 |
| `upstream-join-in-flight` | 8 of 20 | 1, C27 |
| `upstream-merge-refusal` | 6 of 20 | 9, C16 |
| `upstream-node-state` | 17 of 20 | 1, C21 |

Weak against this budget: `merge-ignores-dead-self` (2 of 100, by C5 both times), `reclaim-ignores-state` and `reliable-drops-tail` (2 of 20). Their 100-seed cells are in the combined run below.


### Results on go-dst-kit main abface0 (2026-11-29)

One at a time, at GOMAXPROCS=4:
- **Cells 1** (18 plant cells): 7:24.
- **Cells 2** (8 plant cells and 9 fix-off cells): 12:55.
- **The hunt:** 1,000 seeds with every fix on, 16:05.

The counts in both cell runs match the day before, at 4ed2672, exactly. Each cell stops at its 5th failure or after 100 seeds; these counts stand as the plant table on the new seeds.

| Cell | Ran | Failed | First | Caught by |
|---|---|---|---|---|
| alive-equal-inc | 25 | 24 | 1 | C1=24 |
| suspect-self | 25 | 20 | 1 | C2=20 |
| refute-no-bump | 25 | 22 | 1 | C3=22 |
| pushpull-skips-new | 25 | 7 | 1 | C19=1; C5=6 |
| dead-as-left | 25 | 5 | 2 | C4=5 |
| confirm-stops-timer | 75 | 8 | 9 | C5=3; C6=5 |
| pushpull-revives-dead | 50 | 5 | 1 | C19=5 |
| late-silent-suspicion | 50 | 15 | 1 | C19=15 |
| merge-ignores-dead-self | 100 | 1 | 89 | C18=1 |
| meta-truncated | 75 | 8 | 27 | C19=1; C5=7 |
| reclaim-ignores-state | 100 | 4 | 19 | C1=2; C23=2 |
| suspicion-early | 25 | 18 | 1 | C7=18 |
| false-deaths | 50 | 10 | 5 | C18=5; C8=5 |
| join-on-suspect | 25 | 18 | 1 | C9=18 |
| merge-bumps-inc | 25 | 8 | 1 | C10=4; C19=3; C5=1 |
| pushpull-no-userstate | 25 | 10 | 1 | C11=10 |
| leave-stale-inc | 25 | 13 | 1 | C12=13 |
| update-stale-inc | 25 | 11 | 1 | C13=11 |
| reliable-acks-undelivered | 25 | 10 | 6 | C14=10 |
| ack-any-seq | 25 | 11 | 3 | C15=11 |
| join-counts-failures | 100 | 7 | 14 | C16=6; C5=1 |
| merge-ignores-refusal | 100 | 1 | 16 | C5=1 |
| pushpull-handler-leaks | 25 | 5 | 4 | C24=5 |
| fallback-never | 25 | 22 | 1 | C25=22 |
| alive-delegate-ignored | 50 | 8 | 11 | C26=8 |
| keyring-keeps-removed | 100 | 4 | 27 | C22=4 |
| fix-off:fix-random-seq | 100 | 0 |  |  |
| fix-off:fix-node-state | 25 | 25 | 1 | C21=25 |
| fix-off:fix-merge-refusal | 100 | 6 | 14 | C16=6 |
| fix-off:fix-fallback-deadline | 25 | 22 | 1 | C17=22 |
| fix-off:fix-join-after-leave | 25 | 13 | 1 | C20=13 |
| fix-off:fix-retry-self-inc | 100 | 0 |  |  |
| fix-off:fix-user-msg-target | 100 | 1 | 63 | C14=1 |
| fix-off:fix-meta-fits-packet | 100 | 0 |  |  |
| fix-off:fix-join-in-flight | 25 | 6 | 1 | C27=6 |

Weak against the 100-seed budget:
- `merge-ignores-dead-self`: 1, by C18.
- `merge-ignores-refusal`: 1, by C5. A13's alive gate takes half the foreign seeds, so only about 1 seed in 8 reaches the MergeDelegate path.
- `reclaim-ignores-state` and `keyring-keeps-removed`: 4 each.
- `fix-off:user-msg-target`: 1.

No natural hit: `fix-off:random-seq` (S4, scripted only), `fix-off:retry-self-inc` (S2/S3, even with R6's re-tag) and `fix-off:meta-fits-packet` (N6 needs big state, the 512-byte buffer and an UpdateNode drawn together). Each of these has a scripted test that fails upstream.

**The hunt, 1,000 seeds (every fix on): 8 failures, all past seed 291** (the first 300 pass, as before). Classified, before any fix:
- **A harness label, fixed:** C18's diagnosis said "forgotten" of a process that never knew the node: deadNode and suspectNode run the hook for unknown nodes too. Seeds 683, 716 and 767 are C5 failures, not C18. The C5 and C18 messages now say how each missing member is held; in all seven it is "unknown".
- **Seeds 504 and 780, likely S5, by design:** no agent, push-pull on, TCP-only. A process and the rest of the cluster have each forgotten the other (780: node2 knows only itself), and memberlist doesn't re-merge a split without a rejoin. D4's relaxation knows only partitions longer than its limit; this split came from the TCP-only transport's blocked writes and false deaths. The proposal is to recognize a mutual split from the state.
- **Seeds 683, 716, 767, 919 and 982, the check promising more than memberlist:** push-pull off, agent on. The observer doesn't hold the member at all.
  - In 683, 716 and 767 it never learned the member: its join push-pull and the member's gossiped alive both missed it.
  - In 919 and 982 it held the member dead and reaped it.
  - Without push-pull nothing syncs a full membership. The agent reconnects only the members a process marked failed; 982 is a moving seed, whose failed address is the old one. 982 also shows N2: an observer at incarnation 5 for node7, whose process says 3.
  - A3's design counted C5 failing with push-pull off as #311's symptom. #311 is "nodes see live ones as dead", but here they don't hold them at all. The proposal: with push-pull off, a member a process doesn't hold is counted, not failed, as the incarnation residue already is. A held stale death stays C18 (#311).
- **Seed 292 (C8), not yet classified:** push-pull off, a join storm, one seed.

**Upstream's suite** at this commit, in Docker (`golang:1.25`, `-skip '^TestDST'`): `ok` in 41s.

### The hunt's classification, acted on (2026-11-29)

Approved by Prince, each with a condition. Each change is counted by a
Sometimes marker, so a seed that leans on it is visible in the coverage.

- **A mutual split without the agent (S5, by design):** C5 isn't
  required only when all of these hold:
  - the state shows a mutual split: the running nodes fall into parts,
    and neither part holds a node of another alive or suspect;
  - no agent is running;
  - the seed is TCP-only (writes that block) or expects false deaths
    (C8's envelope, above 0.001).

  A one-sided forget still fails. It is a generalisation of D4's
  partition case. Marker: "C5 not required: a mutual split without the
  agent (S5)". Seeds 504 and 780.
  - *Round 3:* the same exemption, with the same conditions, holds at
    C19's end check, for a split that formed after C5 converged.
    Marker: "C19 not required: a mutual split without the agent (S5)".
    Hunt seed 753; `TestC19EndMutualSplit`, `harness-no-end-split`.
- **Push-pull off, a member not held at all: counted, not failed.**
  - *Why:* without push-pull, nothing syncs a full membership. The agent
    reconnects only the members a process marked failed, so a member a
    process never learned (its join push-pull and the member's gossiped
    alive both missed it), or reaped, stays unknown to it.
  - *A3 revised:* A3 counted C5 failing with push-pull off as #311's
    symptom. #311's symptom is a live node held dead, and that stays a
    C18 failure: C18's "forgotten" case is off with push-pull off, its
    "held dead" case isn't.
  - Marker: "C5 weakened: push-pull off, a member not held at all".
    Seeds 683, 716, 767, 919 and 982.
- **C8, a dead carried by a join with push-pull off.** This relaxes
  C8's stale-state bound for push-pull off only.
  - *The bound:* C8's window allows stale state for one push-pull
    interval: a remote Dead merged from push-pull is a suspicion from the
    merging node itself. With push-pull off that interval is 0. A join's
    push-pull still carries a Dead, and nothing bounds how long it lives
    where it's held.
  - *The rule:* a declaration is excused when another process declared
    the same process of the accused (its boot) dead before the window,
    and that earlier declaration was itself excused. The copy is then a
    derived copy of an allowed declaration. The run log names the origin
    and its excuse. A copy of a C8 failure isn't excused.
  - *Seed 292:*
    - node3 declared node4 dead at 9.16s, 70 ms after node4's new process
      started. That origin is excused: "the accused's process was young".
    - node1's fresh process (9.89s) took the Dead in its join's
      push-pull, as a suspicion from itself.
    - node4 refuted at 11.73s, and the refutation missed node1.
    - node1 declared node4 dead at 12.32s, with 0 confirmations.

    No pause is in the window (10.7–12.3s); those of node1 and node3
    ended by 9.67s. There is no disk on the path.
  - Marker: "a declaration excused: a stale dead carried by a join
    (push-pull off)".

**Known-bug masks** (to remove when the bug gets a fix):

| Mask | Bug | Marker | Why it can't be a fix yet |
|---|---|---|---|
| C5: with push-pull off, a process behind its own incarnation (others hold it higher, alive) is counted | N2 (incarnations aren't persisted) | "C5 weakened: push-pull off, a process behind its own incarnation (N2)" | N2 has no fix switch: a fix would persist incarnations, outside memberlist's API. Seed 982: node7's observer at incarnation 5, its process at 3. Push-pull is what normally teaches a restarted process its predecessor's incarnation, so it can refute above it. |
| C5: with push-pull off, an observer holding an earlier process's alive (its meta) at exactly the current process's incarnation is counted (round 3) | N2 | "C5 weakened: push-pull off, an earlier process's alive held at the current one's incarnation (N2)" | As above. Join-flood seed 37: node21 held with "10:0" at incarnation 1, its process at boot 11 says "11:0". Above the process's incarnation, or with push-pull on, it still fails. `harness-no-n2-meta-mask` turns it off. |

**Shrink on 292 and 982** (`TestDSTShrink`, `DST_SHRINK_SEED=N`, 60
tries):
- **292:** kept Crash, Partition, Network, Pause, Gray, Kill, Loss and
  MassRestart, and dropped the rest. The fault phase stayed at 10s;
  144,451 steps against 144,455, in 23 tries.
- **982,** shrunk on the commit before the changes above, so it still
  failed: kept Partition, Network, Pause, Services, Gray, Kill, Loss,
  DiskErrors and MassRestart, and dropped Crash, Disk and Points. Steps
  stayed at 257,579, in 24 tries.

982 kept Services and DiskErrors, which memberlist never exercises. So
classes share a random stream somewhere in the nemesis, and "kept" is
weak evidence that the failure needs a class. Both seeds went to
go-dst-kit's per-event dropping as test cases.

### The 1,000-seed hunt with every fix on, after the changes (go-dst-kit main 6ea3954)

Two 500-seed runs, one at a time at GOMAXPROCS=4, cell `none` (every
fix on, the hunt's mix: a twentieth of the seeds large). Split with
`DST_COMBINED_FIRST`.

| Seeds | Failed | Nondeterministic | Wall |
|---|---|---|---|
| 1–500 | 0 | 0 | 8:01 |
| 501–1000 | 0 | 0 | 5:37 |

The 8 failures of the hunt before the changes now pass: 292 by C8's
join-carried dead, 504 and 780 by the mutual split, and 683, 716, 767,
919 and 982 by "not held". 982 also needs the N2 mask.

**What the changes lean on, over the 1,000 seeds** (seeds, then times):
- **The mutual split (S5):** 9 seeds. Those runs checked the mutual
  split ahead of the older relaxations (D4, "push-pull off and no
  agent"). 7 of the 9 passed the hunt before, so older relaxations
  covered them. It now comes after the older ones, and counts only what
  they leave: 504 and 780, both replayed.
- **Push-pull off, a member not held:** 30 seeds, 7,738 times. This
  over-counts what C5 needs: it counts at every convergence poll, not
  only at B. Five seeds needed it to pass: 683, 716, 767, 919 and 982.
- **N2's mask:** 5 seeds, 993 times. It counts at every poll too;
  982 needed it.
- **C8, a stale dead carried by a join:** 1 seed, 292. Its origin,
  node3's declaration, is excused as a young process.

**The round-2 reach markers, over the 1,000 seeds:**
- **#312:** a lost node held alive again by a process that had held it
  dead or forgotten it: 32 seeds, 54 times. Counted, not failed (§19).
- **#311's symptom, short of C18:** a stale death outlived a push-pull
  interval: 70 seeds. No C18 failure.
- **R4 and #259:** push-pull handlers at one node peaked at 24 (the
  marker at 16 hit in 4 seeds). #259 needs 128, so no refusal.
- **R6:** a node re-tagged after refuting, 415 seeds. S2/S3's switch
  `fix-retry-self-inc` still gets no natural hit when off.
- **R5 and N4:** a message delivered to the node now at the target's old
  address, 13 seeds.
- **R8 and N6:** UpdateNode refused a meta no gossip packet holds, 39
  seeds, all with the fix on, so none hung.
- **A8 and C22:** key rotation in 79 seeds and enabling in 156. The
  intruder was refused in 235 seeds, and no node held it.
- **A13:** an AliveDelegate refused a node of the other datacenter, 146
  seeds.
- **R3 and C25:** a TCP fallback ping started in 699 seeds. No probe
  counted a failure without trying it.

### Round 2: the table

| Item | Built | Proof | What it found or reached |
|---|---|---|---|
| R1, A9 large clusters | yes | the existing plants in the hunt's share | 43 large seeds in 1,000. #312's mechanism 32 seeds, #311's symptom marker 70, no C18 |
| R2 C14 strict under the fix | yes | `reliable-acks-undelivered` 10 in 25 | nothing new |
| R3 C25 TCP fallback | yes | `fallback-never` 22 in 25 | nothing new |
| R4 join storms, #259's reach | yes | the high-water mark, peak 24 | #259 not reached (128 needed) |
| R5 stale-address sends | yes | counted misdeliveries | N4: 13 seeds |
| R6 re-tag after refuting | yes | C13, as built | 415 seeds; S2/S3 still scripted only |
| R7 S4 scripted only | yes | `TestStaleAckAfterRestart` | |
| R8 N6 | yes | `TestUpdateNodeMetaTooLargeForPacket`, fails upstream | **N6, a finding** (§11) |
| R9 per-seed marker counts | yes | `<out>.coverage` | the counts above |
| A8 key rollouts, C22 | yes | `keyring-keeps-removed` 4 in 100 (weak) | nothing new |
| A11 TCP-only transport | yes | the existing plants | S5's mutual split without an agent: 504 and 780, by design |
| A13 AliveDelegate refusals, C26 | yes | `alive-delegate-ignored` 8 in 50 | nothing new |
| A15 periodic rejoin | yes | C5, as built | nothing new |
| C27, Join or push-pull after Shutdown | yes | `TestJoinInFlightAfterShutdown`, fails upstream; `fix-off:join-in-flight` 6 in 25 | **N7, a finding** (§11) |
| The port to `dstbugs` and `dsttest.Plants` | yes | the plant table, every row caught | |

Round 2's new findings are N6 (UpdateNode hangs when the meta can't fit
a packet) and N7 (a Join or push-pull already under way at Shutdown
pushes stale state). Neither is a benchmark issue.

### The benchmark, rescored after round 2

- **Blind (v1):** 0 found of 11 issues. Unchanged, and always shown.
- **Targeted:** 5 issues found, the same as baseline v2. Every hit is
  aimed.
  - **Found, 5:** #132 (C16), #149 (C17), #217 and #140 (C20, on a
    contract proposed by us), and #306 (the `-race` test).
  - **Mechanism counted, not failed, 1:** #312. Round 2 widened its
    reach: 32 seeds in 1,000 with every fix on, with large clusters
    among them, against 8 in 300 in v2. Still only before every process
    detected the loss, so it is no C19 failure.
  - **Reachable, not hit, 2:**
    - **#311:** the mass-restart class, push-pull off and large clusters
      give its symptom short of C18 (a stale death outlived a push-pull
      interval) in 70 seeds. No stale death outlasts C18's bound. Its
      plant, `merge-ignores-dead-self`, is caught in 1 of 100 (weak).
      The A3 revision above narrows C18 to its real symptom (held dead,
      not "not held").
    - **#259:** join storms reach 24 concurrent push-pull handlers, not
      128.
  - **Unchanged:** #229 not reproduced, #75 not a bug, #261 fixed
    upstream.

### Where it paused (2026-11-28; superseded: round 2 then ran in full, above)

Round 2 was paused at the usage limit, before its full runs.
- **Green:**
  - the scripted tests, N6's included;
  - `TestDSTTCPTransport` and `TestDSTKeys`, 20 seeds each;
  - `TestDSTLarge`, 8 seeds, before the C19 end-check relaxation;
  - the plant table on `dsttest.Plants`, except four rows. Those rows'
    lists of checks were then widened (above) and haven't been rerun.
- **Not run:** the plant table as it now stands (two runs, each under 15
  min, via `DST_PLANTS`), and the cells.
- **The hunt was stopped at 85 of 300 seeds:** with a tenth of its seeds
  large, it ran past 15 minutes (a machine shared with another suite).
  Its failures so far, unclassified:
  - **Seed 20:** the 10M-step limit, at 55s simulated.
  - **Seeds 51, 72 and 77 (C19, revival after every process detected the
    loss):** all large clusters. In seed 51 (17 nodes, a mass restart
    right after the detection), node17's new process got node15 alive in
    a push-pull from node9 1.6s after the detection. The grace window
    (TCPTimeout + λ·GossipInterval + the slowest link) has passed by
    then. To check next: whether node9's own revival was excused by the
    window and then passed on (a chain the window doesn't bound), or
    whether this is #312 itself.
  - **Seeds 62 and 85:** stuck workload goroutines, not yet looked at.
- **Next:**
  1. classify those six;
  2. cap the hunt's large share by cost: about 20s of CPU per large seed
     against 1.3s per small one;
  3. the two plant runs and the cells;
  4. the round-2 table and the rescore.

## 21. Round 3: guided exploration (concluded)

The method is go-dst-kit's `docs/guided-exploration.md` (main a48f3be).
The steps: signals first, then a guided no-plant control with every fix
on, then the five weak plants plain against guided. The fifth plant,
`merge-ignores-dead-self`, is also #311's.

### Signals (`dst_signals_test.go`)

None of the signals schedules anything: no goroutine, no World call.
Seeds replay unchanged; hunt seed 292 still runs in 144,455 steps.
- **Log templates as markers:** memberlist's INFO, WARN and ERR lines.
  - The node's own name stays as SELF, so "Refuting a suspect message
    (from: SELF)" is a merge's suspicion of the receiver itself.
  - Other names, addresses, numbers and a meta's bytes are generic.
  - `TestLogTemplate` covers the templates, and was hand-broken once by
    dropping SELF.
- **#311's progress quantity:** the longest a running process has held a
  running node's current process dead, in ms. It is computed at most
  every 10ms of simulated time.
- **An abstract state:** how many running processes hold some member
  suspect, dead, or not at all, and how many machines are down, each
  capped at 3.
- **#259's quantity:** round 2's push-pull handlers at one node.

Over 200 hunt-mix seeds (`TestDSTSignals`):

| Signal | Spread |
|---|---|
| Markers, by share of seeds | 16 under 1%, 89 at 1–9%, 74 at 10–49%, 26 at 50–99% |
| Abstract states | 255, mostly reached by 1 to 29 seeds each |
| #311's longest stale death, per seed | p50 1.5s, p90 3.3s, max 4.0s |
| Push-pull handlers at one node, per seed | p50 1, p90 4, p99 12, max 16 |

The rare situations asked about already had markers:
- a merge refused: "a member refused a foreign join", 13%;
- a key rotated (encryption on): "config: key rotation", 8%;
- a reclaim: "a name reclaimed at a new address", 6%.

### The guided control (`TestDSTGuided`, cell `none`)

Every fix on, the hunt's mix, KeepGoing on. Each control is two
explorations of 500 runs, from first seeds 1 and 501.

| Control | Failures | Find | Classified |
|---|---|---|---|
| 1 | 1 (first seed 501, run 165) | `556/@102072:4986668350477282450!`, a struck fork via a state | **a model gap, C19's detection premise** (below) |
| 2 | 1 (first seed 1, run 44) | `10/@60:2612478754707301304!`, a struck fork via a pair | **a model gap, C8's run-wide links** (below) |
| 3 | 1 (first seed 1, run 392) | `55/@8126:909192587830676872/@8554:4038506506134449876`, a fork two deep via a state, no strike | **#312's mechanism**, a revival after the detection; counted under option A (below), so control 3 is clean |

Each control after a fix explores differently: the fix changes results,
so it changes the forks chosen. The plain 1,000-seed hunt with every fix
on hit none of the three.

- **C19's detection premise (control 1):**
  - *What happened:* every process held 10.0.0.4 dead at incarnation
    4 when its machine was lost, but its last refutation was at 6. An
    alive at 6 still in flight was taken after the "detection" and
    passed on, as memberlist's rules say.
  - *The fix:* a detection counts only at the lost process's own last
    incarnation or above. A process that forgot the node counts by the
    dead it held before.
  - *The proof:* `TestC19DetectionAtLostIncarnation` passes, and fails
    with `harness-c19-any-dead`. C19's plants are still caught.
- **C8's run-wide links (control 2):**
  - *What happened:* node3's links from 10.0.0.3 were 126–136ms slow,
    against a ProbeTimeout of about 100ms. node3 had moved to 10.0.0.1
    by the end, where the Final computes the model, so the model saw no
    slow link and expected no false death.
  - *The fix:* the run-wide model takes the worst link over every pair
    of addresses two nodes ran at, and the slowness of a node's earlier
    machines.
  - *The proof:* `TestC8LinksOfMovedNode` passes, and fails with
    `harness-c8-current-links`. C8's plants are still caught.
  - Found with `DST_TRACE_C8`: both machines' goroutines
    (`Machine.Waiting`) and links at each declaration.
- **A chained revival (control 3), #312's mechanism:**
  - *What happened, step by step:*
    1. node5's process left at incarnation 1, and its machine was lost.
    2. node3 resumed from a long pause: it reaped node5, which
       completed the detection. It then merged node5's own queued
       streams, sent before the loss: in flight, within C19's grace.
    3. node1, which had reaped node5 too, learned it alive from node3,
       404ms after the detection against a 260ms grace.
  - *How long it lasted:* traced with `DST_TRACE_NOFAIL=C19`, the ghost
    reached two more processes. All of them suspected it by 7.3s, and the
    last forgot it at 14.6s: one cycle.
  - Memberlist keeps no tombstone after a reap, so it can't refuse an
    alive at the incarnation it reaped. #312's symptom is the ghost
    persisting.
  - **This is the first guided-only find on memberlist.** Guidance
    reached #312's mechanism after a detection through an unstruck fork,
    two deep, via an abstract state. Neither plain 1,000-seed hunt (§20)
    hit C19 at all.
  - **Option A, approved:** C19 now counts this case.
    - *Counted for one cycle:* a process that doesn't hold the lost node
      (it reaped it, or never knew it) learns it alive from a third
      party. Marker: "#312's mechanism: a process not holding a detected
      loss learned it alive from a third party (one cycle, counted)".
    - *Still a C19 failure (#312's persistence):* any running process
      holding the ghost alive or suspect after detection + C19's grace +
      C6's detection bound + GossipToTheDeadTime + the holder's pauses.
      C6's bound is the maximum suspicion timeout plus a probe round: a
      process must probe the ghost before it can suspect it.
    - *Still fails at once:* a process that holds the node dead and takes
      it alive.
  - *The proof:* `TestC19ChainedRevivalOneCycle` replays the path three
    ways. It passes as built. It fails C19 with `harness-c19-no-cycle`
    and with `harness-c19-cycle-zero`, so the path still reaches the
    case and a ghost past the bound is caught.
  - *Plants:* `pushpull-revives-dead` (#312's) and
    `late-silent-suspicion` are still caught.
  - *Later candidate (B):* `fix-reaped-tombstone`, keeping a reaped
    node's incarnation and refusing an alive at or below it. It is a
    design change for upstream.

### The run-wide models, audited (C8, C19)

| Model | Has | Lacks |
|---|---|---|
| C8's envelope | per-address links and machines; the accused's and suspecter's pauses and disk stalls in the window; the TCP-only transport's packet delay; a dead carried by a join with push-pull off (§20) | a third party's pause delaying an indirect probe; a backlog released by a resume |
| C19's grace: TCPTimeout + λ·GossipInterval + the slowest link + the observer's pauses | the parts in its formula | a stream queued at a paused receiver, from the sender's side; the TCP-only transport's two timeouts per packet; slow machines' stalls; chains from a graced revival (control 3) |

Each missing term waits for a find that needs it.

### The cells, plain against guided

The setup is the cells' mix, with no large clusters. The budget is 1,000
runs, from first seeds 1, 1001, 2001 and 3001. Each arm stops at its
first find, and the table gives the run of that find. All 40 finds pass
when replayed with their plant off, or with the fix on for the `fix-off`
cell.

| Cell | Plain | Guided | Guided finds (by first seed) |
|---|---|---|---|
| merge-ignores-dead-self (#311's plant), C18 | 89, 102, 97, 58 (346) | 149, 162, 171, 83 (565) | all fresh seeds, the plain ones |
| merge-ignores-refusal, C5 / C19 | 16, 8, 14, 24 (62) | 16, 8, 14, 24 (62) | all fresh seeds, in the first generation |
| reclaim-ignores-state, C23 / C1 | 19, 78, 108, 4 (209) | 19, **93**, **86**, 4 (202) | 1001: a struck fork via a progress level (push-pull handlers 4): `1017/@21701:6249241902409562356!`. 2001: a struck fork via an interleaving pair: `2027/@3743:5923882351797711224!` |
| keyring-keeps-removed, C22 | 27, 34, 26, 8 (95) | 27, 36, 26, 8 (97) | all fresh seeds |
| fix-off:user-msg-target (N4), C14 | 63, 17, 82, 32 (194) | 93, 17, **129**, 32 (271) | 2001: an unstruck fork two deep, via a state: `2027/@81730:6219173987426785301/@106459:8473615773847373032` |
| **Total** | **906** | **1,197** | 3 fork finds of 20 |

These are 1-in-10 to 1-in-100 plants, which the method page calls
common: guidance ties or arrives later.
- Half of the guided runs are forks, so a bug a fresh seed finds
  arrives about twice as late. merge-ignores-dead-self shows this most.
- Where the find falls in the first generation of 32 fresh seeds, both
  arms find it at the same run.
- The 3 fork finds came no sooner than plain's finds on fresh seeds:
  93 against 78, 86 against 108, and 129 against 82.
- No cell's run hit #312's mechanism.

**Results of round 3:**
- **#312's mechanism after a detection:** guided only, the control's
  path above, an unstruck fork via a state.
- **The guided control:** clean after two model gaps were fixed and
  #312's mechanism was counted.
- **The weak plants:** no gain from guidance. Plain finds each within
  about 110 runs from every first seed, so they are weak only against
  round 2's stop at 5 failures, not rare.
- **#259:** not a guidance target. The mix's structure caps the
  concurrent push-pull handlers at one node near 24. The concurrent
  join storm is approved as its own test (next).

### The join flood, #259's reach (`TestDSTJoinFlood`)

This is TestDSTLarge's class (16–32 nodes, mass restarts, kills,
partitions, loss) with three changes:
- the join storm and its slow delegate always on;
- each node's join at boot run as k Joins at once, with k from 8 to 16;
- every fix on.

It is its own test, so hunt seeds don't move.

On realism: k stands in for the hundreds of nodes that join one seed
after a mass restart. What it puts on the target is what #259 needs: 128
or more incoming push-pulls at once, and the refusals. A finding is
stated in terms of the target. One that needs a node's own concurrent
Joins would be flagged.

With k from 4 to 8, the handler peak was 82–91, with no refusals. Each
seed takes 0.9–1.8M steps and 2–3s of wall time.

**200 seeds** (5:51, then 4:55 after the masks). The two arms are
compared, per run, in the table below. Every seed's peak, plain and
guided, sits at or under 128, and C24 held: no refusal came with fewer
than 128 handlers running.
- **The first sweep: 9 failures, all C5, all N2's other form.** An
  observer held a restarted node's earlier meta at the current process's
  incarnation.
  - In 6 seeds push-pull was off: the approved N2 mask (§20's table).
  - In 3 push-pull was on: the pair hadn't exchanged. The approved pair
    mask counts the entry only until the node merges that observer's
    state; after that, C5 fails.
  - *The proof:* `TestN2MetaMasks` replays seeds 37 and 78 both ways.
- **Not #259-shaped.** 5 of the 9 seeds had no refusals at all. No seed
  had a false death of the target (C8), and no target went unresponsive.
  Membership converged in all 9; only the meta didn't.
- **After the masks: 0 failures.**

**The guided arm:** 200 runs from first seed 1, steering by markers and
progress. 87 of the 200 runs were forks.

| Arm | Failures | Runs at 128 | Handler peak, p10 / p50 / p90 / max | Runs with refusals | Refusals in all | Refusals per run, p50 / p90 / max |
|---|---|---|---|---|---|---|
| plain | 0 | 118 | 85 / 128 / 128 / 128 | 118 | 9,574 | 15 / 146 / 448 |
| guided | 0 | 111 | 80 / 128 / 128 / 128 | 111 | 9,325 | 15 / 116 / 448 |

**Guidance didn't push harder into the overload.**
- The handler peak can't climb past 128: memberlist refuses at that
  point, so the progress quantity saturates.
- The refusal marker fires in more than half the runs, so it steers
  little.
- A quantity that could climb would be the refusals so far at one node.
  It is not added: it waits for a decision.

**#259 in this class:** memberlist refuses as designed at 128, with
C24 holding. No check found the member going unresponsive (#259's
report) within the run: C5 and C8 hold for the target.

**The refusal-count quantity** ("most push-pull refusals at one node",
only in the join flood): one guided arm of 200 runs (87 forks), against
plain's 200.

| Arm | Runs at 128 | Refusals in all | Refusals per run, p50 / p90 / max | Most at one node, p50 / p90 / max | Failures |
|---|---|---|---|---|---|
| plain | 118 | 9,574 | 15 / 146 / 448 | 15 / 125 / 207 | 0 |
| guided | 129 | 12,768 | 34 / 194 / 448 | 34 / 149 / 207 | 1 |

- A progress quantity that saturates steers no more than a saturated
  state. Given one that climbs, guidance pushed refusals up by a third,
  with p50 and p90 clearly higher. The max is the same.
- **Its one failure, the second guided-only find on memberlist:**
  - *The path:* `88/@321390:1038224948625977791`, an unstruck fork via
    the #311 progress level (the longest-held stale death). It fails
    C19's end check.
  - *What happened:* node14's meta is about 500 bytes, against a
    512-byte UDP buffer. 2.3s before the end it refuted an N2-stale entry
    held by node22. The new alive doesn't fit a gossip packet, so it
    spreads by push-pull alone: by the end it had reached 2 of 23 nodes.
  - *Replays:* with 20s more recovery it passes; with 5s more it still
    fails.
  - *Reading:* N6's mechanism on the creation path. Memberlist accepts at
    Create a NodeMeta no gossip packet holds, and its refutations then
    never gossip.
  - *Decided:* no mask, because N6 has a fix. `fix-meta-fits-packet` now
    also covers Create (§11, N6), and `TestN6CreatePath` replays the
    path both ways.
  - *Validation found two more failures, both harness:*
    - *Join-flood seed 161:* the harness's Create retry reused the TCP-only
      transport that the refused Create had shut down. It now builds a new
      one (`TestCreateAgainAfterMetaRefused`).
    - *Hunt seed 753:* S5's mutual split without the agent, formed after
      C5 had converged. A suspicion of an earlier process timed out
      against the current one at the same incarnation (N2), and its dead
      missed the node. Round 2's exemption now also holds at C19's end
      check (`TestC19EndMutualSplit`, `harness-no-end-split`).
  - *Validated, every fix on, after both:* the 1,000-seed hunt (2 × 500)
    had 0 failures and 0 nondeterministic. The join flood's 200 seeds had
    0 failures, with 118 runs at 128 and 9,512 refusals.

### Round 3, summary

- **Signals:** log templates, #311's progress, an abstract state, and
  #259's handler peak. None of them schedules anything, so seeds replay
  unchanged.
- **The guided no-plant control** took three passes. It found:
  - two harness model gaps, both fixed with law tests: C19's detection
    premise, and C8's run-wide links of a moved node;
  - #312's mechanism after a detection, counted for one cycle under
    option A; a ghost that outlasts the cycle still fails C19.
- **Guided-only finds on memberlist, two:**
  - *#312's mechanism after a detection:* the control, through an
    unstruck abstract-state fork two deep. Neither plain 1,000-seed hunt
    hit C19.
  - *N6 on the creation path:* the join flood, through an unstruck fork
    from the #311 progress level, with the refusal-count quantity on.
    Plain's 200 seeds didn't hit it. It led to `fix-meta-fits-packet` on
    Create.
- **The weak plants, plain against guided:** 906 runs to the first finds
  against 1,197. These are common bugs, and guidance doesn't help with
  them.
- **#259:**
  - The hunt mix caps handlers near 24. The join flood reaches 128 and
    the refusal path, and C24 held throughout.
  - No unresponsive target: C5 and C8 held for it.
  - Given the refusal-count quantity, guidance pushed refusals a third
    higher (12,768 against 9,574; per run p90 194 against 146). A
    progress quantity that saturates steers no more than a saturated
    state.
- **N2, its user-visible impact:** a restarted node's old metadata held
  by observers.
  - With push-pull off, indefinitely (seed 37). Masked, and drafted for
    upstream in §11.
  - With push-pull on, until the pair exchanges state. Masked exactly,
    with the new observe-only `merged` hook.
- **New harness tests:** `TestDSTSignals`, `TestDSTGuided`,
  `TestDSTJoinFlood`, `TestLogTemplate`,
  `TestC19DetectionAtLostIncarnation`, `TestC8LinksOfMovedNode`,
  `TestC19ChainedRevivalOneCycle`, `TestN2MetaMasks`, `TestN6CreatePath`,
  `TestCreateAgainAfterMetaRefused` and `TestC19EndMutualSplit`.

**Open items:**
- **B:** `fix-reaped-tombstone`, a candidate fix for #312: keep a reaped
  node's incarnation, and refuse an alive at or below it. A design change
  for upstream.
- **Upstream drafts in §11, not posted:**
  - N2: metadata kept across restarts;
  - N6: a meta no gossip packet holds, at UpdateNode and at Create;
  - N7: a Join or push-pull under way at Shutdown.
- **Not built:** the TCP-only and slow-machine terms for C19's grace. Each
  waits for a find that needs it (the model audit above).
