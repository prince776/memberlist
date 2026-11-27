# Deterministic simulation testing of hashicorp/memberlist

This fork (`prince776/memberlist`, branch `dst`) will run hashicorp/memberlist
under [go-dst-kit](https://github.com/prince776/go-dst-kit): a whole cluster of
real memberlist nodes, using the real `NetTransport` over simulated UDP and TCP,
in one process, deterministically, under injected faults, every failing run
replayable from its seed.

Base: upstream `master` at `5cd2c4b0fb09caea5de03aae1adb9c36374ef3e0`
(2026-10-12, "Bump actions/upload-artifact (#385)").

Status (2026-11-27): checkpoint 1 (this design) approved, with the
decisions in section 10. **Phase 1, the migration, is done** (section 3,
"As built"); go-dst-kit's L1 to L4 are in progress.

Method, in order (raft's lessons): 1. migrate onto a World; 2. model the
faults inside memberlist's contract; 3. tests and checks, each shown to fail on
a bug planted for it; 4. a plain-exploration baseline with every failure
classified. No guided exploration. Blind benchmark: memberlist's GitHub issues
and PRs are not read until after the baseline.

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
