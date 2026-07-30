# AWS ElastiCache for Valkey & Redis OSS — An Engineer's Complete Field Guide

**Audience:** Senior engineers building high-throughput, low-latency, correctness-sensitive systems on AWS (Java 21+, Spring Boot, event-driven architectures).
**Currency:** Written against the state of ElastiCache and Valkey as of **July 2026** (Valkey 9.1 on ElastiCache). Engine internals described here are stable; version-specific facts are flagged.
**How to read this:** Parts I–II build the mental model (engine + managed service internals). Part III turns that model into capacity, scaling, and resiliency decisions. Part IV is Java-specific production configuration. Part V is caching strategy and design patterns. The final section is an operational quick reference.

---

> **How to read this document.** Eighteen Mermaid diagrams sit at the load-bearing concepts; they render natively on GitHub, GitLab, VS Code, and most wikis. Each ends with a *say it in one line* caption you can lift verbatim when walking a team through the material.

## Table of Contents

**Part I — Foundations & Engine Internals**
1. Redis OSS, Valkey, and ElastiCache: the lay of the land
2. Inside the engine: event loop, threading, memory management
3. Data structures and their internal encodings
4. Expiration and eviction internals
5. Replication and persistence internals
6. Cluster mode internals: slots, gossip, failover

**Part II — ElastiCache Architecture**
7. Deployment topologies, endpoints, and the control plane
8. ElastiCache Serverless internals
9. Data tiering and Global Datastore
10. Security model

**Part III — Capacity, Scalability, Resiliency**
11. Capacity planning: the sizing math
12. Scaling operations in practice
13. Resiliency engineering: failure modes and recovery
14. Observability and operations

**Part IV — Java Integration**
15. The client landscape: Lettuce, Jedis, Redisson, Valkey GLIDE
16. Production-grade Lettuce + Spring configuration
17. The Spring Cache abstraction done right

**Part V — Caching Strategy & Design Patterns**
18. The core caching patterns
19. Consistency, TTL design, and invalidation
20. Stampedes, hot keys, and big keys
21. Multi-level and client-side caching
22. Beyond caching: locks, rate limiting, idempotency, sessions, streams
23. Anti-pattern catalog
24. Quick reference: parameters, metrics, checklists

---

# Part I — Foundations & Engine Internals

## 1. Redis OSS, Valkey, and ElastiCache: the lay of the land

### 1.1 The fork, in one paragraph

Redis OSS was BSD-licensed through version 7.2.4. In March 2024, Redis Ltd. relicensed Redis 7.4+ under non-open-source terms (RSALv2/SSPLv1; Redis 8 later added AGPL). The community — with AWS, Google, Ericsson, and others as principal contributors — forked 7.2.4 into **Valkey**, stewarded by the Linux Foundation. Valkey is protocol- and API-compatible with Redis OSS 7.2: RESP2/RESP3, the same commands, the same data structures, the same replication and cluster protocols. Every Redis client works against Valkey unchanged. Since the fork, Valkey has moved faster than Redis OSS ever did in the areas that matter for a managed cache: I/O threading, memory layout, cluster scaling, and native probabilistic/search data types.

### 1.2 Where ElastiCache sits

ElastiCache is a control plane wrapped around the open-source engine. It does not modify command semantics; it manages provisioning, patching, monitoring, snapshots, replication topology, failover orchestration, endpoint DNS, security integration (IAM, KMS, VPC), and — in serverless mode — a request-routing proxy fleet. The mental model that unlocks everything else in this guide:

> **ElastiCache = (unmodified-in-semantics Valkey/Redis engine on the data plane) + (AWS control plane owning topology, DNS, and lifecycle) + (optionally, a proxy layer in serverless mode).**

When you debug ElastiCache, you are almost always debugging one of three layers: the engine (command latency, memory, eviction), the AWS orchestration (failover timing, DNS propagation, maintenance), or your client (connection management, topology refresh, timeouts). Top-tier operators can attribute a symptom to a layer within minutes; this guide is organized to make that attribution instinctive.

### 1.3 Engine version landscape on ElastiCache (July 2026)
**Figure 1 — Engine lineage on ElastiCache (which fork, which version)**

```mermaid
flowchart LR
    R6["Redis OSS 6.2"] --> R7["Redis OSS 7.0 / 7.1<br/>(last OSS engine on ElastiCache)"]
    R7 -- "Mar 2024: license change" --> RX["Redis 7.4+<br/>non-OSS licenses,<br/>not on ElastiCache"]
    R7 == "Linux Foundation fork +<br/>in-place cross-engine upgrade" ==> V72["Valkey 7.2<br/>Oct 2024"]
    V72 --> V80["Valkey 8.0<br/>async I/O threads, ~3x throughput"]
    V80 --> V81["8.1<br/>new hashtable ~ -20% memory, Bloom"]
    V81 --> V82["8.2<br/>vector search"]
    V82 --> V90["9.0<br/>hash-field TTLs, multi-DB in CME"]
    V90 --> V91["9.1<br/>efficiency + tenant isolation"]
```

*Say it in one line:* Redis OSS ends at 7.1 on ElastiCache; Valkey is the continuation line, upgradeable in place, and every 8.x/9.x feature in this guide hangs off this axis.


| Engine version | Landed on ElastiCache | What it brought |
|---|---|---|
| Redis OSS ≤ 7.1 | legacy | Last Redis OSS line on ElastiCache. Functions (7.0), sharded pub/sub, ACL improvements. Still supported; upgrade path to Valkey is in-place. |
| Valkey 7.2 | Oct 2024 | Drop-in fork baseline; ~20% lower node price and ~33% lower serverless price vs Redis OSS on ElastiCache; serverless minimum billable size dropped to 100 MB. |
| Valkey 8.0 | Nov 2024 | Rearchitected async I/O threading (dramatic per-node throughput gains); ~32 bytes/key memory savings; per-slot dictionaries and metrics; serverless scales to 5M RPS per cache in minutes (~5× faster scale-out than 7.2); dual-channel replication for faster, lower-pressure full syncs. |
| Valkey 8.1 | Jul 2025 | New open-addressing hash table (up to ~20% memory reduction on common key/value shapes, ~10% pipelined throughput gain); native Bloom filter type (~98% memory reduction vs Set for membership tests); `COMMANDLOG` for slow/large-request/large-reply capture; `SET ... IFEQ` conditional update; large speedups to `ZRANK`, `PFMERGE`/`PFCOUNT`, `BITCOUNT`. |
| Valkey 8.2 | late 2025 | Vector similarity search built on the valkey-search module — microsecond-latency ANN search co-located with your cache data. |
| Valkey 9.0 | May 2026 | Valkey Search as a first-class capability; **hash field expiration** (TTL per hash field — long-awaited); **multiple logical databases in cluster mode** (lightweight namespaces for multi-tenancy and standalone→cluster migrations). |
| Valkey 9.1 | Jun 2026 | Further throughput and memory-efficiency work, stronger isolation primitives for multi-tenant/shared clusters, new operational commands, expanded observability. |

Two practical consequences. First, **there is no reason to start a new workload on Redis OSS in ElastiCache**: Valkey is cheaper, faster, and where all new capability lands, and upgrades from any Redis OSS version to Valkey are online, in-place, no-downtime operations (cross-engine upgrade). Second, version choice is now a feature decision, not a risk decision — e.g., pick ≥9.0 if per-field hash TTLs simplify your data model (they frequently do for session-like and entitlement-like hashes).

### 1.4 When ElastiCache is the right tool — and when it is not

ElastiCache (Valkey) is the right substrate for: read acceleration in front of Aurora/Sybase-class systems of record, shared state that must be sub-millisecond (sessions, feature flags, reference data), rate limiting and admission control, idempotency/dedupe stores, leaderboards and counters, lightweight queues and streams buffering, and distributed coordination *for efficiency* (not correctness — §22.1).

It is the wrong tool when you need durable, transactional truth (that is Aurora/DynamoDB territory — a cache that can be rebuilt from the system of record is a cache; one that cannot is an unacknowledged database), when the working set is petabyte-scale cold data, or when you need multi-item ACID semantics across shards. Its sibling **MemoryDB** exists precisely for the "Redis API but durable" niche: it adds a Multi-AZ transaction log so writes survive node loss with strong consistency on the primary, at higher write latency (single-digit ms) and cost. The clean rule: *ElastiCache accelerates a system of record; MemoryDB can be one.* In a corporate-actions or ledger context, entitlement results, positions, and journal state belong in the system of record; ElastiCache holds recomputable projections of them.

---

## 2. Inside the engine: event loop, threading, memory management

### 2.1 The event loop and the single-threaded core

The defining architectural fact: **command execution is single-threaded**. One main thread runs an event loop (epoll on Linux via the `ae` abstraction) that multiplexes thousands of client sockets. A command's lifecycle is: socket readable → read bytes → parse RESP → look up command table → execute against in-memory structures → append reply to client output buffer → socket writable → write bytes.

Why this design wins for a cache: operations on hash tables and skiplists take microseconds, so the bottleneck was historically network I/O and syscalls, not CPU on the data structures. Single-threaded execution buys you atomicity of every command (and every Lua script/`MULTI` block) with zero locks, zero contention, and perfectly predictable data-structure state. It also gives you the engine's sharpest edge: **any slow command blocks every client**. A 500 ms `KEYS *` or a 2 M-member `SMEMBERS` is a 500 ms outage for all callers on that shard. Internalize the discipline: every command you send should be O(1) or O(log N), or explicitly bounded (`SCAN`, `SRANDMEMBER count`, `LRANGE 0 99`).

### 2.2 The threading evolution — and what Valkey 8 actually changed
**Figure 2 — What Valkey 8 threading actually changed**

```mermaid
flowchart LR
    subgraph OLD["Redis OSS / Valkey 7.2 model"]
        direction TB
        C1["Clients"] --> M["One main thread:<br/>read, parse, execute, reply"]
    end
    subgraph NEW["Valkey 8+ async I/O model"]
        direction TB
        C2["Clients"] --> IO["I/O threads:<br/>socket reads, protocol parsing,<br/>reply writes"]
        IO --> X["Single command thread:<br/>executes commands serially"]
        X --> IO
    end
    OLD -. "evolves to" .-> NEW
```

*Say it in one line:* Valkey 8 moved networking and parsing onto helper threads, but commands still execute one at a time — atomicity is preserved, and one slow command still stalls everyone.


The engine was never literally one thread. The timeline:

- **Redis 4.0** added background threads for lazy freeing (`UNLINK`, `FLUSHALL ASYNC`) so releasing a huge object doesn't stall the loop, and for closing sockets and fsync.
- **Redis 6.0** added `io-threads`: worker threads that perform the read/parse and write syscalls while the main thread still executes every command. Off by default, write-side only unless `io-threads-do-reads yes`, and the main thread stalled at synchronization barriers — real-world gains were modest.
- **Valkey 8.0** rearchitected this into genuinely **asynchronous I/O threading**: I/O threads run concurrently with the main thread rather than in lockstep phases, handle both directions, offload reply construction, and — critically — perform **batched memory prefetching** of dictionary entries so that by the time the main thread executes a command, the relevant cache lines are already warm. The main thread's job shrinks toward pure data-structure mutation. AWS and the Valkey project cite on the order of ~3× throughput versus the 7.2 lineage, with ElastiCache nodes measured beyond a million RPS on large Graviton3 instances. Valkey 8.1's new open-addressing hash table (replacing chained `dict` buckets with a cache-line-friendly layout) compounds this and cuts per-key overhead by up to ~20 bytes.

The operational takeaway did not change: correctness reasoning is still "one command at a time, atomically." What changed is capacity planning: pre-Valkey-8, a node saturated one core (`EngineCPUUtilization`) around 100–200k simple ops/s and vertical scaling beyond ~2–4 vCPUs bought little; on Valkey 8+, larger nodes scale throughput meaningfully with core count. Your alarms must reflect which regime you run (§14).

### 2.3 Memory management internals
**Figure 3 — Where node memory actually goes**

```mermaid
flowchart TB
    subgraph NODE["Node RAM (instance memory)"]
        direction TB
        subgraph MM["maxmemory — what the engine may use"]
            direction TB
            DS["Dataset: keys + values<br/>+ per-key metadata overhead"]
            OV["Runtime overheads: client output buffers,<br/>replication backlog, engine structures"]
        end
        RESV["reserved-memory-percent (25%):<br/>headroom for forks and bursts"]
        FR["Allocator fragmentation<br/>(RSS above logical used_memory)"]
    end
    FORK["BGSAVE / full-sync fork:<br/>copy-on-write spike ~ write rate x fork duration"] -. "consumes the headroom" .-> RESV
```

*Say it in one line:* Plan on roughly 60% of instance RAM for your dataset — the reserved 25%, runtime overheads, and fragmentation own the rest, and forks spike into the headroom exactly when you are busiest.


The engine allocates through **jemalloc**. Every key is an entry in a global hash table (per-slot tables in cluster mode since Valkey 8) mapping an SDS string key → a `robj` (redisObject) header carrying type, encoding, LRU/LFU metadata, refcount, and a pointer to the payload structure.

Facts with direct sizing consequences:

**SDS strings.** Keys and string values are Simple Dynamic Strings: length-prefixed, binary-safe, O(1) length, with a small header (3–9 bytes by size class). Short strings are cheap, but *every* key also pays hash-table entry overhead — historically ~50–100 bytes per key all-in; Valkey 8.0 shaved ~32 bytes and 8.1's hash table more again. A cache of 100 M tiny keys is dominated by overhead, not data; this is why hash-packing (§3) and Bloom filters exist.

**Shared integers and embstr.** Integer string values in [0, 9999] are shared singletons (zero marginal cost). String values ≤ 44 bytes use `embstr`: the robj and the SDS in a single allocation — one cache miss instead of two to read. Keep hot values under that threshold when you can; it is measurable at scale.

**Fragmentation.** jemalloc bins allocations by size class; workloads that churn values across size classes fragment. Watch `mem_fragmentation_ratio` (INFO): ~1.0–1.3 is healthy; sustained > 1.5 means RSS greatly exceeds live data and you are paying for it. `activedefrag yes` lets the engine relocate allocations incrementally in the event loop (small latency cost). Ratio < 1.0 means swapping — an emergency on any cache.

**Copy-on-write forks.** `BGSAVE` (RDB) and legacy full-sync fork the process; the child walks memory while the parent keeps serving. Every page the parent dirties during the walk is copied — a write-heavy workload during a snapshot can transiently need up to ~2× memory. This is the reason for ElastiCache's **`reserved-memory-percent` (default 25%)**: headroom for COW, replication output buffers, and client buffers. Do not reclaim it to "fit more data"; you are spending your failover and snapshot safety margin. (Valkey 8's dual-channel replication, §5.3, and ElastiCache's practice of snapshotting on a replica both reduce — but do not eliminate — the pressure.)

**Lazy freeing.** `DEL` of a 5 M-entry hash frees synchronously in the loop; `UNLINK` moves the free to a background thread. On ElastiCache set `lazyfree-lazy-user-del yes` (and the `-expire`, `-eviction`, `-server-del` variants) so large deletions and evictions never stall the loop. From Java, prefer `unlink()` where the client exposes it.

### 2.4 RESP2, RESP3, and why the protocol version matters

The wire protocol is RESP: length-prefixed, pipelinable, trivially parseable. RESP3 (`HELLO 3`) adds typed replies (maps, doubles, big numbers) and — the part that matters architecturally — **push messages**: out-of-band frames on a normal connection. Push frames are what make server-assisted client-side caching (`CLIENT TRACKING`, §21.2) possible without dedicating a pub/sub connection. Lettuce, Jedis, and GLIDE all speak RESP3; ElastiCache supports it on 7.x+/Valkey. Pipelining — writing N commands before reading N replies — remains the single cheapest throughput lever in the protocol: it amortizes network round trips and lets the engine's I/O batching shine. A pipelined workload can run 5–10× the throughput of ping-pong request/response at identical infrastructure.

## 3. Data structures and their internal encodings

Every logical type has at least two physical encodings: a compact, cache-friendly one for small cardinalities and a pointer-based one for large. The engine converts upward automatically (never back down) when thresholds are crossed. `OBJECT ENCODING key` shows the current encoding; the thresholds are parameter-group settings. This is not trivia — the difference between 100 M keys stored as individual strings versus packed into listpack-encoded hashes can be a 5–10× memory difference and is the highest-leverage schema decision you make.

| Type | Small encoding | Large encoding | Conversion thresholds (defaults) |
|---|---|---|---|
| String | `int` / `embstr` (≤44 B) | `raw` | value length |
| Hash | `listpack` (flat byte-packed kv sequence) | hash table | `hash-max-listpack-entries 128`, `hash-max-listpack-value 64` |
| List | `quicklist` — a doubly linked list *of listpacks* | (same structure, more nodes) | `list-max-listpack-size 128` per node |
| Set | `intset` (sorted ints) → `listpack` | hash table | `set-max-intset-entries 512`, `set-max-listpack-entries 128` |
| Sorted set | `listpack` | skiplist + hash table | `zset-max-listpack-entries 128`, `zset-max-listpack-value 64` |
| Stream | radix tree of listpack-packed entry macro-nodes | — | append-optimized by design |

The details worth carrying in your head:

**Listpack** replaced ziplist (7.0) — a single contiguous allocation of serialized elements. O(N) to modify, but for N ≤ 128 that is nanoseconds, and the locality is superb. The classic optimization: instead of `SET user:1001:email ...`, `SET user:1001:tier ...` (each paying full per-key overhead), store `HSET user:1001 email ... tier ...` — one key, listpack-encoded, often 5× smaller. Taken further, sharded hash-packing (bucketing many logical keys into ~100-field hashes by `id % buckets`) is how teams fit billion-object datasets into memory; its historical cost — no per-item TTL inside a hash — is finally gone on **Valkey 9.0+, where `HEXPIRE`/`HPEXPIRE`/`HTTL` give per-field TTLs**. That single feature obsoletes a decade of workarounds for session stores, per-attribute caching, and entitlement snapshots.

**Sorted sets** at scale are a skiplist (probabilistic multi-level linked list, O(log N) rank/range operations) *plus* a hash for O(1) member→score. Memory is paid twice; range queries (`ZRANGEBYSCORE`, `ZRANK`) are why. Time-indexed data (event timelines, order books, retry schedules) belongs here.

**Streams** are a radix tree over macro-nodes of listpack-packed entries: append-only, O(1) append, range-readable by ID (`ms-seq`), with consumer groups providing per-consumer delivery state (PEL — pending entries list), `XACK`, `XAUTOCLAIM` for crash recovery, and capped retention (`XADD ... MAXLEN ~ N`). Think "lightweight in-memory Kafka partition": excellent as a buffer or work queue in front of a durable log, not a replacement for one (replication is async; an un-replicated tail can be lost on failover).

**Probabilistic types.** HyperLogLog (`PFADD`/`PFCOUNT`) — ~12 KB for cardinality estimation at ~0.81% error regardless of set size. **Bloom filters (Valkey 8.1+)** — native `BF.*` membership testing at ~2% of Set memory; the right structure for "have we seen this ID?" negative checks at the billions scale (dedupe pre-filters, crawler frontiers). Both trade exactness for orders-of-magnitude memory — know which of your use cases tolerate that.

**Bitmaps and Geo.** Bitmaps are strings addressed by bit (`SETBIT`/`BITCOUNT`) — per-user daily-activity flags for 10 M users in ~1.2 MB/day. Geo commands are sugar over a sorted set with geohash-interleaved scores.

**Valkey Search (8.2/9.0+).** Secondary indexing and vector ANN search (`FT.CREATE`/`FT.SEARCH`) executing inside the cache at microsecond latencies — relevant if you are co-locating embedding lookup or attribute search with cached entities rather than running a separate vector store.

## 4. Expiration and eviction internals
**Figure 4 — Expiration and eviction are two different machines**

```mermaid
flowchart TB
    subgraph EXP["Expiration — driven by TTL, not memory"]
        direction TB
        A["Key accessed"] --> B{"TTL passed?"}
        B -- "yes" --> C["Lazy delete, return miss"]
        B -- "no" --> D["Serve value"]
        E["Active cycle at 10 Hz: sample ~20 volatile keys,<br/>loop again while more than 25% were expired"]
    end
    subgraph EVI["Eviction — driven by memory pressure"]
        direction TB
        W["Write arrives at maxmemory"] --> P{"maxmemory-policy"}
        P -- "noeviction" --> X["Writes fail with OOM"]
        P -- "volatile-*" --> Q{"Any keys carrying a TTL?"}
        Q -- "no" --> X
        Q -- "yes" --> S["Sample candidates, evict by<br/>approximated LRU / LFU"]
        P -- "allkeys-*" --> S
    end
```

*Say it in one line:* TTLs fire lazily on access plus a background sampling loop; eviction only wakes at maxmemory — and volatile-* with no TTLs on keys silently degenerates into noeviction.


These are different machines and confusing them causes real incidents. **Expiration** removes keys whose TTL has elapsed. **Eviction** removes keys (expired or not) because memory is full. A healthy cache is governed by the first; sustained reliance on the second is a sizing decision you should be making deliberately.

### 4.1 How TTLs actually fire

TTLs live in a separate per-database dict of key→expiry-ms. Deletion happens two ways. **Lazily:** any access to an expired key deletes it first and proceeds as a miss. **Actively:** ~10×/second the engine samples 20 keys from the TTL dict, deletes the expired, and *repeats immediately if >25% of the sample was expired*, budget-capped per cycle. Consequences: (1) expired-but-unvisited keys linger and count against `maxmemory` until sampled — a mass of keys expiring simultaneously is reclaimed gradually, not instantly; (2) that >25% loop means synchronized expiry storms consume expire-cycle CPU — always **jitter your TTLs** (§19.2); (3) replicas do not expire keys themselves — the primary sends explicit `DEL`/`UNLINK` on expiry, and replicas answer reads for logically-expired keys as misses. Under replication lag, a replica read can therefore briefly return a value the primary already expired — one of several reasons replica reads are "eventually consistent" (§13.4).

### 4.2 Eviction: policies and the approximated-LRU machinery

At `maxmemory`, each write triggers the eviction path governed by `maxmemory-policy`:

| Policy | Candidate pool | Use when |
|---|---|---|
| `noeviction` | — writes fail with OOM error | Cache-as-critical-store; you'd rather fail loudly (queues, locks, idempotency keys) |
| `volatile-lru` *(ElastiCache default)* | keys with TTL | Mixed workloads where TTL-less keys are precious |
| `allkeys-lru` | all keys | Pure cache; the usual right answer |
| `allkeys-lfu` / `volatile-lfu` | all / TTL'd | Zipfian access where frequency beats recency (hot reference data + scan-ish tails) |
| `volatile-ttl` | keys with TTL, shortest first | Approximate "expire soonest first" |
| `allkeys-random` / `volatile-random` | — | Rarely; cheapest CPU |

Note the trap in the default: **`volatile-lru` with no TTLs set degenerates to `noeviction`** — writes start failing at maxmemory. If you run a pure cache, set `allkeys-lru` (or `-lfu`) explicitly in your parameter group.

The engine does not maintain a true LRU list (24 bytes/key of pointer overhead — unacceptable). Each robj carries a 24-bit clock; eviction samples `maxmemory-samples` (default 5) random keys into a 16-slot eviction pool ordered by idle time and evicts the best candidate, repeating until under the limit. It is *approximated* LRU — with sampling at 10 it closely tracks true LRU. LFU replaces the clock with an 8-bit logarithmic counter (probabilistic increment, so it saturates slowly) plus a decay timer (`lfu-decay-time`) so old popularity fades. LFU is the better default for reference-data caches with heavy skew; LRU is safer when access patterns shift abruptly (LFU's counters lag regime changes).

**Operational reading:** nonzero `Evictions` with `DatabaseMemoryUsagePercentage` pinned near 100 means the working set exceeds capacity — either by design (fine, if hit rate holds) or as a slow-motion incident (hit rate sagging, DB load climbing). `Reclaimed` (expirations) is normal metabolism; `Evictions` is pressure.

## 5. Replication and persistence internals
**Figure 5 — PSYNC: partial resync vs the expensive full sync**

```mermaid
sequenceDiagram
    participant R as Replica
    participant P as Primary
    R->>P: PSYNC replication-id offset
    alt offset still inside the replication backlog
        P-->>R: +CONTINUE (partial resync)
        P-->>R: stream of missed write commands
    else replica too far behind, or id mismatch
        P-->>R: +FULLRESYNC
        Note over P: fork a child, snapshot dataset (COW),<br/>buffer new writes for the replica
        P-->>R: snapshot transfer (Valkey 8: dual channel,<br/>snapshot and live stream on separate connections)
        P-->>R: buffered writes, then steady-state stream
    end
    Note over R,P: Replication is asynchronous: replica reads can be stale,<br/>and failover can lose writes acked only by the old primary
```

*Say it in one line:* A replica that fell out of the backlog forces a fork-and-snapshot on the primary at the worst possible moment — size the backlog and watch full-sync metrics like an SLO.


### 5.1 Asynchronous replication mechanics

Replication is **asynchronous and primary→replica**. The primary applies a write, replies to the client, and *then* streams the write to replicas. There is no quorum acknowledgment in the standard path — `WAIT N timeout` exists to block until N replicas have the offset, but it is flow control, not durability (it doesn't make earlier writes safe retroactively, and ElastiCache failover doesn't consult it). Design consequence: **an acknowledged write can be lost in failover** if the primary dies before the stream reaches the promoted replica. Typical loss windows are milliseconds (`ReplicationLag` metric), but the window is real. Anything that cannot tolerate this belongs in Aurora/DynamoDB/MemoryDB, with the cache as a projection — the same reasoning that puts an outbox row in the source database rather than trusting a dual write.

The machinery: each primary has a **replication ID** and a monotonically increasing byte **offset**; every replica tracks the offset it has applied. The primary keeps a ring buffer — the **replication backlog** — of the recent stream. A replica that disconnects briefly reconnects with `PSYNC <replid> <offset>`; if the offset is still in the backlog, it receives only the delta (**partial resync**). If not — or on first attach — a **full sync** occurs: the primary produces an RDB snapshot of the whole dataset, ships it, and the replica loads it, then the stream resumes. On a promoted replica the replication ID changes, but the old ID is remembered so surviving replicas can still partial-resync to the new primary after failover — this is why modern failovers rarely trigger full-sync storms.

### 5.2 Full sync: the expensive event

Classic full sync forks for RDB (COW memory pressure, §2.3) and buffers *all writes occurring during the transfer* in the replica's client output buffer on the primary — on a write-heavy multi-hundred-GB shard this buffer can grow enormous and, if it exceeds `client-output-buffer-limit replica`, the sync aborts and restarts: the infamous full-sync loop. This is why "add a replica" or "replace a failed node" is the moment an undersized, write-hot cluster tips over, and a core reason reserved memory exists.

**Valkey 8.0's dual-channel replication** restructures this: the RDB payload flows on a dedicated channel directly from the background save while the live replication stream flows in parallel on the main channel to the replica (which buffers it locally), instead of accumulating in primary-side output buffers. Result: materially faster syncs and far less memory amplification on the primary — one of the strongest unadvertised reasons to be on ≥8.0 for large, write-heavy shards.

### 5.3 Persistence on ElastiCache: what actually protects your data

Open-source persistence is RDB (point-in-time binary snapshots; compact, fast to load, loses the tail since last snapshot) and AOF (command log with fsync policies; smaller loss window, slower recovery, rewrite machinery). **On ElastiCache, AOF is effectively not the story**: it is unsupported with cluster mode and with Multi-AZ auto-failover (i.e., every configuration you should be running), and the platform's durability posture is instead: (1) **Multi-AZ replication with automatic failover** as the availability mechanism, (2) **snapshots (RDB) taken from a replica** — avoiding primary fork impact — on schedule or on demand, retained and exportable to S3, and (3) **Global Datastore** for cross-region survivability (§9.2). Restores create a *new* cluster/cache from a snapshot. Treat the platform's guarantee as: *node loss → seconds-to-tens-of-seconds of failover and a milliseconds-scale write-loss window; AZ loss → same; region loss → promote the Global Datastore secondary with a sub-minute RTO and ~sub-second RPO.* Anything stricter → it isn't a cache.

## 6. Cluster mode internals: slots, gossip, failover

### 6.1 The slot map

Cluster mode partitions the keyspace into **16,384 hash slots**: `slot = CRC16(key) mod 16384`. Each shard (primary + replicas) owns a contiguous or arbitrary set of slots. **Hash tags** override the input: only the substring inside the first `{...}` is hashed, so `acct:{7781}:positions` and `acct:{7781}:balance` co-locate — the mechanism that makes multi-key ops (`MGET`, `SUNIONSTORE`, Lua touching several keys, `MULTI`) possible in cluster mode, since any multi-key operation must land entirely in one slot or fail with `CROSSSLOT`. Design key schemas so that keys you must touch atomically share a tag — and only those, or you've re-created a hot shard by hand.

Historically cluster mode allowed only database 0; **Valkey 9.0 lifts this**, supporting multiple logical databases in cluster mode — genuine lightweight namespacing for multi-tenant caches and for migrating standalone deployments that used `SELECT`.

### 6.2 Topology, gossip, and client redirection
**Figure 6 — MOVED vs ASK — how resharding stays online**

```mermaid
sequenceDiagram
    participant C as Smart client (slot map cached)
    participant A as Shard A (old slot owner)
    participant B as Shard B (new slot owner)
    C->>A: GET k
    alt slot fully migrated
        A-->>C: MOVED, slot now lives on B
        Note over C: rewrite cached slot map (permanent)
        C->>B: GET k
        B-->>C: value
    else slot mid-migration
        A-->>C: ASK, try B for this key
        C->>B: ASKING, then GET k (one shot, map unchanged)
        B-->>C: value
    end
```

*Say it in one line:* MOVED means update your slot map forever; ASK means just this once while the slot is in flight — smart clients absorb both, which is the whole reason resharding is an online operation.


Every node knows the full slot map. Nodes converse on the **cluster bus** (data port + 10000, binary protocol) exchanging gossip: heartbeats, node liveness suspicions, config **epochs** (monotonic versions that arbitrate conflicting slot claims). Smart clients (Lettuce, Jedis's `JedisCluster`, GLIDE) bootstrap by fetching the slot map (`CLUSTER SLOTS`/`SHARDS`) and route each command directly to the right node. If routing is stale, the node answers `-MOVED slot host:port` (permanent — refresh your map) or `-ASK` (one-off redirect during live slot migration; follow it with `ASKING`, don't update the map). During ElastiCache online resharding, slots migrate key-by-key while both source and target serve traffic via this ASK dance — clients see brief per-key latency bumps, not downtime, *provided the client handles redirects and refreshes topology properly* (§16).

### 6.3 Failover in cluster mode
**Figure 7 — Cluster failover: election by majority of primaries**

```mermaid
sequenceDiagram
    participant CL as Clients
    participant P1 as Shard primary (failing)
    participant RP as Replica of that shard
    participant OP as Primaries of other shards
    Note over P1: stops responding / partitioned
    OP->>OP: gossip marks P1 PFAIL, then FAIL
    RP->>OP: request votes (config epoch + 1)
    OP-->>RP: majority of primaries grant the vote
    Note over RP: promoted — writes to this shard were paused<br/>(budget roughly 10–30 seconds)
    CL->>RP: topology refresh discovers the new primary, writes resume
```

*Say it in one line:* CME elects a replacement by majority vote of the primaries; CMD instead flips DNS on the primary endpoint — either way, your client's refresh and DNS discipline decides how long you are actually down.


When a primary stops responding, replicas and peers mark it PFAIL→FAIL via gossip quorum (governed by `cluster-node-timeout`). An eligible replica (best replication offset wins priority) requests votes; a **majority of primaries** must grant them (epoch-guarded, so exactly one winner) and the replica promotes, bumps the epoch, claims the slots, and broadcasts. Clients discover via MOVED/refresh. ElastiCache orchestrates and accelerates this — in practice you should engineer for **primary-shard write unavailability of roughly 10–30 seconds** during an unplanned failover, with reads on replicas continuing throughout. Note the arithmetic: majority *of primaries* means a 2-shard cluster cannot self-elect if one primary's whole AZ vanishes without the control plane's help — one more reason ≥3 shards spread across 3 AZs is the resilient shape, and why ElastiCache's managed orchestration (which can intervene beyond raw open-source election) is doing more for you than it advertises.

---

# Part II — ElastiCache Architecture

## 7. Deployment topologies, endpoints, and the control plane

### 7.1 The three shapes
**Figure 8 — The three deployment shapes in one picture**

```mermaid
flowchart TB
    subgraph CMD["Cluster Mode Disabled — one shard"]
        direction TB
        PE["Primary endpoint<br/>(DNS flips on failover)"] --> P0["Primary"]
        RE["Reader endpoint"] --> R0["Replicas"]
        P0 -. "async replication" .-> R0
    end
    subgraph CME["Cluster Mode Enabled — sharded"]
        direction TB
        CFG["Configuration endpoint<br/>serves the slot map"]
        subgraph S1["Shard 1: slots 0–8191"]
            P1["Primary"] -.-> RR1["Replica"]
        end
        subgraph S2["Shard 2: slots 8192–16383"]
            P2["Primary"] -.-> RR2["Replica"]
        end
        CFG --- S1
        CFG --- S2
    end
    subgraph SVL["Serverless"]
        direction TB
        EP["Single endpoint"] --> PX["AWS-managed proxy fleet"] --> MS["Auto-scaled shards<br/>(to ~5M RPS per cache)"]
    end
```

*Say it in one line:* One shard behind DNS, many shards behind a slot map, or shards you never see behind a proxy — every operational behavior in Part III follows from which shape you picked.

**Figure 9 — Choosing a shape (the honest decision tree)**

```mermaid
flowchart TD
    Q1{"Dataset or write load beyond<br/>one node's ceiling?"} -- "yes" --> CME2["Cluster Mode Enabled"]
    Q1 -- "no" --> Q2{"Spiky, unpredictable traffic,<br/>or want zero capacity ops?"}
    Q2 -- "yes" --> SV2["Serverless<br/>(ECPU pricing, 100 MB floor)"]
    Q2 -- "no" --> Q3{"Client can speak the<br/>cluster protocol?"}
    Q3 -- "yes" --> CME1["CME at 1 shard —<br/>keeps online resharding open"]
    Q3 -- "no, legacy constraint" --> CMD1["Cluster Mode Disabled"]
```

*Say it in one line:* Default to CME even at one shard so the resharding door stays open; pick serverless when traffic is spiky or ops attention is scarce; accept CMD only when a legacy client forces it.


**Cluster mode disabled (CMD).** One shard: a primary plus 0–5 read replicas, spread across AZs. Full keyspace on every node, so capacity ceiling = one node's memory and one node's write throughput. You get a **primary endpoint** (DNS, always points at the current primary) and a **reader endpoint** (DNS that spreads *new connections* across replicas — note: it balances connections, not requests; a long-lived connection sticks to one replica). Failover = ElastiCache promotes a replica and **repoints the primary endpoint's DNS**. Your client stack must therefore honor low DNS TTLs (§16.4) — the classic CMD outage is a JVM caching the old A-record forever.

**Cluster mode enabled (CME).** 1–500 shards (max 500 nodes total; e.g., 500×0 replicas, 100×4), each shard owning a slot range with its own replicas. One **configuration endpoint**; smart clients bootstrap from it and then talk to nodes directly. Failover is per-shard replica promotion (§6.3) — no DNS flip on the write path, discovery via topology refresh. CME is the default recommendation even at one shard ("CME with 1 shard"): you keep online resharding, per-shard failover semantics, and a growth path without a client-model migration later.

**Serverless.** No nodes to size; a single endpoint; capacity and sharding are AWS's problem (§8).

### 7.2 What the control plane owns

Provisioning into your VPC (each node = an ENI in your subnets — data traffic never leaves your VPC), parameter groups (engine config; some params managed/immutable), subnet groups, security groups, maintenance windows (patching; on Multi-AZ, patches roll replica-first then failover — you see a failover blip, not downtime), engine upgrades (online, replicas first; cross-engine Redis→Valkey included), snapshot scheduling, event stream (SNS/console: failovers, node replacements, snapshot completion — pipe these into your alerting), and CloudWatch metric emission. Internalize that **node replacement is routine**: hardware degradation, patching, and scaling all replace nodes under you. Architecture and clients must treat any individual node as ephemeral; only the endpoints and the replication group are durable identities.

### 7.3 Node families (provisioned mode), July 2026

| Family | Profile | Use |
|---|---|---|
| **R7g** (Graviton3) | Memory-optimized, ~13 GiB→419 GiB, DDR5 bandwidth, up to ~30 Gbps net | Default for production caches |
| **M7g** | General purpose, better $/vCPU, less RAM per vCPU | Throughput-heavy, moderate data |
| **C7gn** | Network-optimized (up to 200 Gbps) | Extreme RPS / large-value pipelines where network allowance, not memory, binds |
| **R6gd** | R6g + NVMe SSD (~5× total capacity) | Data tiering (§9.1) |
| **T4g** | Burstable, tiny | Dev/test only — CPU credits make production behavior bimodal |

Per-node hard limits to memorize: **65,000 client connections** (fixed `maxclients`), **512 MB max item size** (design ceiling ~100 KB; see big keys §20.3), network baseline vs burst allowances per instance size (§11.3).

## 8. ElastiCache Serverless internals

Serverless is not "auto-scaled nodes." The architecture: your clients connect to a single endpoint terminating on a **proxy fleet** inside your VPC boundary; proxies multiplex your (possibly tens of thousands of) connections onto pooled backend connections, route each command by slot to a horizontally managed pool of storage shards, and hide all topology change. Behind the proxies, ElastiCache continuously watches traffic and **scales both out (slots redistribute across more shards) and up**, with per-slot dictionaries (Valkey 8+) making slot movement cheap — this is why serverless on Valkey 8 can ramp to ~5 M RPS per cache within minutes and why the minimum footprint fell to 100 MB (a serverless Valkey cache costs single-digit dollars/month at floor). Capacity is bought in **ECPUs** (each read/write consumes ECPUs proportional to data transferred — up to 1 KB per unit — and to vCPU-time for expensive commands) plus GB-hours of storage; you can cap spend with usage limits.

What the abstraction changes for you as a client engineer: topology refresh, MOVED handling, and shard awareness disappear (the proxy owns them); `NewConnections` behavior matters differently (connection *establishment* is comparatively expensive — reuse connections, don't churn); a few multi-key/admin behaviors are constrained by the proxy (cross-slot restrictions still apply; verify any exotic command against the serverless docs); and both a primary and a reader-style consistency mode exist (`READONLY` connections may be served from replicas with the usual staleness caveat). Trade-off summary: **serverless wins for spiky, unpredictable, or small workloads and for teams who don't want capacity engineering; provisioned wins on steady high-throughput cost (the crossover comes fast at sustained hundreds of thousands of RPS) and when you need parameter-group control, data tiering, or exact node-level tuning.**

## 9. Data tiering and Global Datastore

### 9.1 Data tiering (R6gd)

On R6gd nodes the engine keeps **all keys and hot values in RAM** and transparently moves **cold values** (LRU-selected) to local NVMe SSD; a read of a tiered value fetches it back with a small added latency (sub-millisecond, typically ~+300–500 µs) — invisible to the client except in the tail. Total capacity ≈ 5× the equivalent memory-only node at ~60%+ lower cost at full utilization; clusters scale to hundreds of TB. The fit test is precise: **works when ≲20% of the dataset is hot** and values are meaningfully larger than keys (keys never tier; a dataset of tiny values under huge keys gains little). Wrong fit: uniformly random access (constant SSD churn) or strict-tail-latency SLOs. It is a provisioned-mode, R6gd-only feature.

### 9.2 Global Datastore

Cross-region replication for CME clusters: one **primary region** (read-write) and up to two **secondary regions** (read-only replicas of the whole cluster), linked by asynchronous, dedicated cross-region replication. Expectations to engineer against: **RPO typically under a second** (watch the lag metric; it is your real RPO), **RTO under a minute** for a controlled secondary promotion — promotion detaches the secondary into an independent, writable cluster (regional failover is *your* runbook decision, not automatic). Uses: region-DR for the cache tier, and read locality for multi-region read-heavy apps (each region's app reads its local replica cluster, writes go to the primary region). Requires compatible engine versions and TLS-capable configurations; secondaries reject writes, so your application's region-awareness must route writes correctly. Note what it is *not*: multi-primary. There is no conflict resolution because there are no concurrent writers.

## 10. Security model

Defense in depth, layer by layer. **Network:** VPC-only ENIs, security groups as the primary reachability control (allow 6379/6380 from app SGs only), no public endpoints; cross-VPC via peering/Transit Gateway/PrivateLink patterns. **Encryption:** in transit — TLS termination in the engine (enable at creation for provisioned; always-on for serverless); at rest — KMS-encrypted storage, snapshots, and (tiering) SSD. TLS costs a few percent CPU and slightly higher connect latency — connection reuse matters more with it on. **Authentication:** three tiers. Legacy AUTH token (single shared password) → avoid. **RBAC** (6.0+): named users with ACL rule strings (command categories like `+@read -@dangerous`, key patterns like `~app:*`, channel patterns) collected into a **user group** attached to the cache; run least-privilege app users and neutralize the `default` user. **IAM authentication** (7.0+/Valkey): the user's "password" is a short-lived **SigV4-signed token (15-minute validity)**; TLS required. Critical mechanics: the token is checked at *connection* time — established connections survive token expiry (ElastiCache enforces a periodic re-auth/refresh cycle on long-lived connections, which your credentials provider must satisfy, §16.3), and reconnects need a *fresh* token, so your client must generate per-connect, never cache a static string. IAM auth collapses secret rotation into IAM policy — the right answer for financial-services environments where credential handling is audited. **Compliance posture:** ElastiCache carries the usual attestations (PCI DSS, SOC, HIPAA-eligibility); your side of the shared model is SGs, RBAC scoping, KMS key policy, and not putting regulated cleartext into keys (keys appear in logs, SCAN output, and slowlogs — put identifiers in keys, sensitive payloads only in values, encrypted at the application layer if classification demands).

---

# Part III — Capacity, Scalability, Resiliency

## 11. Capacity planning: the sizing math

### 11.1 Memory sizing
**Figure 10 — Capacity planning is a loop, not a formula**

```mermaid
flowchart LR
    A["Measure real bytes per key<br/>(MEMORY USAGE on production samples)"] --> B["Dataset = key count x bytes x growth"]
    B --> C["Usable per node ~ 0.60 x instance RAM<br/>(reserved 25% + overheads + fragmentation)"]
    C --> D["Shards = ceil(dataset / usable)"]
    D --> E{"Validate: EngineCPUUtilization,<br/>network allowance, connection count"}
    E -- "breach" --> F["Scale up or out, or fix encodings,<br/>TTLs, payload sizes"] --> E
    E -- "clear" --> G["Ship with the alarm pack from section 24"]
```

*Say it in one line:* Size from measured bytes-per-key against ~60% of instance RAM, then validate CPU and network allowances — and rerun the loop whenever the workload shifts, not once at design time.


Work the equation, don't guess:

```
required_node_memory = (dataset / usable_fraction) / shard_count

dataset  = Σ over key families: count × (key_bytes + value_bytes + per-key overhead)
           per-key overhead: budget ~50–100 B on Redis/Valkey 7.2; less on 8.1+ —
           measure, don't trust folklore (see below)
usable_fraction = (1 − reserved_memory_percent) × target_utilization
                = 0.75 × 0.80 ≈ 0.60 is a sound production posture
```

So a 300 GB logical dataset on 3 shards wants ~167 GB/node → r7g.8xlarge-class. **Measure real overhead empirically**: load a representative million items into a scratch cache and read `used_memory` from `INFO memory`, or use `MEMORY USAGE key SAMPLES 0` on production-shaped objects. Then apply the structural levers from §3 — hash-packing, encoding thresholds, value compression (§16.6), Bloom filters for membership sets — *before* buying bigger nodes; a 40% memory reduction from schema work is common and permanent.

Keep target utilization ≤ 80% of post-reserve memory. The margin is consumed by: fragmentation drift, replication output buffers during syncs, client output buffers under slow consumers, TTL-storm backlogs, and growth between capacity reviews. `DatabaseMemoryUsagePercentage` sustained > 80 with a non-evicting policy is a countdown timer.

### 11.2 CPU sizing and the two CPU metrics

**`EngineCPUUtilization`** measures the engine's main execution thread; **`CPUUtilization`** measures the whole host. Pre-Valkey-8, the first is the truth (a 16-vCPU node showing 6% host CPU can be hard-saturated at 96% engine CPU); on Valkey 8+ with async I/O threading, host CPU regains meaning as I/O threads absorb work, but command *execution* still serializes — keep alarming on EngineCPU (warn ~65%, act ~85%) and treat host CPU as the I/O-capacity signal. Throughput planning rules of thumb: simple GET/SET on modern Graviton3 nodes runs hundreds of thousands of ops/s per shard (Valkey 8+ pushes toward 7 figures with pipelining); O(log N) zset ops cost several × a GET; Lua and multi-key ops cost what their body costs. When in doubt, benchmark with `valkey-benchmark`/`memtier_benchmark` against a staging replica of your real value-size distribution — value size dominates real-world results and defaults (3-byte values) flatter everyone.

### 11.3 The forgotten dimensions: network and connections

Every instance size has a **baseline network allowance and a burst allowance**; burst credits deplete under sustained load and the throttle is silent except for the CloudWatch metrics `NetworkBandwidthOutAllowanceExceeded` / `...InAllowanceExceeded` / `NetworkConntrackAllowanceExceeded` / `NetworkPacketsPerSecondAllowanceExceeded`. A cache serving 100k RPS of 20 KB values needs ~16 Gbps out — that is a *network* problem (C7gn territory or more shards) long before it is a CPU problem. Alarm on all four allowance metrics at > 0; sustained nonzero values are the root cause behind a large fraction of "mystery latency" tickets. Connections: 65k hard cap/node; each connection costs memory (buffers) and accept-path CPU. Fleet math matters — 400 Fargate tasks × pool of 50 = 20k connections against one primary; with Lettuce's multiplexing you'd run 400 (§15). `CurrConnections` trending up without deploys is a leak; `NewConnections` spikes are churn (misconfigured pools, crash loops, or TLS+auth handshake storms after failover).

### 11.4 Serverless capacity model

You size nothing but you must still *forecast spend*: estimate ECPUs ≈ ops/s × ⌈payload_KB⌉ (plus multipliers for CPU-heavy commands) and storage GB-hours; set usage limits as guardrails. Breakeven intuition: small/spiky/dev workloads are dramatically cheaper serverless; steady multi-hundred-k-RPS workloads are dramatically cheaper provisioned+reserved (1- or 3-year reservations cut node cost up to ~55%). Run the arithmetic annually — the crossover moves with every price cut.

## 12. Scaling operations in practice

**Vertical (provisioned):** change node type online; Multi-AZ groups scale replicas first, then fail over — a brief write blip, no downtime. Scale-up is the low-risk move; scale-*down* is the one that bites (verify post-reserve memory still fits the dataset plus margins *before* initiating).

**Read scaling:** add replicas (≤5/shard, minutes to sync — remember full-sync pressure §5.2 on hot shards; add during troughs). Reads on replicas require client opt-in (`READONLY` in cluster mode / ReadFrom policies §16.2) and acceptance of async-replication staleness.

**Horizontal (CME resharding):** add/remove shards or rebalance slots **online**. Mechanics per §6.2: slots migrate key-by-key under ASK redirection; expect elevated p99 on migrating slots, engine CPU cost on both source and target, and a duration proportional to data volume — schedule for troughs, watch `EngineCPUUtilization` and error rates, and make sure the client's adaptive topology refresh is on or you'll manufacture a redirect storm. Big keys migrate atomically and can stall the loop — audit for them first (§20.3).

**Auto scaling (provisioned CME):** Application Auto Scaling target-tracking or scheduled policies on shard count and/or replica count, driven by `ElastiCachePrimaryEngineCPUUtilization` or `ElastiCacheDatabaseMemoryUsageCountedForEvictPercentage` (and custom metrics). It is deliberately slow (resharding is minutes-to-hours) — treat it as trend-following, not spike absorption; spikes are what headroom and serverless are for.

**Scaling the client fleet is scaling the cache.** Every new app instance adds connections, and deploy waves add cold local caches (thundering herd, §20.1). Include cache connection and warm-up behavior in deployment reviews the way you would DB pool sizing.

## 13. Resiliency engineering: failure modes and recovery

### 13.1 The failure catalog

Engineer against these six, explicitly, with a tested behavior for each:

1. **Primary node loss (Multi-AZ on).** Automatic failover: replica promoted; CMD repoints DNS, CME re-elects per shard. Budget **~10–30 s of write unavailability on the affected shard**, reads largely unaffected, and a milliseconds-scale window of acknowledged-write loss (async replication). Your Java stack's behavior during those seconds — queue? fail fast? serve stale? — is a *design decision you must make on purpose* (§16.5).
2. **Replica loss.** Near-invisible: reads redistribute; replacement node full-syncs (transient primary load).
3. **AZ impairment.** Same as 1–2 at once across shards; ElastiCache places primaries/replicas across AZs. Multi-AZ + ≥3 shards across 3 AZs is the resilient shape, and the configuration behind ElastiCache's **99.99% SLA**.
4. **Full cluster/region loss.** Snapshots restore *data* (RPO = snapshot age) into a *new* endpoint; Global Datastore restores *service* (RPO ≈ replication lag, RTO ≈ your promotion runbook). Decide which you're buying per workload.
5. **Cache unavailable but app alive (the one that actually takes companies down).** The database must survive the resulting miss storm. Load-test "cold cache day" — the difference between a resilient system and one where the cache became a hard dependency by accident. Mitigations: request coalescing (§20.1), serve-stale, backpressure/breakers in the read path, DB-side admission control.
6. **Gray failures.** Node degrading (swap, fragmentation, network flaps) without failing over. Detection is yours: p99 command latency per node, `ReplicationLag` divergence, allowance-exceeded metrics. ElastiCache will eventually replace a sick node; your client's timeout discipline decides whether users noticed.

### 13.2 Testing it

Failover is a button: `TestFailover` API (`aws elasticache test-failover --replication-group-id ... --node-group-id ...`) triggers a real promotion on a shard. Run it in staging quarterly *and* in production under controlled conditions at least once — measuring: client error duration, DNS/topology convergence time, error types thrown by your Java stack, and whether alarms fired. Chaos-test the client too: SIGSTOP a proxy, blackhole the endpoint IP with a security group change, and confirm your timeout+breaker budget holds the app's p99.

### 13.3 Read consistency, stated precisely

Same-connection to the primary: read-your-writes holds. Replica reads: monotonicity and read-your-writes **do not hold** (async replication + connection-level replica pinning + logical-expiry semantics §4.1). Pattern accordingly: route *read-my-recent-write* flows to the primary (ReadFrom policies support this per-operation in Lettuce/GLIDE), let bulk/browse traffic ride replicas, and version cache entries (§19.3) where cross-tier ordering matters. In a corporate-actions pipeline this is the difference between an enrichment step re-reading its own just-written staging state (primary) and a dashboard rendering positions (replica-safe).

## 14. Observability and operations

### 14.1 The metrics that matter (CloudWatch)

| Metric | Meaning | Alarm posture |
|---|---|---|
| `EngineCPUUtilization` | main-thread saturation | warn 65%, act 85% |
| `CPUUtilization` | host incl. I/O threads | context; act if ≫ engine on ≥8.0 (I/O bound) |
| `DatabaseMemoryUsagePercentage` | used/maxmemory | warn 80% (non-evicting), trend always |
| `Evictions` | pressure-driven removals | any sustained nonzero unless by design |
| `Reclaimed` | TTL expirations | baseline; step change = TTL bug |
| `CacheHitRate` (or hits/misses) | effectiveness | regression vs baseline, not absolute |
| `ReplicationLag` | replica staleness (≈ failover RPO) | > 1 s sustained |
| `CurrConnections` / `NewConnections` | fleet behavior | trend/leak; churn spikes |
| `Network*AllowanceExceeded` (4 metrics) | silent throttling | > 0 |
| `SuccessfulReadRequestLatency` / write (serverless) & per-command `*CmdsLatency` | server-side latency | p99 vs SLO |
| `ElastiCacheProcessingUnits` (serverless) | spend/throughput | budget guardrail |

The essential discriminator in incidents: **server-side latency metrics low + client-side latency high ⇒ the problem is network, connections, or your client** (pool exhaustion, event-loop starvation, DNS, GC), not the cache. Emit client-side percentiles (Lettuce's Micrometer integration, §16.7) so this comparison is one dashboard, not an argument.

### 14.2 Engine-level introspection

`SLOWLOG GET` (commands over `slowlog-log-slower-than` µs, execution time only — queueing excluded); Valkey 8.1's **`COMMANDLOG`** extends this to large requests/replies — gold for finding the big-value producer. `LATENCY HISTORY`/`DOCTOR` for spike forensics; `INFO` sections (memory, stats, replication, commandstats — per-command counts/usec, keyspace) as the raw truth; `CLIENT LIST` for buffer-bloated or idle connections. **Log delivery** ships slowlog and engine log to CloudWatch Logs or Firehose — turn it on; post-incident you cannot retro-enable it. `MONITOR` shows every command live and roughly halves throughput — last resort, seconds only, never in production automation.

### 14.3 Operational hygiene

Pin maintenance windows to your quietest hour and *subscribe to the event stream* (failovers, replacements, snapshots) into your paging/annotation systems — correlating "latency blip 03:12" with "node replacement 03:11" turns a hunt into a nod. Track engine EOL notices; upgrades are online but you want them scheduled, not forced. Snapshot before any topology surgery. Tag caches with owning team and workload for cost allocation, and revisit reserved-node coverage and the serverless-vs-provisioned crossover annually.

---

# Part IV — Java Integration

## 15. The client landscape: Lettuce, Jedis, Redisson, Valkey GLIDE
**Figure 11 — Lettuce is a multiplexer, not a pool**

```mermaid
flowchart LR
    subgraph JVM["Your JVM"]
        T1["Request thread 1"] --> LC["One shared Lettuce connection<br/>(netty channel, commands pipelined in order)"]
        T2["Request thread 2"] --> LC
        TN["Request thread N"] --> LC
        PL["Small dedicated pool"]
    end
    LC == "one TCP + TLS session" ==> EC["ElastiCache node"]
    PL -. "only for blocking ops (BLPOP-style)<br/>and MULTI/EXEC transactions" .-> EC
```

*Say it in one line:* Every request thread shares one pipelined connection — pool only for blocking commands and transactions, and choose replay-vs-reject (at-least-once vs at-most-once) before your first reconnect, not after.


**Lettuce** (Netty-based, the Spring Data Redis default) is built around a **single multiplexed connection**: `StatefulRedisConnection` is thread-safe; commands from all threads are written onto one channel and correlated with replies in order. Consequences worth deeply understanding: you generally need **no connection pool** (one connection per node serves an entire service — a fleet-connection-count superpower); pipelining is implicit under concurrency (many threads → naturally batched writes); but **one blocking command (`BLPOP`, `WAIT`) or transactional state (`MULTI`/`WATCH`) on the shared connection stalls or corrupts everyone** — those use cases take a dedicated connection or a small pool (`AsyncConnectionPoolSupport`). Lettuce offers sync/async (`CompletionStage`)/reactive (Reactor) APIs over the same core; the sync API is the async one with a `get()` — timeouts still come from Lettuce's own command timeout machinery, so configure it (§16.1). Failure semantics are configurable and you must choose: with `autoReconnect` on, commands issued while disconnected are buffered and replayed (**at-least-once** — retried side effects!) up to `requestQueueSize`; set `disconnectedBehavior=REJECT_COMMANDS` for **at-most-once** fail-fast, which is almost always what a cache path wants.

**Jedis**: classic blocking client, one-connection-per-thread via pools (`JedisPool`, per-node pools inside `JedisCluster`). Simple mental model, mature, fine for modest concurrency; the pool *is* your throughput ceiling and your fleet-connection multiplier. Choose it for simplicity or legacy alignment, not performance.

**Redisson**: a distributed-objects layer (locks, semaphores, `RMapCache` with per-entry TTL, `RLocalCachedMap` near-cache, executors) over Netty. Superb leverage when you want those primitives pre-built (§22); heavier abstraction and Lua under the hood — know what it emits before you rely on it in a latency budget.

**Valkey GLIDE** is the strategic newcomer: an official Valkey-project client (AWS/Google-sponsored) with a **Rust core** shared across language bindings (Java on Maven Central with per-platform native classifiers). Its reason to exist is *reliability engineering baked in*: topology management, retry/backoff, and failover handling implement the accumulated ElastiCache best practices by default rather than by configuration archaeology, plus first-class **AZ-affinity routing** (`ReadFrom.AZ_AFFINITY`) — read from a replica in the caller's own AZ, eliminating cross-AZ hops. Published migration case studies show ~95% inter-AZ transfer cost reduction and ~49% average latency improvement moving Lettuce→GLIDE for replica-read-heavy fleets. Evaluation guidance for a Spring shop in 2026: Lettuce remains the frictionless Spring Data default; adopt GLIDE where replica reads dominate (AZ-affinity is real money at Fargate-fleet scale) or for new services where you'd rather inherit its defaults — and note Spring integration is the maturing edge, so prototype your exact stack.

| | Lettuce | Jedis | Redisson | GLIDE |
|---|---|---|---|---|
| I/O model | Netty, multiplexed | blocking, pooled | Netty | Rust core, async |
| Conn count/node | ~1 | pool-sized | few | few |
| Cluster topology refresh | configurable (must configure!) | on redirects | managed | managed by default |
| AZ-aware reads | manual | no | no | built-in |
| Sweet spot | Spring default, high concurrency | simplicity | distributed primitives | resilience defaults, AZ-affinity |

## 16. Production-grade Lettuce + Spring configuration

### 16.1 The reference configuration (CME, TLS, tuned)

```java
@Configuration
public class CacheClientConfig {

  @Bean
  public LettuceConnectionFactory redisConnectionFactory(CacheProps props) {

    var topology = ClusterTopologyRefreshOptions.builder()
        // Periodic safety net: full topology re-read
        .enablePeriodicRefresh(Duration.ofSeconds(60))
        // React immediately to MOVED/ASK and persistent reconnect failures —
        // this is what makes failover and resharding a blip instead of an outage
        .enableAllAdaptiveRefreshTriggers()
        .adaptiveRefreshTriggersTimeout(Duration.ofSeconds(30))
        // Learn topology from all nodes, not just seeds
        .dynamicRefreshSources(true)
        .build();

    var clientOptions = ClusterClientOptions.builder()
        .topologyRefreshOptions(topology)
        .autoReconnect(true)
        // Cache path = at-most-once: fail fast while disconnected,
        // let the caller fall through to the source of record
        .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
        .timeoutOptions(TimeoutOptions.enabled(props.commandTimeout()))   // e.g. 250ms
        .socketOptions(SocketOptions.builder()
            .connectTimeout(Duration.ofMillis(500))
            .keepAlive(true)                                              // detect dead peers
            .build())
        .build();

    var clientConfig = LettuceClientConfiguration.builder()
        .clientOptions(clientOptions)
        .commandTimeout(props.commandTimeout())
        .readFrom(ReadFrom.REPLICA_PREFERRED)      // see §16.2 before copying
        .useSsl()
        .build();

    var clusterConfig = new RedisClusterConfiguration(
        List.of(props.configurationEndpoint()));   // clustercfg.<name>.<hash>.<region>.cache.amazonaws.com:6379
    clusterConfig.setUsername(props.user());
    clusterConfig.setPassword(RedisPassword.of(props.authTokenSupplier().get())); // or IAM, §16.3

    return new LettuceConnectionFactory(clusterConfig, clientConfig);
  }
}
```

The two settings that prevent the classic ElastiCache outages: **adaptive refresh triggers** (without them, Lettuce learns of a failover only at the next periodic refresh — up to a full minute of errors) and **`REJECT_COMMANDS`** (without it, a network partition silently queues writes for replay — at-least-once side effects on reconnect, and a latency cliff instead of a clean failure).

### 16.2 Timeouts, retries, and read routing — as a budget

Set the **command timeout from your SLO backwards**, not from fear: if the cache's p99.9 is 2 ms and your handler budget is 100 ms, a 150–250 ms command timeout with **one** retry (on connection-class errors only, never on ambiguous timeouts for non-idempotent commands) is right; a 2 s timeout doesn't make the cache more reliable, it makes your thread pools exhaust during a cache brownout. Distinguish exception classes: `RedisCommandTimeoutException` (ambiguous — the command may have executed; retry only idempotent ops), `RedisConnectionException`/rejected-while-disconnected (safe to retry once elsewhere or fall through), `MOVED`/`ASK` (handled internally when topology options are right). Wrap the cache call site in a **Resilience4j circuit breaker + time limiter** so a sick cache degrades you to source-of-record latency rather than to thread starvation — the breaker's fallback *is* your cache-aside miss path, which you've already built.

`ReadFrom` choices: `UPSTREAM` (primary only — read-your-writes, default), `REPLICA_PREFERRED` (replicas, primary fallback — throughput, staleness accepted), `REPLICA`, or a custom `ReadFrom` filtering `RedisNodeDescription`s (this is how AZ-locality is done in Lettuce by matching node endpoints to the task's AZ — or adopt GLIDE and get it for free). Route per-workload: build two `StatefulRedisClusterConnection`s (one `UPSTREAM`, one replica-tolerant) or set per-connection, and send read-my-write flows to the primary connection deliberately.

### 16.3 IAM authentication from Java

The credential is a **SigV4-presigned token, valid 15 minutes**, generated per connection attempt — so it must come from a `RedisCredentialsProvider`, never a static password:

```java
public final class IamAuthCredentialsProvider implements RedisCredentialsProvider {
  private final String userId;          // ElastiCache RBAC user id
  private final String cacheName;       // replication group / serverless cache name
  private final Aws4PresignerSupport signer; // wraps AWS SDK v2 signer + region + credentials

  @Override
  public Mono<RedisCredentials> resolveCredentials() {
    // Presign: http://<cacheName>/?Action=connect&User=<userId>  (service "elasticache",
    // 15-min expiry), then strip the scheme — the remainder is the AUTH token.
    String token = signer.presignConnect(cacheName, userId, Duration.ofMinutes(15));
    return Mono.just(RedisCredentials.just(userId, token));
  }
}
// RedisURI.builder()...withAuthentication(new IamAuthCredentialsProvider(...)).withSsl(true)
```

(AWS publishes reference token-generator samples; the shape above is the contract to hold: *fresh token per connect, TLS on, provider not constant.*) Because Lettuce calls the provider on every (re)connect and on the platform's periodic re-auth of long-lived connections, rotation is automatic and no secret ever lands in config. Pair with an RBAC user scoped like `on ~app:{yourprefix}* +@read +@write -@admin -@dangerous`.

### 16.4 DNS discipline — the CMD failover killer

CMD failover works by repointing the primary endpoint's DNS. Three caches sit between you and that record: the JVM (`networkaddress.cache.ttl` — historically ∞ with a security manager; set it explicitly to ~5–15 s via `java.security` or `-Dsun.net.inetaddr.ttl`), the container/OS resolver (Fargate/ECS honor VPC resolver TTLs — good), and Netty's resolver if customized. Lettuce additionally resolves at connect time — combined with `autoReconnect`, a repoint is picked up on the reconnect *if the JVM cache has expired*. Verify the whole chain with a `TestFailover` drill (§13.2) and measure reconnect time; "we set a config flag once" is not verification. CME largely sidesteps this on the write path (topology refresh, not DNS), which is one more argument for CME-even-at-one-shard.

### 16.5 Behavior during the 30 bad seconds
**Figure 12 — The three failure postures, decided in advance**

```mermaid
flowchart TD
    RQ["Cache operation"] --> H{"Healthy?<br/>(command timeout ~250 ms,<br/>circuit breaker closed)"}
    H -- "yes" --> N["Normal path"]
    H -- "no" --> P{"What kind of operation is this?"}
    P -- "cache-aside read" --> F1["Treat as a miss: read the database,<br/>and watch downstream load"]
    P -- "best-effort write<br/>(cache fill, counters)" --> F2["Drop it and increment a metric"]
    P -- "correctness op<br/>(lock, idempotency, rate limit)" --> F3["Arbitrate at the system of record:<br/>fail closed or degrade explicitly"]
```

*Say it in one line:* Decide the postures in code review, not mid-incident: reads degrade to the database, best-effort writes drop loudly, and correctness operations never silently trust a sick cache.


Decide, per call site, what happens while a shard fails over: **cache-aside reads** → fail fast, fall through to DB (breaker guards the DB); **best-effort writes** (cache population) → drop and log, never block the business path; **correctness-bearing operations** (idempotency claims, locks, rate limits) → these are *not* best-effort; either make the underlying store the arbiter (DB/DynamoDB) or explicitly accept the documented failure mode (e.g., rate limiter fails open vs closed — choose and record it). Encode these three postures as three thin wrapper components in your codebase so the decision is visible in the type, not buried in each caller's catch block.

### 16.6 Serialization and payload discipline

Spring's `JdkSerializationRedisSerializer` default is the wrong answer (fragile, verbose, Java-only). Use `GenericJackson2JsonRedisSerializer` (or per-cache typed `Jackson2JsonRedisSerializer`) for interoperability and debuggability, or Protobuf/Kryo where payload size is the bottleneck; keys always `StringRedisSerializer`. Compress values > ~1–4 KB (LZ4/Zstd at the app layer) — network allowance (§11.3) and memory both thank you; store a one-byte codec/version prefix so you can evolve. Never let mutable domain objects be cached by reference semantics — cache DTO snapshots. And keep values small by design: the 512 MB item ceiling is not an invitation (§20.3).

### 16.7 Client observability

Register Lettuce's Micrometer integration (`MicrometerCommandLatencyRecorder` via `ClientResources.builder().commandLatencyRecorder(...)`) so per-command client-side percentiles land in your Prometheus registry alongside server metrics — completing the client-vs-server discriminator from §14.1. Tag by command and remote endpoint; alert on the *gap* between client p99 and server-side latency, which isolates network/GC/pool pathologies instantly.

## 17. The Spring Cache abstraction done right

`@Cacheable`/`@CachePut`/`@CacheEvict` over a `RedisCacheManager` is the right 80% tool — when configured deliberately:

```java
@Bean
public RedisCacheManager cacheManager(RedisConnectionFactory cf, ObjectMapper om) {
  var json = RedisSerializationContext.SerializationPair
      .fromSerializer(new GenericJackson2JsonRedisSerializer(om));

  var defaults = RedisCacheConfiguration.defaultCacheConfig()
      .serializeValuesWith(json)
      .prefixCacheNameWith("app:v2:")          // version prefix = fleet-wide invalidation lever (§19.3)
      .entryTtl(Duration.ofMinutes(10));

  Map<String, RedisCacheConfiguration> perCache = Map.of(
      "secmaster",     defaults.entryTtl(Duration.ofHours(6)),    // slow-moving reference data
      "fx-rates",      defaults.entryTtl(Duration.ofSeconds(30)),
      "entitlements",  defaults.entryTtl(Duration.ofMinutes(15))
          .disableCachingNullValues()
  );

  return RedisCacheManager.builder(cf)
      .cacheDefaults(defaults)
      .withInitialCacheConfigurations(perCache)
      .build();
}
```

The non-obvious essentials:

**Fail open.** By default a broken cache makes `@Cacheable` methods *throw*. Provide a `CacheErrorHandler` (via `CachingConfigurer`) that logs GET/PUT failures and proceeds to the method body — a cache outage must degrade to slower, not to down. (Let `@CacheEvict` failures at minimum alarm loudly: a missed eviction is a stale-data bug, §19.)

**`sync = true` is per-JVM only.** `@Cacheable(sync = true)` collapses concurrent same-key loads *within one instance*; across a 200-task fleet you still get 200 concurrent DB loads on a hot expiry. Real stampede control needs the distributed patterns of §20.1.

**Null and negative caching.** Decide explicitly: `unless`/`disableCachingNullValues` per cache; where "absent" is a meaningful, queried state (unknown CUSIP lookups), cache a sentinel with a *short* TTL instead of banning nulls (§19.4).

**Key discipline.** Default key generation (`SimpleKey` over params) breaks on overloads and non-canonical params; write explicit `key = "#isin + ':' + #asOfDate"` SpEL (or a `KeyGenerator`) so keys are stable, human-debuggable, and pattern-scannable. Keep the annotation layer for method-shaped read caching; the moment you need TTL jitter, stale-while-revalidate, per-entry locks, or partial hash updates, drop to `RedisTemplate`/Lettuce directly in a dedicated adapter — mixing annotation magic with manual mutation of the same keys is how teams create unexplainable staleness.

---

# Part V — Caching Strategy & Design Patterns

## 18. The core caching patterns
**Figure 13 — Choosing a caching pattern**

```mermaid
flowchart TD
    S{"Is stale-within-TTL acceptable?"} -- "yes" --> CA["Cache-aside + TTL backstop<br/>(the default)"]
    S -- "need faster convergence" --> E{"Do writes already emit events<br/>(outbox / CDC)?"}
    E -- "yes" --> ED["Event-driven invalidation:<br/>outbox to Kafka to invalidator"]
    E -- "no" --> W{"Must every write land in cache<br/>and store together?"}
    W -- "yes" --> WT["Write-through<br/>(pairs with read-through)"]
    W -- "no" --> CA
    W -- "tempted by write-behind?" --> WB["Almost never: loss window + reordering.<br/>Build the outbox instead."]
```

*Say it in one line:* Cache-aside with a TTL backstop is the default; when TTL convergence is too slow, drive invalidation from the outbox you already trust — and treat write-behind as a trap, not an option.


**Cache-aside (lazy loading)** — the application owns the flow: read cache → on miss, read source → write cache with TTL → return. Strengths: cache failure degrades gracefully to the source; only requested data occupies memory; the source of record stays authoritative. Weaknesses: first-request latency, stampedes on hot expiry (§20.1), and the read-modify-write race (§19.1). This is the default pattern and the one every other pattern is measured against.

**Read-through** — the *cache layer* owns loading (the application asks the cache abstraction, which invokes a registered loader on miss). Same data flow as cache-aside, better ergonomics and a single choke point for stampede control. In Java this is `@Cacheable`, a Caffeine `LoadingCache` in front of Redis, or a small `CacheLoader<K,V>` adapter you write once. Prefer it over hand-rolled aside blocks scattered through services.

**Write-through** — every write goes to cache and source synchronously (source first, then cache — never the reverse). Buys read-after-write warmth and a smaller staleness window at the cost of write latency and wasted effort on never-read data. Use for small, hot, always-read-after-write datasets (session state, live reference data).

**Write-behind (write-back)** — write to cache, acknowledge, flush to source asynchronously. Maximum write throughput, and *the pattern to treat with maximum suspicion*: the cache transiently holds the only copy of acknowledged data, which violates the async-replication loss model (§5.1). If you find yourself wanting write-behind for anything audit-bearing, what you actually want is your existing shape — **synchronous write to the system of record with a transactional outbox, then asynchronous cache population from the event stream**. Same throughput characteristics on the read path, none of the durability fiction. Reserve true write-behind for tolerable-loss aggregates (view counters, telemetry rollups), batched via Streams or Redisson's write-behind `RMap`.

**Refresh-ahead** — proactively recompute entries *before* expiry (scheduled, or probabilistically on read §20.1) so hot keys never miss. Pairs with cache-aside; costs recompute work on data that may have stopped being hot — bound it to known-hot key families (top-N instruments, today's calendars).

Selection heuristic in one line: *cache-aside/read-through by default; write-through for read-after-write hot sets; event-driven population (outbox→stream→cache) where you already own a change stream; write-behind almost never.*

## 19. Consistency, TTL design, and invalidation

The two hard problems live here. Be precise about the goal: with an independent cache and source, you are choosing **how long and how detectably** they may disagree — not whether.

### 19.1 The update-order races (know them cold)
**Figure 14 — The stale-write race every team rediscovers in production**

```mermaid
sequenceDiagram
    participant W as Writer
    participant R as Reader (slow)
    participant DB as System of record
    participant C as Cache
    R->>C: GET k
    C-->>R: miss
    R->>DB: read (sees v1)
    W->>DB: commit v2
    W->>C: DEL k (invalidate)
    R->>C: SET k = v1
    Note over C: stale v1 is now cached, and survives<br/>until TTL or the next invalidation
```

*Say it in one line:* A slow reader can re-cache a value the writer already invalidated — this interleaving is why the TTL backstop is non-negotiable and why version-guarded SET (IFEQ, Lua CAS) exists.


*Write-then-update-cache* (set DB, then SET cache): two concurrent writers can interleave so the cache holds the loser's value indefinitely — until TTL. *Write-then-delete* ("cache invalidation"): delete after DB commit; next reader reloads. Far safer, but retains one classic race: reader A misses, reads DB (old), stalls; writer B updates DB, deletes cache; A wakes and writes the *old* value back — stale until TTL. Mitigations in increasing rigor: (1) **always a TTL** as the bounded-staleness backstop — this is non-negotiable precisely because every invalidation scheme has a race or a delivery failure somewhere; (2) delete-then-short-delay-delete-again ("double delete") to catch the sleeping reader; (3) **compare-and-set with versions**: store `{value, version}` and update the cache only if the incoming version ≥ stored (Valkey 8.1's `SET key val IFEQ old` gives you server-side conditional update; Lua for version-compare) — with a monotonic version from the source (Aurora `xmin`-style, an event sequence, or your outbox watermark), stale writebacks become impossible; (4) route the *authoritative* population through a single serialized consumer per key (partition-by-entity on the event stream — the exact property your outbox's partition-by-entity-identity already provides).

### 19.2 TTL design

TTL is a *product* decision expressed in seconds: "how stale may a price / an entitlement / a security-master attribute be, and what does a violation cost?" Encode the answer per key family (as in §17's per-cache map), then apply mechanics: **jitter every TTL** (`ttl × (0.85 + 0.3·random)`) to decorrelate expiries — mass simultaneous expiry is both an expire-cycle CPU spike (§4.1) and a stampede detonator; give *negative* entries much shorter TTLs than positive ones; and prefer **short TTL + event-driven refresh** over long TTL + trust-in-invalidation for anything correctness-adjacent. For "must reflect change within X" requirements, TTL ≤ X is the only guarantee that survives every failure mode; events make it *usually much fresher* than X.

### 19.3 Event-driven invalidation (the CDC/outbox synthesis)
**Figure 15 — Event-driven invalidation from the transactional outbox**

```mermaid
flowchart LR
    TX["Business transaction:<br/>UPDATE entity + INSERT outbox row<br/>in the same commit"] --> OB[("Outbox table")]
    OB --> RL["Relay / CDC"] --> K["Kafka topic,<br/>partitioned by entity id"]
    K --> IV["Invalidator consumer<br/>(serialized per entity)"]
    IV -- "DEL or version-guarded SET" --> C[("ElastiCache")]
    RD["Readers, cache-aside"] --> C
    C -. "miss" .-> DB[("System of record")]
```

*Say it in one line:* The commit that changed the row is the same commit that guarantees the invalidation event; consumer lag becomes your staleness window — alarm on it, and keep the TTL backstop anyway.


If changes to the source of record already flow through a transactional outbox into Kafka/MSK — partition-keyed by entity — you own the best invalidation mechanism that exists. A small consumer group subscribes to the change topics and, per event, either **deletes** the affected keys (simplest, next read repairs) or **upserts** the cache with the event's payload+version under the §19.1(3) guard (warmer, needs the version discipline). Properties you get for free: ordering per entity (partitioning), at-least-once with idempotent effect (deletes and version-guarded sets are naturally idempotent), replayability (rebuild a cold cache by replaying compacted topics), and audit ("why did the cache change" has a Kafka offset). Two rules keep it honest: the consumer's lag is now part of your staleness SLO — alarm on it next to `ReplicationLag`; and TTLs stay on (§19.2) as the backstop for the day the consumer is down and nobody notices. **Do not** build invalidation on the engine's keyspace notifications (`notify-keyspace-events`) as a primary mechanism: they are fire-and-forget pub/sub — a disconnected subscriber silently misses events — acceptable for near-cache eviction hints (§21), never for correctness.

A complementary lever: the **namespace version key**. Reads compose keys as `secmaster:{v}:ISIN` where `v = GET secmaster:ns` (cached locally for seconds); bumping `secmaster:ns` invalidates the entire family in O(1), with the orphaned generation evaporating via TTL/LRU. This is the clean fleet-wide "everything changed" lever (reference-data reloads, deploy-time schema changes) — far superior to `SCAN`+`DEL` sweeps.

### 19.4 Negative caching

Cache confirmed absence (`"__NIL__"` sentinel or an empty-marker DTO, short TTL, e.g. 30–60 s) wherever misses are queried repeatedly — unknown identifiers, unconfigured accounts. It converts "attack or bug hammers the DB via guaranteed misses" into cache hits, and pairs with a Bloom filter (§3) when the negative space is astronomically larger than the positive (existence pre-check at ~2% of the memory).

## 20. Stampedes, hot keys, and big keys

### 20.1 Cache stampede (dogpile)
**Figure 16 — Stampede defense: one rebuild, everyone else serves stale**

```mermaid
sequenceDiagram
    participant W1 as First caller
    participant WN as Other N-1 callers
    participant C as Cache
    participant DB as Database
    Note over C: hot key expires
    W1->>C: GET k (miss)
    WN->>C: GET k (miss)
    W1->>C: SET k:lock NX EX 10 (wins)
    WN->>C: SET k:lock NX (loses)
    WN->>C: GET k:stale shadow key, serve stale or wait briefly
    W1->>DB: recompute the value once
    W1->>C: SET k EX ttl+jitter, refresh k:stale
    W1->>C: release lock (compare-and-delete Lua)
    WN->>C: retry GET k (hit)
```

*Say it in one line:* One caller rebuilds while the rest serve a stale shadow copy for a second — a mutex plus a shadow key turns a thousand simultaneous database hits into exactly one.


A hot key expires; N concurrent readers all miss; N identical source queries land at once. Fleet-scale N takes databases down — most catastrophically on deploys and cold restarts ("thundering herd"). Layered defense:

**Per-key distributed lock + double-check + serve-stale:**

```java
public <T> T loadCoalesced(String key, Duration ttl, Supplier<T> loader, Class<T> type) {
  T hit = cache.get(key, type);
  if (hit != null) return hit;

  String lockKey = key + ":lock";
  boolean leader = redis.opsForValue()
      .setIfAbsent(lockKey, instanceId, Duration.ofSeconds(10));   // SET NX EX

  if (leader) {
    try {
      T again = cache.get(key, type);                // double-check under lock
      if (again != null) return again;
      T fresh = loader.get();                        // exactly one source hit
      cache.put(key, fresh, jitter(ttl));
      return fresh;
    } finally {
      redis.execute(COMPARE_AND_DEL, List.of(lockKey), instanceId); // Lua: del iff value==instanceId
    }
  }
  // Followers: serve stale if you keep one (§ below), else brief wait-and-reread, else fall through
  T stale = cache.get(key + ":stale", type);
  if (stale != null) return stale;
  return awaitAndReread(key, type).orElseGet(loader);  // bounded wait; last-resort direct load
}
```

**Serve-stale (stale-while-revalidate):** write each entry twice — the fresh key with TTL *t* and a `:stale` shadow with TTL *t + grace*; followers and error paths read the shadow. This converts stampedes *and* cache-refresh failures into bounded staleness — usually the right trade everywhere except hard-freshness data.

**Probabilistic early refresh (XFetch):** store `delta` (observed recompute cost) and `expiry` with the value; on each read, recompute early when `now − delta·β·ln(rand()) ≥ expiry` (β ≈ 1). Refresh probability rises smoothly as expiry nears, so *one* lucky reader refreshes ahead of the cliff and the herd never forms — no locks, beautiful for hot read-mostly keys.

**Deploy warmth:** stagger rollouts, and pre-warm known-hot families (top instruments, today's calendars) from a replayable topic or a warm-up endpoint before a task takes traffic.

### 20.2 Hot keys

One key's traffic concentrates on one shard — sharding can't help, since a key lives in exactly one slot. Detect: per-slot metrics (Valkey 8+), `COMMANDLOG`, or client-side per-key counters. Remedies in order: **local near-cache** for the hot few (§21 — turns 100k RPS of `GET config:global` into ~0); **read replicas + replica-preferred routing** (multiplies read capacity ×(1+replicas)); **key replication** — write `hot:{k}:0..N-1` copies and read a random suffix (write amplification ×N, reads spread across N slots; reserve for the truly pathological); and for hot *counters*, shard the counter (`INCR ctr:{k}:rand(0..15)`, sum on read or via scheduled rollup).

### 20.3 Big keys

A multi-MB value or multi-million-member collection is a latency grenade: O(N) reads stall the single-threaded loop (§2.1), serialization bloats network allowance (§11.3), DEL stalls (use `UNLINK`), resharding migrates it atomically (§12), and replication amplifies it. Policy: values ≤ ~100 KB soft ceiling (alarm via `COMMANDLOG`/`redis-cli --bigkeys` audits); collections read only through bounded ops (`HSCAN`/`SSCAN`/`ZRANGEBYSCORE ... LIMIT`, never bare `HGETALL`/`SMEMBERS` on unbounded structures); decompose naturally (per-day zsets instead of one eternal zset; bucketed hashes §3); compress large values (§16.6); and paginate at the API layer so nothing *needs* a monster read.

## 21. Multi-level and client-side caching

### 21.1 L1 Caffeine + L2 ElastiCache
**Figure 17 — L1 Caffeine + L2 ElastiCache, kept honest by pub/sub**

```mermaid
flowchart TB
    subgraph JVMS["Each JVM instance"]
        L1["L1 Caffeine: sub-microsecond, small,<br/>TTL much shorter than L2"]
    end
    L1 -- "miss" --> L2["L2 ElastiCache: shared, ~1 ms"]
    L2 -- "miss" --> DB[("System of record")]
    WR["Writer"] --> DB
    WR -- "DEL / versioned SET" --> L2
    WR -- "publish changed key" --> PS["Invalidation pub/sub channel"]
    PS -. "evict from every JVM" .-> L1
```

*Say it in one line:* L1 absorbs the hot keys and the network hop, L2 keeps instances roughly consistent, and pub/sub (or RESP3 tracking) shrinks L1 staleness from its TTL down to propagation time.


The highest-leverage latency/cost architecture for read-heavy JVM fleets: an in-process Caffeine cache (microseconds, absorbs hot-key traffic, survives cache-tier outages) over the shared ElastiCache tier (consistent across instances, survives deploys, absorbs the long tail). Design rules: **L1 TTL ≪ L2 TTL** (e.g., 5–30 s vs minutes — L1 staleness is *additive* and per-instance-divergent, so keep it tight); size L1 by entries with weight limits (it shares your heap with the business); and propagate invalidations to L1 via a pub/sub channel (each instance subscribes; the §19.3 consumer publishes key-invalidation messages after acting on L2). Accept the truth of pub/sub: fire-and-forget — a briefly disconnected instance misses invalidations, which is exactly why L1 TTL stays short. Sequence writes as: source → L2 update/delete (versioned) → publish → each L1 evicts. Redisson's `RLocalCachedMap` packages this pattern (near cache + invalidation topic) if you'd rather buy than build.

### 21.2 Server-assisted client-side caching (RESP3 `CLIENT TRACKING`)

The engine itself can drive L1 invalidation: with tracking enabled, the server remembers which keys (default mode) or which declared prefixes (**broadcasting mode** — `BCAST PREFIX app:secmaster:` — no server-side per-key memory) a connection has read, and pushes invalidation frames on write. Lettuce ships support (`ClientSideCaching`/`CacheFrontend` over a `Map`); pair a Caffeine map with it and L1 coherence becomes near-real-time without any Kafka hop. Caveats that gate production use: per-connection state (reconnect ⇒ flush L1 and re-subscribe — handle the disconnect callback), cluster-wide support is the rough edge in client libraries (validate against your topology; broadcasting mode simplifies), and pushes are best-effort (short L1 TTL remains the backstop — the theme never changes). Where it fits beautifully: read-mostly reference-data prefixes on CMD or serverless endpoints.

## 22. Beyond caching: coordination and control-plane patterns

### 22.1 Distributed locks — the honest version
**Figure 18 — Fencing tokens: the lock is a hint, the store is the judge**

```mermaid
sequenceDiagram
    participant A as Worker A
    participant L as Lock key in cache
    participant B as Worker B
    participant S as System of record
    A->>L: acquire lock, fencing token 33
    Note over A: long GC pause — lock TTL expires
    B->>L: acquire lock, fencing token 34
    B->>S: write guarded by token 34 (accepted, high-water mark 34)
    A->>S: write guarded by token 33 (rejected: stale token)
```

*Say it in one line:* A cache lock is an efficiency hint; correctness lives wherever the monotonic token is enforced — the same fencing discipline as a lease-token polling worker.


The primitive: `SET lock:{res} <token> NX PX <ttl>`; release via Lua compare-and-delete of your own token; extend via a watchdog if held work can exceed TTL (Redisson's `RLock` packages all three). Now the part that separates experts: a Redis lock is **an efficiency lock, not a correctness lock**. Async replication means a failover can resurrect a "locked" resource as unlocked (the acquisition may not have replicated); GC pauses mean a holder can believe it holds a lock that expired (your zombie-pod scenario, exactly). Redlock (quorum across independent instances) narrows but does not close these windows and adds operational weight — the literature's conclusion (Kleppmann's critique) matches production experience. The robust design you already use elsewhere is the right one here: let the lock reduce *duplicate work*, and let a **fencing token enforced at the resource** (monotonic token checked in the CAS/UPDATE at the system of record — your lease + fence-token watermark pattern) provide *correctness*. Redis can even mint the fencing token (`INCR` a per-resource counter at acquisition), but the *check* must live where the protected write lands.

### 22.2 Rate limiting and admission control

Atomicity via Lua makes the cache an excellent limiter arbiter. Token bucket, the workhorse:

```lua
-- KEYS[1]=bucket  ARGV: rate_per_ms, burst, now_ms, cost
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1]) or tonumber(ARGV[2])
local ts     = tonumber(b[2]) or tonumber(ARGV[3])
tokens = math.min(tonumber(ARGV[2]), tokens + (tonumber(ARGV[3]) - ts) * tonumber(ARGV[1]))
local allowed = tokens >= tonumber(ARGV[4])
if allowed then tokens = tokens - tonumber(ARGV[4]) end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', ARGV[3])
redis.call('PEXPIRE', KEYS[1], 2 * tonumber(ARGV[2]) / tonumber(ARGV[1]))
return allowed and 1 or 0
```

Load once (`SCRIPT LOAD`), invoke by `EVALSHA`; keys hash-tagged per limited principal. Simpler sliding windows: `INCR key:window` + `EXPIRE` (fixed window, boundary burst ×2) or a zset of timestamps trimmed by `ZREMRANGEBYSCORE` (exact, heavier). **Decide fail-open vs fail-closed** for cache unavailability per limiter (abuse-protection limiters fail open behind coarse local limits; hard financial quotas fail closed) — and write the decision down.

### 22.3 Idempotency and deduplication

For at-least-once consumers (Kafka redelivery, retried API calls), the cache-shaped idempotency claim is `SET idem:{scope}:{key} <outcome-or-marker> NX EX <ttl>` — one atomic op distinguishing first-processor from duplicate; **TTL must exceed the maximum redelivery horizon** (topic retention/DLQ replay window), not a convenient hour. The §22.1 caveat applies with full force: a failover can lose a just-claimed key, letting a duplicate through — so this pattern is the *fast path* in front of, not a replacement for, source-of-record idempotency (the unique-constraint/CAS in Aurora or the DynamoDB conditional put your ADR already assigns that job). Cache-tier dedupe absorbs the 99.9% of duplicates cheaply; the database enforces the invariant. A Bloom filter (§3) in front of the exact store is the memory-efficient pre-filter when key cardinality is huge.

### 22.4 Sessions, presence, queues, streams

**Sessions:** hash per session (`HSET sess:{id} ...`), sliding TTL on touch — and per-field TTLs on Valkey 9 elegantly expire individual grants/flags inside the session. Spring Session Data Redis drops in. **Presence/heartbeats:** `SET presence:{node} ts EX 15` refreshed at 5 s; absence = expiry — the cache-native lease. **Work queues:** `LPUSH`/`BRPOP` for fire-and-forget (blocking ops on a dedicated connection, §15); **Streams + consumer groups** when you need acks, replay, claim-on-crash (`XAUTOCLAIM`), and fan-out — the right buffer between a bursty producer and a steady consumer *inside* the availability/durability envelope of a cache. When the buffered data must survive anything, it belongs on MSK; Streams shine as short-horizon elastic buffers and per-entity serialization points.

## 23. Anti-pattern catalog

Each of these has caused a real production incident somewhere; most have caused hundreds.

| Anti-pattern | Why it hurts | Instead |
|---|---|---|
| `KEYS pattern` in production | O(N) full-keyspace scan blocks the loop for all clients | `SCAN` with cursor + `MATCH` + `COUNT`, in the client, off-peak |
| Unbounded `HGETALL`/`SMEMBERS`/`LRANGE 0 -1` | O(N) reads on collections that grew | bounded `*SCAN`, range+LIMIT, decomposed structures (§20.3) |
| No TTL "because we invalidate" | every invalidation path eventually fails once; the key is then immortal | TTL on everything as backstop (§19.2); `noeviction` only for deliberate stores |
| `volatile-lru` with TTL-less keys | silently degenerates to `noeviction` → write failures at maxmemory | `allkeys-lru`/`-lfu` for pure caches (§4.2) |
| Cache as system of record | async replication loses acknowledged writes on failover | source of record + cache as projection (§5.1, §18) |
| One connection pool of 50 per task, Lettuce | 20k+ needless connections fleet-wide; memory + accept CPU | one multiplexed connection; pool only blocking/tx paths (§15) |
| Blocking `BRPOP`/`MULTI` on the shared Lettuce connection | stalls every caller multiplexed on it | dedicated connection / small pool for blocking & tx |
| No adaptive topology refresh (CME) | failover/reshard → minutes of MOVED errors | `enableAllAdaptiveRefreshTriggers` (§16.1) |
| Infinite JVM DNS cache (CMD) | failover DNS repoint never observed | `networkaddress.cache.ttl` ≈ 5–15 s, verified by drill (§16.4) |
| Multi-second command timeouts | cache brownout → thread-pool exhaustion → total outage | SLO-derived timeouts + breaker + fail-through (§16.2) |
| Buffered replay on reconnect for cache writes | surprise at-least-once side effects | `REJECT_COMMANDS` disconnected behavior (§15, §16.1) |
| Synchronized TTLs (top-of-hour expiry) | expire-cycle CPU spike + fleet stampede | jittered TTLs (§19.2) + coalesced loading (§20.1) |
| Keyspace notifications as the invalidation backbone | fire-and-forget; disconnected subscriber = silent staleness | event-stream (outbox/CDC) invalidation + TTL backstop (§19.3) |
| Hash tags on everything (`{tenant}` on all keys) | one slot = one shard carries a whole tenant → hot shard | tag only keys needing atomic co-access (§6.1) |
| Hot loop `INCR` on one global counter | single-slot ceiling | sharded counters + rollup (§20.2) |
| Multi-MB values / million-member keys | loop stalls, network throttling, migration stalls | ≤100 KB values, bounded collections, compression (§20.3) |
| `FLUSHALL`/`FLUSHDB` as "invalidation" | global stall + total cold-cache herd | namespace version bump (§19.3) |
| Java serialization of domain objects | brittle, bloated, Java-locked payloads | JSON/Protobuf DTO snapshots + version prefix (§16.6) |
| Redis lock as sole guard on a correctness invariant | failover/GC-pause resurrection of the resource | fencing token enforced at the system of record (§22.1) |
| Load-testing with default tiny values | flatters throughput ~an order of magnitude | benchmark with production value-size distribution (§11.2) |
| Untested failover ("Multi-AZ is on") | first real failover exercises unverified client behavior | quarterly `TestFailover` drills with measured client impact (§13.2) |

## 24. Quick reference

### 24.1 Parameter group settings worth deliberate values

| Parameter | Default | Expert posture |
|---|---|---|
| `maxmemory-policy` | `volatile-lru` | `allkeys-lfu` (skewed pure cache) / `allkeys-lru` (shifting patterns) / `noeviction` (stores: locks, idempotency, limiters) |
| `reserved-memory-percent` | 25 | keep 25; lower only with measured COW/buffer headroom on ≥8.0 |
| `lazyfree-lazy-user-del`, `-expire`, `-eviction`, `-server-del` | no | `yes` — never stall the loop on frees |
| `activedefrag` | off | on for long-lived, churny datasets with frag ratio drift |
| `slowlog-log-slower-than` / `slowlog-max-len` | 10000 µs / 128 | 1000 µs / 1024, with log delivery enabled |
| `notify-keyspace-events` | "" | only the classes you consume (near-cache hints), never as correctness backbone |
| `tcp-keepalive` | 300 | 300 is fine; ensure client-side keepalive too (§16.1) |
| `timeout` (idle client) | 0 | 0 (multiplexed clients hold long-lived connections by design) |
| `hash/zset/set/list-max-listpack-*` | see §3 | raise deliberately when bucketed-hash design justifies (measure CPU trade) |
| `maxmemory-clients` (7.0+) | managed | sanity-check when many fat consumers (pub/sub, big pipelines) |
| `cluster-allow-reads-when-down` | no | consider `yes` where stale reads beat errors during partial cluster failure |

### 24.2 Alarm starter pack

`EngineCPUUtilization` > 65 (warn) / 85 (act) · `DatabaseMemoryUsagePercentage` > 80 on non-evicting · `Evictions` sustained > 0 unless by design · `ReplicationLag` > 1 s · all four `Network*AllowanceExceeded` > 0 · `CurrConnections` trend vs fleet math + absolute vs 65 k · `NewConnections` spike · `CacheHitRate` regression vs 7-day baseline · client-p99 minus server-latency gap · invalidation-consumer lag (§19.3) · serverless: `ElastiCacheProcessingUnits` vs budget.

### 24.3 Design review checklist (pin this to your ADR template)

**Data:** every key family has an owner, a shape (§3 encoding-aware), a size ceiling, a TTL with jitter, and an eviction stance. Multi-key atomicity needs are enumerated and hash-tagged — and nothing else is. **Consistency:** per family — staleness budget stated; invalidation mechanism (TTL-only / event-driven / versioned CAS) chosen against §19; read-your-writes flows identified and routed to primary. **Failure:** behavior during 30 s of shard failover specified per call site (§16.5); cold-cache day load-tested; correctness invariants enforced at the system of record with the cache as accelerator (§22). **Client:** multiplexing vs pooling justified; timeouts derived from SLOs; adaptive refresh / DNS TTL verified by drill; breaker + fail-open cache errors; Micrometer client latency exported. **Capacity:** sizing math from §11.1 attached with measured per-item cost; network allowance checked against payload math; growth trigger + scaling plan (or serverless rationale + spend cap) recorded. **Security:** RBAC least-privilege user; IAM auth or rotated AUTH; TLS both ways; no sensitive cleartext in keys.

### 24.4 A closing mental model

Expertise with this system compresses to five sentences. *The engine executes one command at a time, atomically, in microseconds — so every design question becomes "what does this cost the loop, and what happens in the milliseconds around it."* *Replication is asynchronous — so the cache accelerates truth, it never holds it.* *Topology is dynamic and nodes are ephemeral — so the client's refresh, timeout, and failure behavior is as much a part of your architecture as the cluster itself.* *Memory layout is a schema decision — encodings, packing, and TTL discipline routinely beat bigger nodes.* *And every invalidation scheme eventually misses once — so a jittered TTL backstops everything you build.* Hold those five, and the rest of this document is derivation.

---

*Version notes: engine behavior described against Valkey 7.2–9.1 and Redis OSS ≤ 7.1 as offered on ElastiCache, July 2026. Re-verify version-flagged specifics (serverless limits, node families, pricing shape) against current AWS documentation before committing them to an ADR.*
