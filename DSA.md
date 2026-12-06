# Data structures and algorithms

> **Draft, Phase 1.** §6.1 is written and measured. §6.2 (workflows) and §6.3 (fair queueing) are
> written in the phases that build them.

## 6.1 The ready queue: a B-tree index, not a heap

**Choice:** the "priority queue" is a compound, partial MongoDB index. Claiming the next job reads
its first matching entry. There is no in-memory heap.

**Why not a heap:** workers are separate processes that share only MongoDB. A heap in each worker
would hold a different picture of the queue. Keeping the three in agreement would need a
coordinator, and the brief rules that out. A B-tree index is already a sorted structure that every
process sees the same way. Its first entry plays the role of a heap's top, for the same O(log n)
cost to insert or remove, and the database keeps it consistent.

**The exact order inside a tenant:**
1. `priority` descending (9 runs before 0);
2. `run_at` ascending, so among equal priority the job that has been ready the longest goes first;
3. `_id` ascending, so ties go to the earlier-created job and the order is deterministic.

**The index:** `claim_pending = {tenant_id: 1, priority: -1, run_at: 1, _id: 1}`, partial on
`{status: "pending"}`. The key order matches the sort exactly, so MongoDB reads entries in order
and stops at the first one. It never sorts in memory. The partial filter means finished jobs
(usually most of the collection) are not in this index at all.

**The query** (inside the claim transaction):

```
find_one_and_update(
  {tenant_id: T, status: "pending", run_at: {$lte: <DB time>}},
  <pipeline update: status running, fence+1, attempts+1, lease from $$NOW>,
  sort {priority: -1, run_at: 1, _id: 1})
```

### explain() output (MongoDB 7.0.48, 200,000 jobs)

Produced by `app/tools/explain_claim.py` against a scratch database. It explains the exact
filter, sort and update the worker uses (imported from `app/core/claim.py`). Full output:
[`docs/explain-claim.json`](docs/explain-claim.json).

Dataset: 200,000 jobs across 3 tenants. 40 % succeeded, 5 % dead, 5 % canceled, 5 % running,
30 % pending and ready, 15 % pending but delayed into the future.

```
UPDATE
 └─ LIMIT 1
     └─ FETCH
         └─ IXSCAN  claim_pending  (isPartial: true)
              tenant_id: ["alpha", "alpha"]
              priority:  [MaxKey, MinKey]          ← walked in index order, descending
              run_at:    [-inf, <DB now>]
              _id:       [MinKey, MaxKey]
nReturned 1 · totalKeysExamined 1 · totalDocsExamined 1 · executionTimeMillis 0
```

No `SORT` stage and no `COLLSCAN`. One key and one document are read out of 200,000.

| Scenario | Index | SORT? | Keys examined | Docs examined |
|---|---|---|---|---|
| Chosen filter: `run_at ≤` literal DB time | `claim_pending` | no | 1 | 1 |
| Alternative: `$expr: {$lte: ["$run_at", "$$NOW"]}` | `claim_pending` | no | 1 | 1 |
| Worst case: 20,000 **delayed** jobs at priorities 1–9, the only ready job at priority 0 | `claim_pending` | no | **10** | 1 |

**The worst case is the interesting row.** `priority` is unbounded, so the `run_at ≤ now`
bound applies inside each priority level. We measured instead of assuming. The scan does not
walk the 20,000 delayed keys. At each priority level it reads one key, sees that `run_at` is past
the bound, and **seeks** to the next level. So the cost is one key per priority level, at most
10, plus the hit. A regression test keeps it that way:
`test_dsa__claim_scan_seeks_past_delayed_jobs_instead_of_walking_them`.

### Big-O

Let T = tenants, W = waiting (pending) jobs, N = all jobs, R = running jobs, k = indexes on `jobs`,
L = priority levels (10).

| Operation | Cost | Notes |
|---|---|---|
| Add a job | O(k · log N) | one insert, each index updated; the claim index only grows by O(log W) |
| Claim the next job | O(T log T) + p · O(log W + L) + O(T) state write | sort tenants by virtual start time in memory, then probe tenants in that order; p = probes, usually 1, at worst T (tenants with nothing ready are skipped) |
| Reclaim an expired lease | O(log R) per expired job | partial index `running_by_lease`, which holds running jobs only. *Built in Phase 2; not measured yet.* |

The O(T) terms (reading the tenants list and the fairness document) are fine for a few hundred
tenants. At 100× tenants we would keep a small "tenants with ready work" set instead of scanning
every tenant (see ARCHITECTURE §10).

## 6.2 Workflows: cycle detection, unblocking, cascade

- **Cycle detection with the loop path:** iterative DFS with three colours (white = unvisited, grey =
  on the current path, black = done) over the workflow's local graph, O(V + E). An edge to a grey node
  is a loop, and the path is read off the grey stack: `a -> b -> c -> a` ("->" = depends on); a
  self-dependency gives `a -> a`. Iterative, so a 500-deep chain can't hit Python's recursion limit
  (tested). *Rejected:* Kahn's algorithm finds *that* a loop exists but needs a second walk for the path.
- **No topological order needed for execution:** each job is `blocked` until its own `waiting_on` is
  empty; the database state *is* the topological progress.
- **Unblock:** one atomic pipeline update per child (`$setDifference`, then `$cond` on `$size`), so only
  the removal of the last parent switches the status: exactly once, never early, idempotent.
- **Cascade:** BFS from the failed job with a `seen` set. Each cancel is conditional on
  `status:"blocked"`, so in a diamond the second path to the same job is a no-op (tested: each job
  canceled once, with its cause). It terminates because the graph is acyclic, each node is visited at
  most once, and only blocked jobs change. Cost O(V' + E') over the affected subgraph, each step one
  indexed lookup on `children_by_parent` (`{parents: 1}`, multikey).

## 6.3 Fair queueing: virtual time (start-time fair queueing, unit cost)

**How it picks.** For each tenant with ready work, start tag `S = max(vtime[t], vclock)`. Serve the
lowest `S` (ties by tenant id); charge `vtime[t] = S + 1/weight[t]`, `vclock = S`.

**Worked example (alpha 1, beta 1, gamma 3, all backlogged):**

| Claim | S alpha | S beta | S gamma | Served | Charge |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | alpha (tie → lowest id) | alpha → 1 |
| 2 | 1 | 0 | 0 | beta | beta → 1 |
| 3 | 1 | 1 | 0 | gamma | gamma → 1/3 |
| 4 | 1 | 1 | 1/3 | gamma | gamma → 2/3 |
| 5 | 1 | 1 | 2/3 | gamma | gamma → 1 |

Every 5 claims: 1 / 1 / 3, i.e. 20 / 20 / 60 % (measured exactly that over 1,000 claims).

**Why proportional:** a claim advances a tenant's clock by `1/w` and the lowest clock is always served,
so backlogged clocks stay within one step of each other; equal clock advance means claims ∝ `w`.
**No banked credit:** `max(vtime, vclock)` lifts a returning idle tenant to "now"
(`test_fairness__idle_tenant_gets_no_burst`). **Concurrent updates:** the state doc is written last
inside the claim transaction; two concurrent claims conflict, one retries with fresh state, so each
committed claim is charged exactly once (R9 test checks `vtime[t] == claims[t]/w[t]`).
**Cost per decision:** O(T log T) ranking + O(T) reads + usually one O(log W + L) probe; not O(jobs).
