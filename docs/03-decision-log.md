# Decision log and AI corrections

The brief requires **decision notes** that name at least three things the AI got wrong, and the
graders read the AI history for what we questioned. Add an entry whenever:
- the AI's code or claim turned out wrong,
- we rejected an AI suggestion, or
- we checked something important.

Add it **when it happens**; it's hard to reconstruct afterwards.

| # | Found by | What the AI proposed / claimed | What was wrong | Fix, and how we check it |
|---|---|---|---|---|
| 1 | Me, review round 1 | Fenced writes filtered only on `_id, fence, status:"running"`. The draft (§5.3) explicitly said a late heartbeat reviving an expired lease was fine. | Between `lease_until` and reassignment, an expired worker could still renew the lease or save a result. "At most one saved result" still held, but "a worker that lost its lease can never change the job" and "the DB clock decides expiry" did not. | Every fenced write also requires `lease_until > $$NOW` in the same atomic filter. Test **both**: (a) the gap after expiry, before any reclaim; (b) after worker B has claimed. |
| 2 | Me, review round 1 | Fairness charge as a separate write after the claim. The AI claimed "no charge is ever lost" and a (workers − 1) bound on deviation. | A crash between the claim and the charge gives the tenant an uncounted turn. The bound was asserted, never proven. | Claim + charge in one short transaction. Every successful claim writes `scheduler_state` last, so concurrent decisions conflict and retry (serialized). Prove with 1,000 claims × 3 concurrent claimers (R9). The AI then added two risks of this fix: R6 (an abandoned transaction holds the state doc) and R7 (retry storm with 50 claimers). |
| 3a | Me, review round 1 | "Insert the child, then recheck its parents" to close the parent-finishes-first race | Not durable: if the API dies after the insert and before the recheck, the child is blocked forever, and the repair loop only scans *parents* with `propagated:false`. | `needs_reconcile:true` is written in the same insert; maintenance processes stale markers. Test: insert with the marker set and skip the recheck, finish the parent, then assert that maintenance unblocks the child. |
| 3b | Me, review round 1 | Replay changed `dead` to `pending` without regard to unfinished propagation | A failure not yet propagated could be lost on replay, so whether the children were canceled depended on crash timing. | **Decided: replay-first.** Replay delivers the pending propagation (idempotent) before requeueing. I rejected the "ordered outcome outbox" alternative as more complex than needed. |
| 4 | Me, review round 2 | The design never said *when* the handler may start after a transactional claim | With a transaction, a claim isn't real until it commits. A slow or retried commit can also use up lease time, so the handler could start for a claim that never committed, or on an already-expired lease. | Start the handler only after the commit is confirmed AND one fenced heartbeat (LIVE filter, DB clock) succeeds. If the commit result is unknown, don't run the handler. |
| 5 | Me, review round 2 | `propagated` was marked complete by `_id` only, and the replay filter didn't include the fence | A stale propagator for run F could finish late and mark a **newer** run's (F+1) outcome as delivered after a replay plus a second failure, so the new outcome would never reach the children. | Mark complete with `{_id, fence:F, status:S, propagated:false}`; replay filters on `{status:"dead", fence:F, propagated:true}`. Test: a stale propagator can't clear a newer run's flag. |
| 6 | Me, review round 2 | The cascade BFS canceled child j without a repair marker, and only went on to j's children "if the update matched" | This broke the AI's own rule that every terminal transition sets `propagated:false`. A crash mid-BFS left j canceled, and when the parent's propagation re-ran, it skipped j's subtree because j's cancel no longer matched. Grandchildren stayed blocked forever. | Cascade cancel writes `propagated:false` on j in the same write, so j owns its subtree's cascade and maintenance continues from j. Test: crash after canceling j, then assert maintenance finishes the subtree. |

## Unverified AI claims (each must be confirmed or corrected before we rely on it)
From `02-architecture.md` §12. Move each one into the table above once checked.
- [x] R1 ✅ (Phase 0) Fresh volume: `rs0` initiated itself and became PRIMARY during `up`. `docker compose restart mongo`: PRIMARY again in about 8 s, and the API's `/health` returned 200 again without restarting the API.
- [ ] R2: the claim query uses index #1 with no in-memory SORT (`explain()`); `$$NOW` vs literal DB time (Phase 1)
- [x] R3 ✅ (Phase 0) `test_spike_r3__find_one_and_update_accepts_pipeline_update_and_sort` passes (PyMongo async, MongoDB 7.0, Python 3.12).
- [x] R4 ✅ (Phase 0) With no `.env` present, `docker compose config` resolves every default (`replicas: 3`) and the stack boots. (The full fresh-*clone* check is in Phase 6.)
- [x] R5 ✅ (Phase 0) croniter 7.0.0 was released 2026-11-09 and is now maintained under github.com/pallets-eco/croniter (checked via the PyPI JSON API). We keep croniter.
- [ ] R6 (partly ✅ in Phase 0: `transactionLifetimeLimitSeconds=10` is accepted as a startup parameter, confirmed with `getParameter`). The kill-before-commit experiment is still Phase 3.
- [ ] R7: 50 concurrent claimers, no duplicate claims, no missing jobs; time and conflict count (Phase 2)
- [x] R8 ✅ (Phase 0, earlier than planned) `test_spike_r8__expr_now_filter_rejects_write_on_expired_lease`: expired lease → 0 matched, live lease → 1, stale token → 0.
- [ ] R9: 1,000 claims, 3 concurrent claimers, weights 1:1:3, each share within ±5 points (Phase 3)
- [ ] Retryable writes really return the original `findAndModify` result after a lost reply (driver docs)
- [ ] Motor is deprecated in favour of PyMongo async (check the PyPI / MongoDB docs page, cite it in the README)
