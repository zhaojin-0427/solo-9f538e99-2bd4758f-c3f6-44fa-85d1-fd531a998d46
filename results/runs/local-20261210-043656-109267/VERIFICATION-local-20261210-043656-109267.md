# Hot-segment cutover verification — local-20261210-043656-109267

- Result: **PASS** (121/121 checks passed)
- Base URL: `http://127.0.0.1:18080`
- Duration: 22.15s; Python 3.11.2 on linux
- Directory PID: 109285 → 109285 (must be identical)
- SLA threshold: 300.0 ms for compliant requests

## Key measurements

- sla_burst_new: ok=32/32 p50=57.99ms p95=69.953ms p99=70.637ms max=70.637ms
- sla_burst_old: ok=32/32 p50=43.507ms p95=61.465ms p99=64.045ms max=64.045ms
- loadgen: actions={'cancel': 1069, 'cancel_already_sealed': 995, 'cancel_idempotent_repeat': 9, 'cancel_ok': 74, 'create': 4537, 'get': 522, 'retry': 1316} http={'200': 6449, '409': 995} retry_matches=1316 mismatches=0 latency p50=24.988ms p95=60.325ms p99=93.006ms max=320.402ms
- final consistency: equal=True counts={'old_segments': 4624, 'new_segments': 4624, 'old_volumes': 4, 'new_volumes': 4} seq old=4624 new=4624
  - volume `vol-1` quota=2000000000 unsealed(old)=0
  - volume `vol-2` quota=1000000000 unsealed(old)=2500000
  - volume `vol-drama` quota=10000000 unsealed(old)=0
  - volume `vol-q` quota=1000000 unsealed(old)=0
    - new side unsealed=0 match=True
    - new side unsealed=2500000 match=True
    - new side unsealed=0 match=True
    - new side unsealed=0 match=True

## Checks

| # | Check | Result | Detail |
|---|-------|--------|--------|
| 1 | GET /healthz | ✅ PASS | {"expected": 200, "payload": {"active_side": "old", "ok": true, "pid": 109285}, "status": 200} |
| 2 | directory API reports a PID | ✅ PASS | 109285 |
| 3 | GET /admin/state (initial) | ✅ PASS | {"expected": 200, "payload": {"active_side": "old", "pid": 109285, "sides": {"new": {"db_path": "/tmp/solo-check.uRPJ55Ym/data/new.db", "mq": "127.0.0.1:19102", "mq_reachable": true, "segment_seq": 0, "segments": 0, "... |
| 4 | initial active side is old | ✅ PASS | old |
| 5 | old MQ reachable from API | ✅ PASS | {"db_path": "/tmp/solo-check.uRPJ55Ym/data/old.db", "mq": "127.0.0.1:19101", "mq_reachable": true, "segment_seq": 0, "segments": 0, "volumes": 0} |
| 6 | new MQ reachable from API | ✅ PASS | {"db_path": "/tmp/solo-check.uRPJ55Ym/data/new.db", "mq": "127.0.0.1:19102", "mq_reachable": true, "segment_seq": 0, "segments": 0, "volumes": 0} |
| 7 | seed OLD volumes + hot segments | ✅ PASS | {"expected": 200, "payload": {"enqueued": 3, "ok": true, "segments_created": 5, "segments_replayed": 0, "side": "old", "volume_state": [{"created_at": "2026-12-10 04:36:57", "quota_bytes": 2000000000, "unsealed_bytes"... |
| 8 | seed created 5 segments and enqueued 3 | ✅ PASS | {"created": 5, "enqueued": 3} |
| 9 | non-enqueued vol-2 hot segments occupy 2.5MB | ✅ PASS | {"created_at": "2026-12-10 04:36:57", "quota_bytes": 1000000000, "unsealed_bytes": 2500000, "volume_id": "vol-2"} |
| 10 | old queue delivery paused=True | ✅ PASS | {"state": {"held_len": 0, "paused": true, "queue": "segments", "ready_len": 0}, "status": 200} |
| 11 | 422 for bytes zero | ✅ PASS | {"error": "invalid_bytes", "status": 422} |
| 12 | 422 for bytes negative | ✅ PASS | {"error": "invalid_bytes", "status": 422} |
| 13 | 422 for bytes string | ✅ PASS | {"error": "invalid_bytes", "status": 422} |
| 14 | 422 for bytes bool | ✅ PASS | {"error": "invalid_bytes", "status": 422} |
| 15 | 422 for missing bytes | ✅ PASS | {"error": "invalid_bytes", "status": 422} |
| 16 | 422 for missing digest | ✅ PASS | {"error": "invalid_params", "status": 422} |
| 17 | 422 for missing request_id | ✅ PASS | {"error": "invalid_params", "status": 422} |
| 18 | 422 for empty request_id | ✅ PASS | {"error": "invalid_params", "status": 422} |
| 19 | unknown volume create -> 422 | ✅ PASS | {"payload": {"error": "unknown_volume", "message": "unknown volume 'vol-does-not-exist'", "ok": false}, "status": 422} |
| 20 | unknown volume GET -> 422 | ✅ PASS | {"payload": {"error": "unknown_volume", "message": "unknown volume 'vol-does-not-exist'", "ok": false}, "status": 422} |
| 21 | unknown segment GET -> 404 | ✅ PASS | 404 |
| 22 | unknown segment cancel -> 404 | ✅ PASS | {"status": 404} |
| 23 | malformed segment number -> 422 | ✅ PASS | 422 |
| 24 | zero segment number cancel -> 422 | ✅ PASS | 422 |
| 25 | idempotent create A | ✅ PASS | {"expected": 200, "payload": {"bytes": 100000, "digest": "dadf6a007cb8e79628f51be908600a3b3e2780d04bc6910e9d55aa6e9d7fb87f", "request_id": "local-20261210-043656-109267-idem", "segment_no": 6, "status": "unsealed", "v... |
| 26 | retry same request+params returns original | ✅ PASS | {"expected": 200, "payload": {"bytes": 100000, "digest": "dadf6a007cb8e79628f51be908600a3b3e2780d04bc6910e9d55aa6e9d7fb87f", "request_id": "local-20261210-043656-109267-idem", "segment_no": 6, "status": "unsealed", "v... |
| 27 | replay segment_no identical | ✅ PASS | {"first": 6, "replay": 6} |
| 28 | same request id different params -> 409 | ✅ PASS | {"payload": {"error": "request_id_conflict", "message": "request_id 'local-20261210-043656-109267-idem' was already used with different parameters", "ok": false}, "status": 409} |
| 29 | conflict allocates no segment number | ✅ PASS | {"after": 6, "before": 6} |
| 30 | conflict enqueues nothing | ✅ PASS | {"after": 4, "before": 4} |
| 31 | vol-q initial occupied by idem segment (100000) | ✅ PASS | {"available_bytes": 900000, "created_at": "2026-12-10 04:36:57", "quota_bytes": 1000000, "side": "old", "unsealed_bytes": 100000, "volume_id": "vol-q"} |
| 32 | over-quota create -> 409 quota_exceeded | ✅ PASS | {"payload": {"error": "quota_exceeded", "message": "volume 'vol-q' quota exceeded: need 2000000, used 100000, quota 1000000", "ok": false}, "status": 409} |
| 33 | over-quota does not occupy quota | ✅ PASS | {"available_bytes": 900000, "created_at": "2026-12-10 04:36:57", "quota_bytes": 1000000, "side": "old", "unsealed_bytes": 100000, "volume_id": "vol-q"} |
| 34 | over-quota does not enqueue | ✅ PASS | {"messages": []} |
| 35 | exact remaining quota create -> 200 | ✅ PASS | {"payload": {"bytes": 900000, "digest": "qfill", "request_id": "local-20261210-043656-109267-qfill", "segment_no": 7, "status": "unsealed", "volume_id": "vol-q"}, "status": 200} |
| 36 | vol-q now exactly full (1000000) | ✅ PASS | {"available_bytes": 0, "created_at": "2026-12-10 04:36:57", "quota_bytes": 1000000, "side": "old", "unsealed_bytes": 1000000, "volume_id": "vol-q"} |
| 37 | one byte over full quota -> 409 | ✅ PASS | {"status": 409} |
| 38 | rejected overflow enqueues nothing | ✅ PASS | {"messages": []} |
| 39 | a sealed seed segment exists for 409 cancel test | ✅ PASS | {"sealed_seed": 1} |
| 40 | cancel already-sealed segment -> 409 | ✅ PASS | {"payload": {"error": "segment_already_sealed", "message": "segment 1 is already sealed", "ok": false}, "status": 409} |
| 41 | dedicated cancel-test segment created | ✅ PASS | {"bytes": 50000, "digest": "dupcancel", "request_id": "local-20261210-043656-109267-dupcancel", "segment_no": 8, "status": "unsealed", "volume_id": "vol-1"} |
| 42 | first cancel -> 200 refunds 50000 | ✅ PASS | {"fence": {"outcome": "missing", "side": "new"}, "idempotent": false, "refunded_bytes": 50000, "segment_no": 8, "status": "cancelled", "volume_id": "vol-1"} |
| 43 | repeat cancel -> 200 idempotent no second refund | ✅ PASS | {"fence": null, "idempotent": true, "refunded_bytes": 0, "segment_no": 8, "status": "cancelled", "volume_id": "vol-1"} |
| 44 | old queue delivery paused=False | ✅ PASS | {"state": {"held_len": 0, "paused": false, "queue": "segments", "ready_len": 3}, "status": 200} |
| 45 | load generator process started | ✅ PASS | {"cmd": "/usr/bin/python3 -m hotseg.loadgen --base-url http://127.0.0.1:18080 --concurrency 10 --duration 0 --volumes vol-1,vol-2 --min-bytes 2000 --max-bytes 40000 --status-file /tmp/solo-check.uRPJ55Ym/load-status-l... |
| 46 | armed targeted hold rule on old queue | ✅ PASS | {"ok": true, "rule": {"created_at": 1796877424.8720746, "fired": false, "id": "r-113f41542438", "match": {"request_id": "local-20261210-043656-109267-victim"}, "queue": "segments"}} |
| 47 | victim segment created on OLD | ✅ PASS | {"payload": {"bytes": 3000000, "digest": "22c78cb830b7da0c9b0562372ce2f162452187e5290a365b82765f953e9b0a21", "request_id": "local-20261210-043656-109267-victim", "segment_no": 1898, "status": "unsealed", "volume_id": ... |
| 48 | victim number advances old global sequence | ✅ PASS | {"baseline": 1880, "h_no": 1898} |
| 49 | held task is exactly the victim segment | ✅ PASS | {"msg_id": "m-35a98ec597794b8d", "payload": {"bytes": 3000000, "created_at": 1796877424.9049864, "digest": "22c78cb830b7da0c9b0562372ce2f162452187e5290a365b82765f953e9b0a21", "request_id": "local-20261210-043656-10926... |
| 50 | old queue delivery paused=True | ✅ PASS | {"state": {"held_len": 1, "paused": true, "queue": "segments", "ready_len": 1}, "status": 200} |
| 51 | created all 12 un-cancelled OLD segments | ✅ PASS | {"created": 12} |
| 52 | old->new catch-up sync ran repeated passes | ✅ PASS | {"elapsed_ms": 2179.2, "passes": 9} |
| 53 | switch old->new returned 200 | ✅ PASS | {"status": 200, "sw": {"active_side": "new", "barrier_pass": {"requests_copied": 2635, "segments_copied": 2635, "segments_merged": 2635, "segments_skipped_advanced": 0, "seq_floor": 2635, "volumes_copied": 4}, "catchu... |
| 54 | active side is now new | ✅ PASS | {"active_side": "new", "barrier_pass": {"requests_copied": 2635, "segments_copied": 2635, "segments_merged": 2635, "segments_skipped_advanced": 0, "seq_floor": 2635, "volumes_copied": 4}, "catchup": null, "elapsed_ms"... |
| 55 | directory PID unchanged across switch | ✅ PASS | {"pid_after": 109285, "pid_before": 109285} |
| 56 | new sequence floor >= old HWM (no number collision) | ✅ PASS | {"active_side": "new", "barrier_pass": {"requests_copied": 2635, "segments_copied": 2635, "segments_merged": 2635, "segments_skipped_advanced": 0, "seq_floor": 2635, "volumes_copied": 4}, "catchup": null, "elapsed_ms"... |
| 57 | all 32 compliant NEW requests returned 200 | ✅ PASS | {"burst": 32, "errors": [], "max_ms": 70.637, "min_ms": 37.024, "ok_count": 32, "p50_ms": 57.99, "p95_ms": 69.953, "p99_ms": 70.637, "segment_nos": [2644, 2645, 2646, 2647, 2649, 2650, 2651, 2652, 2653, 2654, 2655, 26... |
| 58 | compliant requests succeeded within 300.0 ms (max) | ✅ PASS | {"max_ms": 70.637, "min_ms": 37.024, "p50_ms": 57.99, "p95_ms": 69.953, "p99_ms": 70.637} |
| 59 | victim readable via NEW API and still unsealed | ✅ PASS | {"body": {"bytes": 3000000, "cancelled_at": null, "created_at": "2026-12-10 04:37:04", "digest": "22c78cb830b7da0c9b0562372ce2f162452187e5290a365b82765f953e9b0a21", "request_id": "local-20261210-043656-109267-victim",... |
| 60 | victim replicated to NEW as unsealed | ✅ PASS | {"bytes": 3000000, "cancelled_at": null, "created_at": "2026-12-10 04:37:04", "digest": "22c78cb830b7da0c9b0562372ce2f162452187e5290a365b82765f953e9b0a21", "request_id": "local-20261210-043656-109267-victim", "sealed_... |
| 61 | OLD drama quota still holds victim before cancel | ✅ PASS | {"created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "unsealed_bytes": 3000000, "volume_id": "vol-drama"} |
| 62 | NEW drama quota mirrored victim occupation | ✅ PASS | {"created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "unsealed_bytes": 3000000, "volume_id": "vol-drama"} |
| 63 | cancel held victim via NEW -> 200 refunds 3MB | ✅ PASS | {"fence": {"outcome": "cancelled", "refunded_bytes": 3000000, "side": "old"}, "idempotent": false, "refunded_bytes": 3000000, "segment_no": 1898, "status": "cancelled", "volume_id": "vol-drama"} |
| 64 | cancel fence propagated to OLD side | ✅ PASS | {"outcome": "cancelled", "refunded_bytes": 3000000, "side": "old"} |
| 65 | repeat victim cancel via NEW is idempotent | ✅ PASS | {"fence": null, "idempotent": true, "refunded_bytes": 0, "segment_no": 1898, "status": "cancelled", "volume_id": "vol-drama"} |
| 66 | OLD victim row is cancelled by fence (not sealed) | ✅ PASS | {"bytes": 3000000, "cancelled_at": "2026-12-10 04:37:08", "created_at": "2026-12-10 04:37:04", "digest": "22c78cb830b7da0c9b0562372ce2f162452187e5290a365b82765f953e9b0a21", "request_id": "local-20261210-043656-109267-... |
| 67 | NEW victim row is cancelled | ✅ PASS | {"bytes": 3000000, "cancelled_at": "2026-12-10 04:37:08", "created_at": "2026-12-10 04:37:04", "digest": "22c78cb830b7da0c9b0562372ce2f162452187e5290a365b82765f953e9b0a21", "request_id": "local-20261210-043656-109267-... |
| 68 | OLD drama quota released exactly by fence | ✅ PASS | {"created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "unsealed_bytes": 0, "volume_id": "vol-drama"} |
| 69 | NEW drama quota released by cancel | ✅ PASS | {"created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "unsealed_bytes": 0, "volume_id": "vol-drama"} |
| 70 | OLD quota counters internally consistent after fence | ✅ PASS | [] |
| 71 | OLD sealer has not processed held victim before release | ✅ PASS | {"outcome": null} |
| 72 | new queue delivery paused=True | ✅ PASS | {"state": {"held_len": 0, "paused": true, "queue": "segments", "ready_len": 4}, "status": 200} |
| 73 | NEW drama free quota is full 10MB after victim cancel | ✅ PASS | {"available_bytes": 10000000, "created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "side": "new", "unsealed_bytes": 0, "volume_id": "vol-drama"} |
| 74 | new fill segments (4MB+6MB) accepted | ✅ PASS | {"f1": {"bytes": 4000000, "digest": "be3e54af163118294d227d360644b8045d5cb6b33efa4721d1897119d258bd00", "request_id": "local-20261210-043656-109267-fill-1", "segment_no": 2824, "status": "unsealed", "volume_id": "vol-... |
| 75 | NEW segment numbers continue past OLD cut HWM | ✅ PASS | {"cut_old_seq": 2635, "f1": 2824, "f2": 2831} |
| 76 | NEW drama quota is fully occupied by new segments | ✅ PASS | {"available_bytes": 0, "created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "side": "new", "unsealed_bytes": 10000000, "volume_id": "vol-drama"} |
| 77 | fill overflow -> 409 quota_exceeded | ✅ PASS | {"over": {"error": "quota_exceeded", "message": "volume 'vol-drama' quota exceeded: need 1, used 10000000, quota 10000000", "ok": false}, "status": 409} |
| 78 | fill overflow leaves quota full (no occupation) | ✅ PASS | {"available_bytes": 0, "created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "side": "new", "unsealed_bytes": 10000000, "volume_id": "vol-drama"} |
| 79 | fill overflow enqueues no task | ✅ PASS | {"messages": []} |
| 80 | overflow request has no segment record | ✅ PASS |  |
| 81 | old queue delivery paused=False | ✅ PASS | {"state": {"held_len": 1, "paused": false, "queue": "segments", "ready_len": 677}, "status": 200} |
| 82 | old held victim task released exactly once | ✅ PASS | {"ok": true, "released": [{"msg_id": "m-35a98ec597794b8d", "payload": {"bytes": 3000000, "created_at": 1796877424.9049864, "digest": "22c78cb830b7da0c9b0562372ce2f162452187e5290a365b82765f953e9b0a21", "request_id": "l... |
| 83 | held victim never sealed on OLD (no revival) | ✅ PASS | {"sealer_outcome": "cancelled_skip"} |
| 84 | OLD drama unsealed bytes still 0 after release (no double refund) | ✅ PASS | {"created_at": "2026-12-10 04:36:57", "quota_bytes": 10000000, "unsealed_bytes": 0, "volume_id": "vol-drama"} |
| 85 | every un-cancelled keep segment sealed on OLD | ✅ PASS | {"sealed": 12, "total": 12} |
| 86 | new queue delivery paused=False | ✅ PASS | {"state": {"held_len": 0, "paused": false, "queue": "segments", "ready_len": 246}, "status": 200} |
| 87 | new->old catch-up sync ok | ✅ PASS | {"passes": 3, "status": 200} |
| 88 | switch back to OLD -> 200 | ✅ PASS | {"active_side": "old", "barrier_pass": {"requests_copied": 3222, "segments_copied": 3222, "segments_merged": 2652, "segments_skipped_advanced": 570, "seq_floor": 3222, "volumes_copied": 4}, "catchup": null, "elapsed_m... |
| 89 | active side restored to old | ✅ PASS | {"active_side": "old", "barrier_pass": {"requests_copied": 3222, "segments_copied": 3222, "segments_merged": 2652, "segments_skipped_advanced": 570, "seq_floor": 3222, "volumes_copied": 4}, "catchup": null, "elapsed_m... |
| 90 | directory PID still unchanged after switch-back | ✅ PASS | {"back": 109285, "first": 109285} |
| 91 | all 32 switch-back OLD requests -> 200 | ✅ PASS | {"burst": 32, "errors": [], "max_ms": 64.045, "min_ms": 27.857, "ok_count": 32, "p50_ms": 43.507, "p95_ms": 61.465, "p99_ms": 64.045, "segment_nos": [3230, 3231, 3232, 3233, 3235, 3236, 3237, 3238, 3239, 3240, 3241, 3... |
| 92 | switch-back compliant requests < 300.0 ms (max) | ✅ PASS | {"max_ms": 64.045, "p50_ms": 43.507, "p95_ms": 61.465, "p99_ms": 64.045} |
| 93 | post-switch-back OLD numbers continue sequence | ✅ PASS | {"first_nos": [3230, 3231, 3232], "seq_floor": 3222} |
| 94 | loadgen retries all matched original segment numbers | ✅ PASS | {"matches": 1316, "mismatches": 0} |
| 95 | old queue empty after drain | ✅ PASS | {"acked": 4035, "held_len": 0, "inflight_len": 0, "published": 4035, "ready_len": 0} |
| 96 | old sealer not paused at end | ✅ PASS | False |
| 97 | new queue empty after drain | ✅ PASS | {"acked": 587, "held_len": 0, "inflight_len": 0, "published": 587, "ready_len": 0} |
| 98 | new sealer not paused at end | ✅ PASS | False |
| 99 | reconcile reached equality | ✅ PASS | {"changes": 2088, "merge_conflicts": [], "rounds": 2, "segment_diffs": [], "volume_diffs": []} |
| 100 | FINAL: both DBs per-volume unsealed bytes identical | ✅ PASS | [] |
| 101 | FINAL: both DBs all segment records identical | ✅ PASS | [] |
| 102 | FINAL: no quota counter integrity issues on either DB | ✅ PASS | {"new": [], "old": []} |
| 103 | FINAL: segment counts match | ✅ PASS | {"new_segments": 4624, "new_volumes": 4, "old_segments": 4624, "old_volumes": 4} |
| 104 | FINAL: sequence high-water marks agree and cover max no | ✅ PASS | {"new_seq": 4624, "old_seq": 4624} |
| 105 | FINAL victim cancelled on BOTH databases | ✅ PASS | {"new": "cancelled", "old": "cancelled"} |
| 106 | FINAL fill segment 2824 identical/sealed | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 107 | FINAL fill segment 2831 identical/sealed | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 108 | FINAL keep segment 2031 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 109 | FINAL keep segment 2040 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 110 | FINAL keep segment 2050 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 111 | FINAL keep segment 2059 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 112 | FINAL keep segment 2067 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 113 | FINAL keep segment 2074 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 114 | FINAL keep segment 2079 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 115 | FINAL keep segment 2089 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 116 | FINAL keep segment 2097 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 117 | FINAL keep segment 2103 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 118 | FINAL keep segment 2111 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 119 | FINAL keep segment 2119 sealed on both | ✅ PASS | {"new": "sealed", "old": "sealed"} |
| 120 | final directory PID equals initial PID | ✅ PASS | {"first": 109285, "last": 109285} |
| 121 | exactly two switch records (old->new, new->old) | ✅ PASS | {"switch_count": 2} |
