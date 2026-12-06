# Release regression localization

`locate(revisions, command)` probes an ordered linear release series and returns the adjacent last passing and first failing revisions. It checks both endpoints, then uses binary search. Each probe launches the given trusted command with the revision appended as one argument. Exit 0 means pass, exit 1 means fail. Other exit states, launch errors and timeouts raise `Inconclusive` with the observations gathered so far.

The caller supplies stable ordered revisions and a monotonic pass-to-fail predicate. This service core performs process execution and boundary classification. The caller owns source checkout and repeated sampling. The example probe loads a local release manifest and executes a synthetic program per revision to validate its rendered route.

## Shared probe pool

`ProbePool(root, slots)` lets independent Python processes on the same Linux
host and user share bounded probe capacity through a common local directory.
The first process to construct the pool fixes `slots` (1–8); constructing the
same directory with another value raises `ValueError`. A small broker process
owns the slots, the FIFO queue and the probe process groups, so a caller can
die without stranding a slot.

```python
from regression import ProbePool

# Every process uses exactly the same directory and slot count.
pool = ProbePool('/var/tmp/regression-pool', 4)
handle = pool.submit(revisions, command, timeout=3)  # independent request
try:
    boundary = handle.result()          # None = wait indefinitely
except TimeoutError:                    # result deadline only; probe continues
    ...
except Cancelled:
    ...
handle.cancel()                         # True when cancel was accepted
```

`submit` accepts 2–128 revisions and 1–32 command arguments and returns at once;
the first probe is already queued or holding a slot. Slots are per probe: a
waiting request enters the FIFO queue again between probes, and a probe's
timeout starts when it is admitted, not while queued. Managed descendants (same
process group and session as the probe) are terminated after every probe, and a
request cancel or a vanished caller ownership is taken over as soon as another
process runs the pool, without waiting for the probe timeout. `result()` raises
`Inconclusive` with the usual `Evidence`, `Cancelled` (keeping completed
observations), or `TimeoutError`; `cancel()` returns `False` for a terminal or
already-cancelled request. At most 16 unfinished localizations are accepted.

`python3 -B acceptance_pool.py child-release|sigkill|cancel` runs the
real-process acceptance scenarios, including a helper that ignores `SIGTERM`.

## Paired latency localization

`measure_latency(source, samples, delta_us, max_slow, *, scratch)` reviews one
trusted probe's ASCII timing stream. Each line is `R\t<id>\t<us>` (baseline) or
`T\t<id>\t<us>` (trial); the ids are `0..samples-1` (1–65536), may arrive in any
order, and the microseconds are uint32. The two sides are paired by id, and a
sample is slow when `T - R > delta_us`; the measurement returns `pass` only when
the slow count does not exceed `max_slow`. Duplicate ids, missing sides,
out-of-range values, malformed lines or an incomplete trailing line all return
`invalid_output` with `pairs` and `slow` set to `None`. `source.read(n)` may
short-read or block (an empty read is EOF, an `OSError` propagates unchanged and
reads stay at or below 32 KiB), and `scratch` must be an existing empty
directory. The result also reports `peak_buffer_bytes` and
`peak_scratch_bytes`; retained library memory stays under 768 KiB and the sample
temp files in scratch total at most 1 MiB, and every temp file is removed when
the measurement ends or fails. Booleans are not accepted as integers and bad
arguments raise `ValueError`.

`ProbePool.submit_latency(revisions, command, *, samples, delta_us, max_slow,
budget, timeout=3)` runs the same comparison across an ordered revision series
through the shared slots and FIFO. The trusted `command` receives the revision
as its last argument and prints the timing stream on stdout. Only an exit 0 is
judged by the latency rules: a non-zero exit is recorded `exit N`, while
timeouts, launch failures and `invalid_output` are retained in probe order
without inferential force. Each revision is attempted at most once and every
launch (including failed ones) consumes one unit of `budget` (2..revision
count); invalid arguments raise `ValueError` before any probe starts, and the
request counts toward the ordinary pool's 16 unfinished localizations. A slot is
released only after the whole process group — including descendants still
holding the stdout pipe — is reaped, and a latency probe that stops writing does
not block ordinary `submit` requests from using the other slots.

The decision rule is monotone pass-to-fail. The left endpoint is probed first,
then the right; without an established pass then fail the run is
`inconclusive` with both bounds `None`. With a bracket, the next probe is the
untested revision closest to the midpoint of the proven interval (the earlier
revision wins an exact tie). Neutral results never serve as a boundary and never
stop the search while budget and testable revisions remain. `result()` returns
`status`, `last_good`, `first_bad` and `observations`; an adjacent proven pair is
`located`, otherwise exhausting the budget or the testable interval is
`inconclusive` while still reporting the narrowest proven interval. Each
observation exposes `revision` plus the measurement fields, with `pairs` and
`slow` set to `None` when no trustworthy measurement exists.

`python3 -B acceptance_latency.py latency|slot-sharing` runs the real-process
scenarios: a full r1–r5 localization, an invalid duplicate-id stream retained
while the search continues past it, a later pass that bypasses the invalid
revision, reordered short-read pairing with the resource bounds, and a stalled
latency probe sharing the pool with an ordinary `submit` while a
stdout-holding descendant keeps its slot until the group is cleared.


## Published releases

`publish_release(manifest, program, *, manifest_size, program_size, byte_limit)`
installs one generation of probe data into the pool. Both inputs are binary
streams that only need `read(n)`; short reads, blocking reads and `OSError`s are
supported. Every chunk is stored in the shared directory as it arrives, so the
caller's streams or files never need to outlive the call. The manifest is a
UTF-8 JSON object with 2–128 distinct non-empty version keys mapping to strings
(duplicate keys are rejected). The program is non-empty, trusted UTF-8 Python
source; the library runs it with the installed Python interpreter, passing the
generation's manifest path and then the revision as its arguments. Exit
classification is unchanged.

Both streams are checked against their declared lengths and validated before
anything becomes active; the pair is installed together, and the call returns a
non-empty identifier unique within the pool. `active_release()` on any pool
instance sharing the directory reports the active identifier, or `None` before
the first successful publish. A failed publish keeps the previously active
generation and every existing localization, and releases its reservation so the
publisher can retry. The first successful publish fixes `byte_limit` (2 bytes to
32 MiB); later publishes must pass the same value. At most one publish may be in
progress at a time, and unknown or incomplete payloads are never served. Invalid
encoding, structure or declared length raises `ValueError`; a failing source
stream raises its own `OSError`. Storage reservations are checked before any
input is read, so a full pool raises `ReleaseStorageFull` (a `RuntimeError`
subclass) without touching the streams.

`submit_release(revisions, *, timeout=3)` accepts a localization bound to the
generation active at acceptance time; the returned handle exposes a read-only
`generation` and keeps using that generation's manifest and program for its
whole lifetime, even across later publishes and while it waits for its first
probe slot. It raises `RuntimeError` when no generation is active, and
`ValueError` when a requested version is not in the active manifest, without
starting any probe. Version count, per-probe timeout, FIFO ordering, capacity,
`result()` and `cancel()` semantics match `submit`.

The quota covers the active generation, older generations with unfinished
localizations (queued, running or finishing), and in-progress imports. The
storage need of a declared import is reserved before reading starts. Payloads
that share one underlying inode — hard links or an already-open handle — count
once. Metadata, validation buffers and per-transfer read/write buffers up to
64 KiB are excluded; payload copies retained to feed later probes are included.
The active generation is always available to new requests. A retired generation
frees its slot as soon as its last localization terminates (a `result()` timeout
does not terminate it), and terminal handles keep returning their results.

```python
admin = ProbePool('/var/tmp/regression-pool', 4)
generation = admin.publish_release(manifest_stream, program_stream,
                                   manifest_size=len(manifest_bytes),
                                   program_size=len(program_bytes),
                                   byte_limit=8 * 1024 * 1024)
handle = ProbePool('/var/tmp/regression-pool', 4).submit_release(revisions)
assert handle.generation == generation
boundary = handle.result()
```

`python3 -B acceptance_release.py release-flow` runs the cross-process release
scenario: a stalled import, submissions on the old generation, a failed import,
a successful replacement, and a storage refusal with both generations still
usable.

## Staged releases and regression checks

`stage_release(manifest, program, *, manifest_size, program_size, byte_limit)`
imports a candidate generation through the same validation, stream draining,
single-import lock and storage quota as `publish_release`, but never changes
`active_release()`. An active generation must already exist. A pool keeps at
most one successfully staged candidate; staging another while one remains
raises `RuntimeError`, and the candidate gets its own identifier.
`discard_staged(candidate)` drops it and returns its quota, raising
`ValueError` for an unknown candidate and `RuntimeError` while an unfinished
check still uses it. Ordinary `submit_release` keeps using the active
generation the whole time.

`submit_release_check(candidate, revision, record, *, trace_limit, timeout=3)`
accepts one check bound to the generation active at acceptance (the control)
and the staged candidate (the trial). The trusted `record` command is run
exactly as supplied to capture a single binary trace; the same bytes are then
replayed once through each generation's real probe (its own program, manifest
path and revision, with `REGRESSION_RELEASE_CHECK=1` and the trace on stdin).
`trace_limit` is an integer from 1 byte to 16 MiB; a pool needs at least two
slots. Invalid arguments, candidate or revision raise `ValueError` before any
process starts. At most one check is unfinished per pool, and it counts toward
the 16 unfinished requests; either limit raises `RuntimeError`. The recorder
holds no test-resource slot, while each replay probe occupies one ordinary slot
and queues behind already-waiting ordinary probes.

A recording counts only when the recorder exits 0, emits a non-empty stream
within `trace_limit`; otherwise the check is `inconclusive` with no trace
summary. Replay probes print one UTF-8 JSON receipt (at most 1024 bytes) with
`bytes` and a lowercase-hex `sha256` of what they actually read. Only when both
receipts match the recorded length and digest *and* the control exits 0 does
the candidate's exit decide: 0 is `approved`, 1 is `regressed`; anything else
(including an early probe exit, a missing/mismatched receipt or an output over
the receipt limit) is `inconclusive`, with the real evidence retained. The
handle's `result()` returns a `ReleaseCheck` exposing `status`, `base`,
`candidate`, `revision`, `trace_bytes`, `sha256`, `control`, `trial`, plus
`peak_buffer_bytes` and `peak_spool_bytes`; `cancel()` raises `Cancelled`.
Retained user-space trace copies total at most 256 KiB; larger traces spool to
a file whose total length never exceeds `trace_limit`.

`check_handle.promote()` switches the active release to the tested candidate,
returning its identifier. It only accepts an `approved` check whose control is
still the active generation and whose candidate is still staged; otherwise it
raises `ReleaseGateDenied` (a `RuntimeError` subclass) with reason
`unverified`, `stale_base` or `stale_candidate`, in that order, leaving both
releases untouched. Promotion consumes the staging without interrupting
localizations already bound to earlier generations.

```python
admin = ProbePool('/var/tmp/regression-pool', 4)
candidate = admin.stage_release(manifest_stream, program_stream,
                                manifest_size=len(manifest_bytes),
                                program_size=len(program_bytes),
                                byte_limit=8 * 1024 * 1024)
check = admin.submit_release_check(candidate, 'r7', record_command,
                                   trace_limit=4 * 1024 * 1024)
verdict = check.result()
if verdict.status == 'approved':
    check.promote()
```

`python3 -B acceptance_release_check.py release-check` runs the full
record-replay-promote scenario (partial-read failure, regression, over-limit
recording, stale-base rejection and a verified switch), and
`python3 -B acceptance_release_check.py slot-capacity` confirms the replay
probes compete for the same bounded test-resource slots as ordinary probes.

## Durable version localizations

`submit_durable(job, bench, revisions, command, lookup, *, timeout=3)` accepts a
localization that survives both the caller exiting and the pool service being
hard-killed (`SIGKILL`), as long as the Linux host stays up. Every durable
order is persisted in the pool directory before its first probe runs, so a
caller that exits after acceptance never withdraws it; `open_durable(job)` from
any process sharing the directory returns a handle whose
`result(wait_timeout=None)` re-connects to the same localization. `job` and
`bench` are 1–64 ASCII letters, digits, `_` or `-`. A pool holds at most 32
distinct jobs, counting finished ones; a full pool raises `RuntimeError`.
Re-submitting a known `job` with identical parameters returns the original
localization without launching anything, while different parameters for the
same job or an unknown `open_durable` raise `ValueError`.

The trusted execution `command` follows the same version, ordering and
wait rules as `submit`: both endpoints are checked first and then the series is
bisected, sharing the ordinary probe slots and FIFO. Its last argument is the
version, and its environment carries `REGRESSION_BENCH` plus a pool-wide unique
`REGRESSION_ATTEMPT_ID`. For any one job, the execution command of a version
starts at most once. A normally observed exit 0/1 is still pass/fail. The
separate trusted `lookup` command is used only when no trustworthy 0/1 exists
(timeout, an odd exit, a launch loss or a service restart while the probe was
running): after the probe's process group has been cleaned, its last argument
is that attempt id and it runs with its own positive `timeout`. It may answer
`missing\n` when the bench cannot book the operation (not executed, or executed
but unbooked); only an exit 0 whose output is exactly `pass\n` or `fail\n`
restores that real result. Nothing is ever re-run to distinguish the cases. If
the attempt still cannot be confirmed, `result()` raises `Inconclusive` with
the earlier observations and an `unsettled` evidence entry for that version.

A bench hosts at most one unfinished localization or one calibration at a
time. A new job meeting an occupied bench raises `BenchUnavailable` (a
`RuntimeError` subclass) with `reason="busy"`. Once a job leaves an
`unsettled` attempt, its process group is cleaned and the pool-wide slot is
returned, but the bench stays quarantined and refuses new jobs with
`reason="quarantined"`; other benches and every ordinary request keep running.
`recover_bench(bench, job, calibration, *, timeout=3)` accepts only the job that
caused the current quarantine (otherwise `ValueError`) and reports `busy` while
a calibration already runs. The trusted calibration command runs exactly as
supplied, with `REGRESSION_BENCH` in its environment, through the shared slots
and FIFO. Exit 0 after the group is fully cleaned returns `True` and lifts the
quarantine; any other real result returns `False` and keeps the bench
quarantined so the call can be retried. An interrupted service never leaves a
confirmed calibration behind, so the bench remains quarantined until an
explicit, fully observed success. Delivered localization results never change
because of later bench bookkeeping or calibration.

```python
admin = ProbePool('/var/tmp/regression-pool', 4)
handle = admin.submit_durable('nightly-42', 'bench-7', revisions,
                              probe_command, ledger_lookup, timeout=3)
boundary = handle.result()
# After a hard broker kill, a different process can take the same job back.
boundary = ProbePool('/var/tmp/regression-pool', 4).open_durable('nightly-42').result()
```

`python3 -B acceptance_durable.py durable` runs the real test-bench scenario:
a broker frozen and killed after a parked probe wrote its ledger receipt,
cross-process retrieval with the version executed exactly once, an unbooked
operation that settles `unsettled` and quarantines the bench while ordinary
work continues, and a failing then successful calibration that releases the
bench without changing the old job's evidence.


## Run locally

Python 3.9+ and the standard library. The sample uses eight synthetic releases in a temporary directory.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
last_good=r4 first_bad=r5 probes=5 unavailable=r4:inconclusive
```
