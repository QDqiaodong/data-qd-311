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
