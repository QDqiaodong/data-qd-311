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
