# Release regression localization

`locate(revisions, command)` probes an ordered linear release series and returns the adjacent last passing and first failing revisions. It checks both endpoints, then uses binary search. Each probe launches the given trusted command with the revision appended as one argument. Exit 0 means pass, exit 1 means fail. Other exit states, launch errors and timeouts raise `Inconclusive` with the observations gathered so far.

The caller supplies stable ordered revisions and a monotonic pass-to-fail predicate. This service core performs process execution and boundary classification. The caller owns source checkout and repeated sampling. The example probe loads a local release manifest and executes a synthetic program per revision to validate its rendered route.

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
