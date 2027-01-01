# Primary Worker native team acceptance

Verified on Linux with actual MiniCore Host 0.28.1 (source f156b48,
remote-equivalent release pin 56b51eb547e5c84314366f63ee76149053c3d924)
and Extension 91db424, current role text 578faf3. Only the provider
model responses are scripted. No real accounts, credentials or network
model costs. This test measures integration and authorization, not
genuine autonomous model decision quality.

Run from the plugin checkout with the verified corresponding binaries:

```sh
python -B tests/fixtures/primary_worker_nested.py \
  --host /path/to/minicore-host \
  --extension /path/to/minicore-ext-superagent \
  --stock /path/to/host/example-config
```

Three consecutive runs passed; their actual result records and unchanged
binary SHA256 values are in `summary.json`.

A single user request creates one Task and one formal primary Worker
assignment/execution. The persistent primary uses create, delegate,
send, inspect, wait and control against its own native members.
Three memory child sessions receive four independent native delegations,
including a second turn queued onto the same still-live memory member.
Two sibling messages, four parent/member messages, and two Router/primary
messages are checked at actual provider input. The main worker cancels
only the targeted active member C, receives terminal child results, and
makes the sole formal ready Report. The public final is delivered once.
The members have no Superagent tools or formal reporting authority.
The fixture checks that creating a grandchild, bypassing the primary to
message or inspect the Router, and enabling leaf recursion are refused.
It also checks that unrelated private owner input never reaches the workers,
and that primary and child model/reasoning overrides affect actual model
requests without modifying the primary's persistent Session defaults.

The first positive path passed. During enhancement of the negative cases,
three runs correctly refused a prohibited nested creation but failed an
over-specific *test* assertion about the denial wording. That assertion
was corrected before the three final repetitions; production was unchanged.

The one-primary convention here is the behavior of this scripted flow,
not a new database cardinality restriction. The test does not claim
that any arbitrary real LLM will follow the prompt reliably. Separate
long-running/high-volume/restart tests and actual model quality evaluation
have their own evidence.
