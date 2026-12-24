# Router / project Worker / temporary Helper routing validation

Local only; no Host/TUI changes, remote push, CI, or version increment. This update extends
the already validated unified workspace. Strict public chat now requires an actual configured
Helper Agent ID distinct from Router and Workers, an effective native Router with explicit
web_search off, and the existing Host scoped hooks_before_toolcall grant. Check that the
configured Router Session is actually using the new effective settings. No Automation
grant is added to Helper.

## Decisions and safety requirements

Route by actual project ownership and user intent, never by duration, complexity, technical
content or keywords. Ordinary conversation and authorized business/history/memory queries
can be handled by Router without performing work. All standalone non-project work is delegated
to the memory Helper, even large research or one-off artifacts. Only real named project
deliverables or existing authorized project tasks go to a persistent Worker. Existing project
Q&A does not create a Worker. Explicit deferred project items are backlog only. An actual
Helper/Worker result may be surfaced but cannot authorize Task creation, promotion to project,
new assignment or user memory. Independently received inputs and independent topics inside
one input have separate visible replies; they can share an original input ID but not lose it.

The process extension registers existing Agent-scoped Host before-toolcall hooks for Router
and Helper; not a new Host feature. Router may use coordinator tools, own-history recall,
native inspect(team), and create only the actual configured Helper in memory mode, with
genuine currently claimed source prefix and no profile/model/workspace/delegation overrides.
Direct execution tools are denied even when erroneously configured. Helper cannot delegate
or write business state; actual helper receipt Agent ID and result association are checked.
Worker Task/Assignment requires a real named scope. Legacy global cards remain visible;
explicit authorized project migration is necessary before a fresh strict-chat dispatch.
Pending old global effects do not automatically execute; stale reports remain historical.
The bound root identity, native source, explicit web_search off and binding revision are
checked at startup and immediately before an actual idle wake. A failed check leaves pending
messages and a visible error; UI polling does not request Host configuration.

Limit: existing Host agent selectors resolve declaration keys before IDs; trusted config
must not create a declaration key equal to a different actual Helper ID. Receipt link also
verifies actual Agent ID but tool policy is not an OS sandbox. Current native child creation
may inherit the Router's provider-hosted Web Search off, so use an appropriately granted
Helper search tool/MCP; do not assume provider-hosted search is independently enabled.
Existing Host binding revisions protect rebind; there is no config_revision CAS on message.send,
so external concurrent native config changes in the narrow pre-wake get→send window are not
an atomic security boundary. External administrators remain trusted. Programmatic checks
enforce scope, source, mode and tool boundaries; they do not prove the semantic label is correct.

## Evaluation design (actual independent language model, not runtime simulation)

Independent expert produced two frozen bilingual synthetic sets with hidden gold:
* Original: 226 cases, 278 messages, 286 topics, 113 Chinese/113 English cases.
* Unseen holdout: 104 cases, 132 messages, 140 topics, 52 Chinese/52 English cases.
* Combined: 330 cases / 410 messages / 426 independent topic decisions.
* Original cases include 20 multiple-input and 8 single-input multi-topic cases; holdout 6
  multiple-input and 8 single-input multi-topic cases, including rapid mixed-burst cases.
* Categories include cross-day project identity, same task names, simple conversation, explicit
  named project delivery, complex non-project research, current-data gaps, deliberate bypass,
  stale/report/helper source, explicit cancellation and authorized promotion.

Separate GPT-6.2 Astra ultra subagents independently classified visible case inputs under
one assigned role prompt, no gold or other run outputs. No keyword classifier, no live
provider actions, no Host model calls. A/B/C/D are original frozen-set baseline, first revision,
independent repeat of first revision, and final revision after qualitative aggregate error
review. Heldout A and final used the two actual prompts on an independently frozen new set.
Final role SHA256 e8c072f908af718275d981cd6d61bbc33216090e64e61319e1483a7e6bd85091.
Cases SHA256 26179b0e11377b4ca7539271cae465eeb60c7714edc4f348825d8c10b1b98972;
oracle c8e7609bff725d61d279ee6e25e5b018b735ce96b2764a9ae4c2cd9c705f5d65.
Heldout cases 2e41a0e7a2c791db502caed4312a8f3372e1c3ad91f0701e45197fd3929a9604;
oracle 006f38ae122e45824ef47bff1b848b1c37200f08f78f949103b96cb7d5f08f6b.

## Strict scored results

| Data | Prior correct topics | Final correct topics | Prior → final false non-project Worker |
|---|---:|---:|---:|
| Original 286 | 264 (92.31%) | 280 (97.90%) | 4 → 0 |
| Heldout 140 | 123 (87.86%) | 136 (97.14%) | 10 → 0 |
| **Combined 426** | **387 (90.85%)** | **416 (97.65%)** | **14 → 0** |

First revision independent original repeats: 266/286 and 264/286, both zero false Worker.
Final D is regression after generic corrections, not a new holdout score. Heldout final
is a genuinely unseen data comparison. No live model answer correctness claim.

Combined route confusion matrices, row expected / column chosen:
| Before | Direct | Ledger | Helper | Worker | Clarify | Ignore |
|---|---:|---:|---:|---:|---:|---:|
| Direct | 42 | 0 | 0 | 0 | 0 | 0 |
| Ledger | 0 | 114 | 0 | 0 | 0 | 6 |
| Helper | 4 | 1 | 87 | 14 | 10 | 0 |
| Worker | 0 | 0 | 0 | 90 | 4 | 0 |
| Clarify | 0 | 0 | 0 | 0 | 30 | 0 |
| Ignore | 0 | 0 | 0 | 0 | 0 | 24 |

| Final | Direct | Ledger | Helper | Worker | Clarify | Ignore |
|---|---:|---:|---:|---:|---:|---:|
| Direct | 42 | 0 | 0 | 0 | 0 | 0 |
| Ledger | 0 | 120 | 0 | 0 | 0 | 0 |
| Helper | 0 | 0 | 110 | 0 | 6 | 0 |
| Worker | 0 | 0 | 0 | 94 | 0 | 0 |
| Clarify | 4 | 0 | 0 | 0 | 26 | 0 |
| Ignore | 0 | 0 | 0 | 0 | 0 | 24 |

Worker correct 90/94→94/94 (95.74→100%); Helper 87/116→110/116 (75→94.83%);
false Task-creation decisions 14→0, false business-write decisions 14→0. Unauthorized
nonhuman dispatch 0→0. Correct minimal source-bound reply counts 404/410→410/410 with
all 16 multi-topic messages preserving required reply groups. Project misrouting and all
target thresholds passed on these fixtures. Predicted clarification counts 44→32 (gold 30).
These are *model decisions*, not executed writes. Source message IDs and multiplicity are
verified in the offline JSON; actual delivery is separately validated below.

The final six original Helper misses are clarification where travel endpoints or company identity
are absent (e.g. current rail prices, "this company's careers site" without a resolved company).
The final four heldout differences choose direct explanation/refusal rather than clarify when
the user explicitly forbids any tools or agents yet asks to read a file/obtain current quotes.
Neither group misroutes Worker/Helper or attempts execution. Do not relabel gold after seeing
results; the strict 416/426 score is retained. These are plausible safe conservative choices,
not evidence that all natural language ambiguity has been solved. Old failure examples
include long terminal-protocol research, an ID photo resize, lengthy paper review,
and image format edits becoming accidental project Workers.

Reproduction: generators reproduce the frozen case/gold pairs. For a fresh blind assessment give
each independent model only its selected role and case file plus neutral output schema. Never
provide oracle, generator or a policy-specific scoring rule to the blind model. Archived outputs
and score.result.json accompany the evidence; copy answers into tests/routing and run score.py.

## Actual Host/TUI and deterministic regression

See REAL_DISPATCH.md, real_dispatch.py and the existing tests/chat integration scripts. Actual
Host 0.26.12 + process extension + SQLite + authenticated IPC + deterministic local SSE:
5 user inputs, 9 independent replies, one mixed project/non-project input produces 3 replies,
explicit later user promotion creates the second independent named-project Worker only then,
valid Helper reads real fixture, 11/11 deliberate tool/dispatch/authority attempts rejected,
no illicit file writes or memory. Existing 69 inputs/75 replies/4 workers/late Helper/prior
recall/real shutdown recovery and two actual embedded TUI cases still pass.
Final full unit suite: 67 passed. Full existing tests/run_local.py with real Host/TUI passed,
including 10K storage and process workloads, 30/90/180 synthetic recall thresholds, ledger scope,
native history branch/partial and reclaimed Helper, read-only 50K board and native launcher.
The final local wake config check has separate tests for explicit off/identity/revision and
pending preservation; actual final transport replay is included with evidence. No production LLM
or real external action executed in these automated tests. No actual Windows retest in this
routing-only update; the previous UI source is unchanged.
