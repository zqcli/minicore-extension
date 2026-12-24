# Strict role dispatch: actual Host integration

Run from the plugin root, using the original MiniCore Host/TUI 0.26.12 binaries:

```sh
python3 tests/routing/real_dispatch.py --host /path/to/minicore-host --output tests/routing/real_dispatch.result.json
python3 tests/chat/real_chat.py --host /path/to/minicore-host --output tests/chat/real_chat.result.json
python3 tests/chat/real_chat_tui.py --host /path/to/minicore-host --tui /path/to/minicore-tui --output tests/chat/actual_tui
python3 tests/chat/real_chat_tui_actions.py --host /path/to/minicore-host --tui /path/to/minicore-tui --output tests/chat/actual_actions
```

Actual Host, Extension process, IPC, native agent creation, file tool execution and hooks; synthetic deterministic local OpenAI-compatible SSE model. All temporary fixture data, no external network, real account or production data. Test does not measure natural-language dispatch accuracy.

**Strict negative cases:** deliberately misconfigure Router with Host-advertised read/bash/write and Helper with agent/superagent_task/superagent_memory. Actual before_toolcall hook denies all 11 cases: direct read/bash/write, native Worker selection, persistent Helper, missing source, forged source, global scope task, Helper re-delegation, Helper task mutation, Helper durable memory mutation. Exact policy error text in JSON result. No created marker files, no secret content returned, no extra task or memory. An allowed actual Helper read returns the fixture content.

**Positive mixed/workflow:** five unique human inputs, nine independent public replies. Mixed user input with named Project A delivery and independent non-project research returns three separate replies (ack, actual project Worker report, actual Helper result). Simple conversational question creates no card. Another standalone complex non-project question creates only a temporary Helper, no new card/assignment. Repeating that request with identical client UUID leaves one input. Only subsequent human instruction explicitly promoting it to named Project B creates a second Task and second persistent Worker; source is that later human input. Two same-titled cards remain distinct by project. This is a deterministic protocol assertion, not proof that an LLM will always classify ambiguous requirements correctly. Cross-day history/recall is covered by previously separate simulated-date tests, not by pretending these short tests elapsed a calendar day.

**Regression:** previous 69-user-input throughput test now runs with strict policy. 75 independent replies, 74 user/report/helper events handled, zero duplicate rows, 4 simultaneous Workers and deliberate D/B/C/A return ordering, late Helper association, memory recall, source/finish/revision guards, true Host SIGKILL and restart handling all pass. Actual Host session.get config explicitly confirms Router web_search=off in both strict and prior tests. Normal Router tool advertisement has no read/bash/write. Local fixture IPC p50=.349ms/p95=.852ms, no live-model or production-drive performance claim.

Both previous real embedded-TUI tests pass under the strict policy: four keyboard messages/five independent replies and F2/F6 round-trip; four keyboard-driven business commands/five independent replies, true user source IDs for Task and scoped Memory, Worker report cannot accept own task, user acceptance marks Done, native Worker Session open by exact ID.
