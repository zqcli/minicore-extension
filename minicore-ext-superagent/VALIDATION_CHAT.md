# Super-agent interactive acceptance checklist

Use a disposable ledger, isolated Host/TUI configuration and dedicated test
Agents as described in [setup](README.md). Real model turns may incur costs.
Record the OS, terminal, Host/TUI versions, `minicore-ext-superagent --version`,
Automation grants and observed results for each run. This is a test plan.

1. Start Host with `serve` configured, then open `/superagent:ui:chat`. Check
   the four Flow panels and the bound Router identity. Resize the terminal and
   inspect a multiline Markdown reply and a Mermaid block in light and dark mode.
2. In Chat, ask two unrelated questions without waiting for the first reply.
   Check the correspondence between submissions and answers. Reopen Chat and
   verify that committed messages survive without duplicate submissions.
3. With Router and Worker grants only, request an authorized one-off file
   lookup in the test workspace. Check native Helper delegation and the Router's
   relayed result. Verify the lookup did not create a project task.
4. Request a named project task with explicit acceptance criteria. Inspect its
   Worker and ask for progress directly in Flow. Switch back to the Router and
   verify the conversation target. Compare the task and report in Board with
   `/superagent:ui:board`; browsing the modal must not change task state.
5. Add the configured Helper ID to the Automation grant, reload and start a
   fresh memory Helper from **Helpers · mem**. Send a direct follow-up. Compare
   the observed session stream and context token reading with Host data; missing
   telemetry must not be presented as a measured zero.
6. Close the panels and restart Host against the same test ledger. Verify the
   Router binding and saved tasks, reports and chat. Do not expect a temporary
   Helper session to survive. Check Host state before retrying interrupted work.

Record blocked or untested cases separately. A successful build or `--version`
check alone does not establish interactive behavior on any platform.
