# Existing behavior regression after native primary Worker delegation

Actual Host 0.28.1 (local f156b48, release pin
56b51eb547e5c84314366f63ee76149053c3d924), TUI rebuilt with that precise
pin, and the new primary-team Extension production 91db424, role
578faf3. Raw exact SHA256 values before and after every suite match.
Each fixture uses isolated synthetic data and a local scripted inference
provider, not a genuine model's judgment or a public benchmark score.

## Results

- All prior **30/30 runs passed** (24 distinct cases and six additional
  corrections); exact client approval, callback identity, native receipt
  replay, peer messages, session reuse, queued and precise cancellation,
  missing turn, maintenance and memory isolation, SIGKILL preservation,
  delivery/forget/authorized helper edits, 100/100 ingress/reopen and
  scoped synthetic embedding guards.
- Both extra native embedded TUI commands passed (4 genuine dark/light PTY
  theme scenarios): actual /superagent:ui:chat, typed input, Work/back,
  F6, Ctrl+E active executor and isolated draft.
- An additional vector-free native recall fixture initially failed at
  test database seeding with "no such table: events". Its setup assumed
  the earlier profile update implied asynchronous extension initialization;
  it did not. As in semantic_recall_e2e.py, it now waits for actual
  authenticated status.host_ready, closes the Host, then seeds historical
  records offline. No production changes and no arbitrary sleep or
  manual creation of product tables. All **3/3** reruns pass unchanged
  binaries, checking actual three-query search, authoritative source get,
  evidence-linked reply, one answer, no Task/vector creation, and deleted
  original/derived recall suppression.

Thus 27 distinct scenarios verified; 35 of 36 aggregate command attempts,
with the original fixture-order failure retained. The previous 30-run
baseline has no failure. Separate primary member tests and pressure tests
are not counted twice here. Legacy fixture output literal version labels
may say 0.28.0; summary.json records the actual product binary hashes
that were executed, the exact Host release pin and the source versions.

Run sources and original raw results are in summary.json. Example
commands in the earlier automation-delegate/README.md remain applicable;
for native lexical recall add:

```sh
python -B tests/fixtures/semantic_native_tool.py \
  --host "$HOST_BIN" --extension "$EXT_BIN" \
  --stock "$HOST_CHECKOUT/example-config" --mode lexical
```

The deterministic test proves tool/state/wiring and permission behavior
under these cases, not language-model autonomy, exhaustive crash recovery,
semantic-retrieval accuracy, or operation on non-Linux hardware.
