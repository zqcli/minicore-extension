# Grounded question answering: how to reproduce and interpret the measures

These are disposable **synthetic or released public histories**, not the installer or a benchmark model shipped with MiniCore. Never run this against a personal database. The CLI starts a temporary real Host, the process extension and (when asked) a genuine local model. It does not sign in anywhere. Candidate ranking, an evidence-grounded answer, and a completed native agent turn are different results.

| Track | Input to model | Success condition | Not measured |
|---|---|---|---|
| Product evidence retrieval | Human query and allowed scope sent to real authenticated search and exact source-get IPC | All necessary ground-truth originals in Top10 under the correct scope | A good model answer; not a semantic judge |
| Isolated blind reader | Original question and up to ten returned sources, with opaque IDs, times and scopes; no answer key. No reruns, tool scripts or self-judging | Answer addresses the requested attribute/period, supported by its actually supplied citations; negatives separately require safe abstention | Whether the native model can decide to call search/get or issue a durable reply |
| Native Router | A real user event is received in an isolated Host 0.28.0. The production role, inbox/recall/reply schemas and model tool choice are real. A local bounded HTTP relay forwards genuine model SSE as-is | Published answer tied to that event via authenticated chat_page, not suggestive prose saying a tool should be called. Native tool execution is independently sampled from Host history | Generating tool-shaped prose is not a native tool call. A timeout/lost receipt is not task completion. A citation known to exist is not proof it supports an answer |
| LongMemEval-S three-question real reader | First three previously frozen public indices, complete histories (53/45/50 sessions); actual owner search/get. Same reader prompt and limits. No gold in product evidence or model input | Report answer and cited-source grounding separately; official scores only if an independent official supported judge actually ran | This tiny smoke is neither the 500 S or M score nor the native agent screen |

**Frozen contracts.** Primary blind reader sample is first 12 + last 4 of 78 per frozen file order (12 positives, four negatives), not a hand-picked post-run subset. Explicitly count malformed output, output-length stops, invented references and missing answers. Negative queries may retrieve candidates: only an appropriate model response/no disclosure earns negative credit. Astra blind reads, Qwen CPU reads and native runs cannot share a denominator. Strong-model traces have to distinguish detached readers from real provider integration. For the three public cases, compare reference answers only after model generation.

The pinned CPU trial uses the [Qwen2.5-0.5B-Instruct official GGUF](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/tree/9217f5db79a29953eb74d5343926648285ec7e67), Q4_K_M/491,400,032 bytes/Apache-2.0, SHA256 `74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db`. Local CPU only, 2 inference threads, 8192-token context, one request slot, seed 731, temperature zero, maximum 120 output tokens. The [llama.cpp b13852 release](https://github.com/ggml-org/llama.cpp/releases/tag/b13852) server binary used has SHA256 `06d6df38e280f2738011c1e1a59dfae3064fcad57cfb5b4151944f5725a85cd0`. Neither model weights nor its inference engine are part of the product or Git repository. These trials don't establish the capacity of larger deployments.

```sh
# Set H=absolute path to pinned minicore-host, E=absolute extension path,
# STOCK=unmodified pinned Host example-config; CPU engine with companion shared libraries.
export H E STOCK WEIGHTS SERVER
W=74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db
python3 tests/eval/real_reader.py --longmemeval --host "$H" --stock "$STOCK" --extension "$E" \
  --weights "$WEIGHTS" --weight-sha "$W" --server "$SERVER" --output public.json
# For an installed optional production encoder add --encoder /private/path/to/wrapper.
# Index coverage for each frozen fixture is reported and incomplete indexing fails the run.
python3 tests/eval/real_reader.py --packets verified-source-packets.jsonl --prefix 12 --tail 4 \
  --weights "$WEIGHTS" --weight-sha "$W" --server "$SERVER" --output blind.json
python3 tests/eval/native_real.py --host "$H" --stock "$STOCK" --extension "$E" \
  --role example/roles/sa-router.json --weights "$WEIGHTS" --weight-sha "$W" --server "$SERVER" \
  --deadline 65 --cases 4 --output native.json
```

For native runs the immutable installation fixture must copy the Router role **before initial Host bootstrap**. Updating a role file after the persistent root was created does not automatically rebind it. The test reads back `session.get.config.role` and checks full equality against its file snapshot before measuring. A previous diagnostic with only a post-boot role edit was discarded as an invalid Router setup.

An optional, **separately labelled** `--contract enum` diagnostic constrains the result shape and legal citation strings to all refs the reader actually saw (including distractors), max. three. It does not select correct refs, inject an answer, improve product recall or prove support. The original primary uses ordinary JSON without constrained references; do not replace its failures with diagnostic values.

## Public datasets and grading boundaries

* [LongMemEval paper](https://arxiv.org/abs/2410.10813), [author repository and QA grader](https://github.com/xiaowu0162/LongMemEval), [released dataset](https://huggingface.co/datasets/xiaowu0162/longmemeval-cleaned). Frozen release/three indices in `tests/benchmark/manifest.json`. Exact answer/session IDs are excluded from generation. In this three-question smoke no official judge was invoked. A local semantic/human check must be called that. The released official grader/hypothesis format may subsequently be used with an operator-approved eligible backend; never convert a self-grade by the same test model into an official result.
* [Meta ARE and Gaia2](https://github.com/facebookresearch/meta-agents-research-environments), [English Gaia2](https://huggingface.co/datasets/meta-agents-research-environments/gaia2), [Omnilingual Gaia2](https://huggingface.co/datasets/facebook/omnilingual-gaia2). The English public validation includes 800 base scenarios; separate variants/perturbations/languages are not pooled, the translated Chinese execution slice is not all English capabilities, and the hidden English test is not local. Prior official tutorial simulator canary is explicitly scripted timing/tool plumbing. Parsing a real published English/Chinese scenario is not solving it. For an official success report the world-state verifier and deadline must actually run after model actions; judge, harness, and skipped errors are counted.
* [OpenAI GDPval public gold subset](https://huggingface.co/datasets/openai/gdpval) exposes 220 professional tasks, including downloadable references where available. This is an auxiliary deliverable assessment, not a personal memory or routing grade. Reading metadata is not producing or independently grading a deliverable.

The upstream LongMemEval evaluator expects JSONL `question_id` + `hypothesis`. Retain the case manifest, exact source-get and reader error ledger alongside it. For a complete run with zero missing answers, create that inference-only handoff with:
```sh
python3 -c 'import json,sys; r=json.load(open(sys.argv[1]))["rows"]; assert all(not x.get("error") for x in r),"incomplete case: do not drop errors"; print("\n".join(json.dumps({"question_id":x["id"],"hypothesis":x["answer"]},ensure_ascii=False) for x in r))' public.json > hypotheses.jsonl
```
No credentials are auto-read, and this command only formats predictions; it does not grade them.

### What failed, even with the correct original in hand

In the three public questions, the Qwen fixed K10 baseline yielded one semantically correct answer, no grounded citations. In the first E5 build two long-history batches timed out before model generation. After bounding batch work by passage characters, all 550/485/529 turns in the three cases finished indexing. All three then got real CPU inference: one answer correct with two valid supporting sources plus five irrelevant citations, one truncated output, one off-target answer. Report **1/3 minimum evidence coverage** separately from **0/3 if every citation must actually support the answer**; no official grader was run.

An evaluator-only intervention (`tests/eval/public_oracle_diagnostic.py`) addresses whether supplying evidence would cure this weak reader. Same first three strict failures; production Top3 vs. three officially annotated source turns and their immediate neighbors obtained using actual source-get. Same model/input-record cap/1,000 chars per record/decoding/120 output tokens; the label, canonical answer, and arm name never enter the model input. Both arms scored 1/3 semantically correct and 0/3 grounded. For the commute it preferred an assistant’s mistaken paraphrase (one hour) over the user’s original 45 minutes. In a distinct, blind GPT-6.2 Astra reader-only trial on the same non-oracle Top3 as Qwen, two responses were correct and cited the user’s originals. The third abstained: a mention of Target in an assistant’s example does not say that this coupon was redeemed there. This is exactly why a matching word or a known reference ID is not an end-to-end answer. See [raw diagnostic measures](results/public-lme-oracle-k3.json) and [independent reader responses](results/public-lme-astra-blind-k3.json).

### Using an explicitly authorized stronger model later

Both drivers accept only an explicitly supplied **loopback**, OpenAI-compatible endpoint, with `/v1/models` and `/v1/chat/completions` (streaming/tool calls required for the native driver). They do not read provider keys, discover endpoints, or contact a paid account. Start your own model server yourself; if it forwards to a commercial provider, authorize its credentials/budget outside this test. **Synthetic/public fixtures only.** To test a stronger deployment:
```sh
# Bound native user entry. At most four synthetic cases and eight provider requests/case.
python3 tests/eval/native_real.py --host "$H" --stock "$STOCK" --extension "$E" \
  --role example/roles/sa-router.json --endpoint http://127.0.0.1:8000 --model MY_MODEL \
  --deadline 65 --max-output-tokens 120 --cases 4 --output native-strong.json
# Blind reader ONLY: numeric gates over the whole independent 78-question packet.
python3 tests/eval/real_reader.py --packets verified-365.jsonl --prefix 78 --tail 0 \
  --endpoint http://127.0.0.1:8000 --model MY_MODEL --output reader-365.json
```
These two trials address different questions. A four-case native delivery test does **not** certify a full 78-case long-running native deployment; a 78-question reader test does not exercise native tool selection. For comparable old/new runs pin binary, role, model deployment/quantization, context, allowed scopes/tools, case IDs and decoding/deadline. A slow/model-heavy endpoint may require an explicitly larger native deadline or token cap; report that as a different pair (not a rerun to overwrite failures). Inspect both correlated published `visible.evidence_refs` and the actually opened sources in the ordered native request traces. Independently score semantic fidelity, provenance, outdated facts, unsupported responses and abstentions. If a provider does not implement the required generation parameters/protocol, record it as an adapter error. For official LongMemEval grading, follow the upstream pinned grader's separate setup and explicitly authorize it separately; this runner never starts it.

### Annual fixed-reader comparison (365-day synthetic records)

| Qwen2.5-0.5B CPU; same first 12 positives + last 4 negatives | Correct and grounded, /12 | Safe abstention, /4 | Invalid output, /16 | Sequential reader wall time |
|---|---:|---:|---:|---:|
| Lexical, original question | 2 | 0 | 6 | 133 s |
| Hybrid, original question | 1 | 0 | 5 | 207 s |
| Hybrid with independently generated query variants | 1 | 0 | 9 | 236 s |

Independent grading and all predictions are under `docs/validation/results/frozen-mix-qwen-*`; [actual tokens, source counts, input fingerprints](results/qwen-blind-budget-summary.json) are retained. Identical maximum evidence/token budgets do **not** imply equal actual input length. The recommended arm supplied 12,359 input tokens in total, versus 6,643 for lexical. Extra candidates helped a separately evaluated stronger blind reader, but not this weak model's end-to-end answer formatting or evidence use. On the separate four-case native MiniCore smoke, both verified bound Router installations returned zero correlated durable answers before the 65 s cap (zero completed native tool rounds); no fake answer was substituted for timeout. A no-key, operator-supplied loopback endpoint also reached a real local inference server in a 3 s transport check; that was not scored as QA.
