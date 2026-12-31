# Optional local multilingual recall

Default recall needs only SQLite FTS. This **opt-in CPU encoder** adds candidates for cross-language or paraphrased questions. A match is not an answer, approval, or evidence of the current fact. The extension still checks access, scope, revisions and the original source. No remote model, API key, persistent HTTP service, or vector database is needed.

## Reproduce the Linux CPU example

Use private, local directories controlled by the operator. Python 3.12, CPU ONNX Runtime and the pinned AVX512-VNNI export were tested on one Linux x86-64 VM; ARM, Windows, other CPUs, and Intel NPU are not established by that test. Use a compatible build/CPU and validate it separately rather than blindly swapping models.

1. On a connected setup machine, prepare the runtime. The two weight/tokenizer files are **not** shipped with the plugin. The selected [model](https://huggingface.co/intfloat/multilingual-e5-small) is MIT-licensed; retain the upstream license and notices if redistributing. Use the exact [upstream revision and ONNX files](https://huggingface.co/intfloat/multilingual-e5-small/tree/614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx).

   ```sh
   python3.12 -m venv /absolute/private/e5/venv
   /absolute/private/e5/venv/bin/python -m pip install -r /absolute/src/example/local-embedding/requirements.txt
   mkdir -p /absolute/private/e5/model
   cd /absolute/private/e5/model
   base=https://huggingface.co/intfloat/multilingual-e5-small/resolve/614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx
   curl -fL "$base/model_qint8_avx512_vnni.onnx" -o e5.onnx
   curl -fL "$base/tokenizer.json" -o tokenizer.json
   printf '%s\n' \
     'dd476dd0c2514e9b9be83aeb3853fac0763e0bdf4a71645407587d77c48a2d88  e5.onnx' \
     '0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39  tokenizer.json' | sha256sum -c -
   ```

   For a disconnected host: on a machine matching its OS/architecture/Python version, download **all** wheels (including transitive dependencies) with `python -m pip download --only-binary=:all: -r requirements.txt -d wheelhouse`. Transfer the verified weights/tokenizer, script and wheelhouse, create the venv on the target, then use `venv/bin/python -m pip install --no-index --find-links /absolute/wheelhouse -r requirements.txt`. Do not copy a venv between machines. No dependency installation or model download happens at inference time.

2. Check the adapter directly with two fake inputs. Expect arrays of one and two finite, normalized 384-number vectors respectively. An ordinary process stays open for additional JSON lines; `--once` is for one-request diagnostics only.

   ```sh
   printf '%s\n' '{"kind":"query","texts":["下一次维护什么时候？"]}' \
     '{"kind":"passage","texts":["The next maintenance is on Friday.","设备下月检修。"]}' |
     /absolute/private/e5/venv/bin/python -I -B /absolute/src/example/local-embedding/e5_encoder.py /absolute/private/e5/model
   ```

3. Merge **only** the following field into `extensions.superagent.backend.settings` in your local config. Replace the example scopes with existing, explicitly approved source scopes; don't grant all private data by default. Repository test wrappers referring to temporary directories are not production commands. The child has no inherited shell environment (including API keys); choose an absolute trusted Python binary, script and model directory. Clearing the environment is not an OS sandbox: the operator's selected command must be trusted not to read or transmit unrelated data.

   ```json
   {
     "semantic_recall": {
       "command": "/absolute/private/e5/venv/bin/python",
       "args": ["-I", "-B", "/absolute/src/example/local-embedding/e5_encoder.py", "/absolute/private/e5/model", "--threads", "2"],
       "model_id": "intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx/model_qint8_avx512_vnni.onnx",
       "scopes": ["work:example"]
     }
   }
   ```

   Hybrid search is explicit: pass `search_mode:"hybrid"` with an authorized query/scope, optionally up to two complete query-only translations or reformulations in `query_variants`. The top result budget is unchanged; repeated variants do not accumulate votes. Explicit disallowed scopes are refused before encoding; omitted scope uses only the configured approved scopes. The process receives only the texts to encode; it never opens the ledger. Raw query and passage texts are not logged. Keep the model ID consistent with weights, tokenizer and encoding recipe; use a **different ID** when changing them so vectors aren't mixed.

## Bounds and operational cost

Both Chinese and English queries/passages use literal `query: ` / `passage: ` prefixes. Masked mean pooling followed by L2 normalization produces 384 float32s per input. Inputs are truncated to **512 model tokens, prefixes and special tokens included**. The plugin also bounds the source excerpt; tokens later in a long source can be missed. FTS continues to index its original text.

The pinned model graph is 118,346,824 bytes; tokenizer 17,082,730 bytes. Bare cached vectors for 73,000 sources take ~107 MiB, **plus** SQLite rows/index/WAL and temporary overhead. In a development-only microbenchmark, two CPU threads encoded 6,000 short synthetic passages in 48.07 seconds (~125/sec; a cold session took 3.83 seconds). At that rate 73,000 similar passages would require ~10 minutes of **CPU-path wall time**, a projection, not a measurement or foreground latency guarantee. Real length, hardware, load and background-only admission matter. Reuse the process over batches, don't start Python per record. The first query after a warm ledger restart can still cold-load the encoder. Explicit hybrid IPC reads permit up to 45 s; ordinary chat and lexical transport deadlines remain unchanged. A busy encoder has bounded wait and returns an explicit error rather than reporting a successful empty answer. Indexing is optional; check cold/partial coverage and compare against FTS at a matched candidate budget before relying on it.
