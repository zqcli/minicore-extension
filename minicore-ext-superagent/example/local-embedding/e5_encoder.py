"""Local CPU JSONL encoder for intfloat/multilingual-e5-small. No downloads or sockets."""

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer

DIM = 384


class Encoder:
    def __init__(self, folder: Path, threads: int):
        self.tokenizer = Tokenizer.from_file(str(folder / "tokenizer.json"))
        self.tokenizer.enable_truncation(max_length=512)
        self.tokenizer.enable_padding(pad_id=self.tokenizer.token_to_id("<pad>"), pad_token="<pad>")
        options = ort.SessionOptions()
        options.intra_op_num_threads = threads
        options.inter_op_num_threads = 1
        self.session = ort.InferenceSession(
            str(folder / "e5.onnx"), sess_options=options, providers=["CPUExecutionProvider"]
        )
        self.needs_segments = any(v.name == "token_type_ids" for v in self.session.get_inputs())

    def encode(self, kind: str, texts: list[str]):
        if (kind not in ("query", "passage") or not isinstance(texts, list)
                or not 1 <= len(texts) <= 64
                or not all(isinstance(t, str) and 0 < len(t) <= 65536 for t in texts)):
            raise ValueError("invalid embedding request")
        result = []
        for i in range(0, len(texts), 8):
            # Prefix both Chinese and English; use the graph's last hidden states, not CLS alone.
            batch = self.tokenizer.encode_batch([f"{kind}: {t}" for t in texts[i:i+8]])
            ids = np.asarray([r.ids for r in batch], dtype=np.int64)
            mask = np.asarray([r.attention_mask for r in batch], dtype=np.int64)
            inputs = {"input_ids": ids, "attention_mask": mask}
            if self.needs_segments:
                inputs["token_type_ids"] = np.zeros_like(ids)
            states = self.session.run(None, inputs)[0]
            vectors = ((states * mask[:, :, None].astype(np.float32)).sum(axis=1)
                       / mask.sum(axis=1, keepdims=True)).astype(np.float32)
            if vectors.shape != (len(batch), DIM):
                raise ValueError("unexpected model output shape")
            norms = np.linalg.norm(vectors, axis=1, keepdims=True)
            if not np.isfinite(norms).all() or (norms == 0).any():
                raise ValueError("invalid model output")
            result.extend((vectors / norms).tolist())
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_dir", type=Path)
    parser.add_argument("--threads", type=int, default=2, choices=range(1, 9))
    parser.add_argument("--once", action="store_true", help="Answer one request, then exit")
    args = parser.parse_args()
    if not args.model_dir.is_absolute():
        parser.error("model_dir must be an absolute local directory")
    encoder = Encoder(args.model_dir, args.threads)
    for line in sys.stdin.buffer:
        try:
            if len(line) > 1048576:
                raise ValueError("request too large")
            request = json.loads(line)
            response = {"vectors": encoder.encode(request["kind"], request["texts"])}
        except (ValueError, KeyError, TypeError):
            response = {"error": "invalid embedding request"}
        # stdout is exclusively protocol data. Never log source text.
        print(json.dumps(response, separators=(",", ":"), allow_nan=False), flush=True)
        if args.once:
            break


if __name__ == "__main__":
    main()
