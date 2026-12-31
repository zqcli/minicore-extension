"""Extract only manifest-selected public rows. Never commit the rows; do not pass their
serialized scenario/metadata to an agent. Use gaia_actual_run.py in a second process
so the parquet reader and official world do not share a memory peak.
"""
import argparse
import gzip
import json
from pathlib import Path
import tempfile
import urllib.request

import pyarrow.parquet as pq


def extract(out):
    out.mkdir(mode=0o700,parents=True,exist_ok=True)
    manifest=json.loads(Path(__file__).with_name("manifest.json").read_text())
    for language, entry, column, expected in zip(("en","zh"),manifest["public_catalog"]["cases"],
            ("data","scenario"),("scenario_universe_25_vetd7u","scenario_universe_21_2m6akl")):
        repo,rev,name,position=entry
        assert position==0
        # One previously frozen public shard per language; the 267 MB need not coexist.
        with tempfile.TemporaryFile() as local, urllib.request.urlopen(f"https://huggingface.co/datasets/{repo}/resolve/{rev}/{name}",timeout=120) as source:
            while block:=source.read(1024*1024):
                local.write(block)
                if local.tell()>180*1024*1024:raise ValueError("unexpected shard size")
            row=next(pq.ParquetFile(local).iter_batches(batch_size=1,columns=["scenario_id",column],use_threads=False)).to_pylist()[0]
        assert row["scenario_id"]==expected
        data=row[column]
        with gzip.open(out/f"sa-are-{language}-row0.json.gz","wb") as dest:
            dest.write(data.encode() if isinstance(data,str) else data)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("private_rows_dir",type=Path)
    extract(p.parse_args().private_rows_dir)
