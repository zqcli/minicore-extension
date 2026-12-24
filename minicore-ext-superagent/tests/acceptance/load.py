#!/usr/bin/env python3
"""Black-box acceptance via real extension process. Host RPC answers are scripted."""
import argparse, concurrent.futures, json, os, platform, random, sqlite3, statistics, subprocess, sys, tempfile, threading, time
from collections import Counter, defaultdict
from pathlib import Path

def pct(values,p):
    if not values: return None
    s=sorted(values)
    return round(s[int((len(s)-1)*p)],3)
class Wire:
    def __init__(self,cmd, cwd, handler):
        self.p=subprocess.Popen(cmd,cwd=cwd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=None,text=True,encoding='utf-8',bufsize=1)
        self.pending={};self.lock=threading.Lock();self.seq=0;self.handle=handler
        self.reader=threading.Thread(target=self.read,daemon=True);self.reader.start()
    def send(self,m):
        with self.lock:
            self.p.stdin.write(json.dumps(dict(jsonrpc='2.0',**m),ensure_ascii=False)+'\n');self.p.stdin.flush()
    def read(self):
        try:
            for line in self.p.stdout:
                m=json.loads(line)
                if 'method' in m:
                    if 'id' in m:
                        r=self.handle(m)
                        if r is not None:self.send(dict(id=m['id'],**r))
                else:
                    f=self.pending.pop(m['id']);f.set_result(m)
        finally:
            for f in list(self.pending.values()):
                if not f.done(): f.set_exception(EOFError('process exited'))
    def ask(self,method,params):
        f=concurrent.futures.Future()
        with self.lock:
            self.seq+=1;s=self.seq;self.pending[s]=f
        self.send(dict(id=s,method=method,params=params));return f.result(timeout=40)
    def stop(self):
        self.send(dict(method='ext.shutdown',params={}))
        self.p.stdin.close();self.p.wait(timeout=8)
    def kill(self):
        self.p.kill();self.p.wait(timeout=8)
TOPICS=['仓库升级','物业账单','菜谱','远程岗位','零件采购','海边行程','学生作业','MES产线','宠物看护','科研读书','工位搬迁','滑雪计划']
def prompt_for(i):
    # A shared noun and similar neighbouring titles intentionally do not identify a task.
    n=i%len(TOPICS)
    return TOPICS[n]+' / 第二版 / '+str(i//len(TOPICS)).zfill(5)
def report_for(i,a):
    return f'{prompt_for(i)} | assignment:{a} | 完成核对，证据 fixture:{i}'
