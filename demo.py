"""Real packaged HTTP demo with synthetic labels, injected outage, restart, and analyst review."""
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib import request,error
ROOT=Path(__file__).resolve().parent
JAR=ROOT/'target'/'risk-event-lab-0.1.0.jar'
FIXTURES=json.loads((ROOT/'fixtures'/'labelled-events.json').read_text())
def start(db):
    with socket.socket() as s: s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
    p=subprocess.Popen(['java','-jar',str(JAR),f'--server.port={port}',f'--spring.datasource.url=jdbc:h2:file:{db}'],
      stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    for _ in range(200):
        if p.poll() is not None: raise RuntimeError(p.stdout.read())
        try:
            with request.urlopen(f'http://127.0.0.1:{port}/api/health',timeout=.5) as r:
                if json.load(r)['status']=='UP':return p,port
        except (OSError,error.URLError):time.sleep(.1)
    p.terminate();p.wait();raise RuntimeError(p.stdout.read())
def stop(p):p.terminate();p.wait(timeout=15);p.stdout.close()
def call(port,path,method='GET',body=None,expect=200):
    req=request.Request(f'http://127.0.0.1:{port}/api/{path}',method=method,data=json.dumps(body).encode() if body is not None else None,headers={'Content-Type':'application/json'})
    try:
        with request.urlopen(req,timeout=10) as r: status,data=r.status,json.load(r)
    except error.HTTPError as r:status,data=r.code,json.load(r)
    if status!=expect:raise AssertionError(f'{method} {path}: expected {expect}, got {status}: {data}')
    print(f'{method} {path} -> {status} {json.dumps(data,separators=(",",":"))}')
    return data
def event_payload(f):return {k:v for k,v in f.items() if k!='label'}
if __name__=='__main__':
    if not JAR.exists():raise SystemExit('Build first: mvn clean package')
    with tempfile.TemporaryDirectory() as tmp:
        db=str(Path(tmp)/'risk')
        p,port=start(db)
        try:
            f=event_payload(FIXTURES[0])
            call(port,'events','POST',f,201);assert call(port,'events','POST',f)['duplicate']
            call(port,'worker/drain','POST')
            assert not call(port,'events/a3/score')['flagged']
            for x in FIXTURES[1:]:call(port,'events','POST',event_payload(x),201)
            call(port,'worker/drain?simulateFailure=true','POST',expect=503)
            assert call(port,'metrics')['pending']==7
            assert not call(port,'events/a3/score')['flagged']
        finally:stop(p)
        print('PROCESS RESTART — same temporary file database')
        p,port=start(db)
        try:
            assert call(port,'metrics')['pending']==7
            assert call(port,'worker/drain','POST')['processed']==7
            counts={'TP':0,'FP':0,'FN':0,'TN':0}
            for f in FIXTURES:
                predicted=call(port,f'events/{f["eventId"]}/score')['flagged']
                counts['TP' if predicted and f['label'] else 'FP' if predicted else 'FN' if f['label'] else 'TN']+=1
            precision=counts['TP']/(counts['TP']+counts['FP'])
            recall=counts['TP']/(counts['TP']+counts['FN'])
            print(f'SYNTHETIC EVALUATION {counts} precision={precision:.2f} recall={recall:.2f}')
            assert counts=={'TP':1,'FP':1,'FN':1,'TN':5}
            current=call(port,'events/a3/score')
            review={'expectedRevision':current['revision'],'decision':'DISMISS','note':'Synthetic example: awaiting additional evidence.'}
            call(port,'cases/a3/review','POST',review)
            call(port,'events','POST',{'eventId':'a0','accountId':'demo-a','occurredAt':'2026-01-01T12:00:00Z','credits':1},201)
            call(port,'worker/drain','POST')
            reopened=call(port,'events/a3/score')
            assert reopened['reviewState']=='NEEDS_REVIEW' and reopened['revision']==current['revision']+1
            call(port,'cases/a3/review','POST',review,409)
            call(port,'cases/a3/review','POST',{'expectedRevision':reopened['revision'],'decision':'CONFIRM','note':'Synthetic example: reviewed revised evidence.'})
            assert len(call(port,'cases/a3/audit'))==2
            assert call(port,'worker/drain','POST')['processed']==0
        finally:stop(p)
    print('PASS — idempotency, outage rollback, restart, late-event recomputation, measured fixture evaluation and review reopening')
