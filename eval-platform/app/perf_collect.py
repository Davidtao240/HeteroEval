"""Read-only collector executed over stdin on LAB02. Nothing is installed."""
import concurrent.futures
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

FIELDS = "index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu,utilization.memory,temperature.gpu,power.draw,clocks.sm,clocks.mem"
KEYS = "index uuid name total used free util mem_util temp watts sm_clock mem_clock".split()


def sample_cards():
    import csv
    text = subprocess.check_output(["nvidia-smi", "--query-gpu="+FIELDS,
                                    "--format=csv,noheader,nounits"],text=True,timeout=4)
    cards=[]
    for values in csv.reader(text.splitlines(),skipinitialspace=True):
        card=dict(zip(KEYS,values))
        for k in KEYS[3:]:
            try:
                card[k]=float(card[k])
            except ValueError:
                card[k]=None
        card["index"]=int(card["index"])
        cards.append(card)
    return cards


def slots(port):
    result={"port":port}
    try:
        req=urllib.request.Request("http://127.0.0.1:%d/slots"%port)
        key=Path.home()/".config"/"heteroai"/"lab02.key"
        if key.is_file():
            req.add_unredirected_header("Authorization","Bearer "+key.read_text().strip())
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
                req,timeout=.4) as resp:
            rows=json.load(resp)
        if isinstance(rows,list) and rows and all(type(r.get("is_processing")) is bool for r in rows):
            result.update(active=sum(r["is_processing"] for r in rows),total=len(rows))
    except Exception as error:
        result["unavailable"]=getattr(error,"code",type(error).__name__)
    return result


def main():
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        for line in sys.stdin:
            if line.strip()!="sample":
                break
            tasks=[pool.submit(slots,port) for port in (18120,18121)]
            batch=dict(at=time.time(),cards=sample_cards(),services=[t.result() for t in tasks])
            print(json.dumps(batch),flush=True)


if __name__=="__main__":
    main()
