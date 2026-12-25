"""Interactive local SSH monitor for Windows. The password goes only to ssh.exe."""
import json
import os
from multiprocessing.connection import Listener
from pathlib import Path
import shlex
import subprocess
import sys
import time

PIPE = r"\\.\pipe\HeteroEval-LAB02-Sensors"
ROOT = Path(__file__).resolve().parents[1]


def main():
    if os.name != "nt":
        sys.exit("Windows OpenSSH required")
    host = os.environ["HETERO_LAB02_HOST"]
    port = os.getenv("HETERO_LAB02_PORT","22")
    user = os.environ["HETERO_LAB02_USER"]
    script = (ROOT/"app"/"perf_collect.py").read_text(encoding="utf8")
    known = ROOT/"data"/"lab02.known_hosts"
    args = ["ssh","-T","-o","StrictHostKeyChecking=yes","-o","ConnectTimeout=10",
            "-o","ServerAliveInterval=15","-o","ServerAliveCountMax=3",
            "-o","ClearAllForwardings=yes","-o","NumberOfPasswordPrompts=1"]
    if known.exists():
        args.extend(["-o","UserKnownHostsFile="+known.as_posix()])
    args.extend(["-p",port,user+"@"+host,"python3 -u -c "+shlex.quote(script)])
    with subprocess.Popen(args,stdin=subprocess.PIPE,stdout=subprocess.PIPE) as proc:
        def read():
            before=time.time()
            proc.stdin.write(b"sample\n")
            proc.stdin.flush()
            line=proc.stdout.readline()
            if not line:
                sys.exit("SSH monitor disconnected")
            batch=json.loads(line)
            now=time.time()
            batch.update(received=now,skew_ms=round(1000*(batch["at"]-(before+now)/2)),
                         round_trip_ms=round((now-before)*1000))
            return batch

        try:
            check=read()
            print("LAB02 GPU count:",len(check["cards"]), "replicas:",check["services"],flush=True)
            print("Read-only monitor ready. Leave this terminal open. Ctrl+C to exit.",flush=True)
            with Listener(PIPE,family="AF_PIPE") as listener:
                while True:
                    with listener.accept() as connection:
                        if time.time()-check["received"]>.3:
                            check=read()
                        try:
                            connection.send_bytes(json.dumps(check).encode())
                        except (BrokenPipeError,EOFError):
                            continue
        finally:
            proc.stdin.close()
            proc.terminate()


if __name__=="__main__":
    main()
