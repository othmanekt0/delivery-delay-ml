import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse
from kafka import KafkaConsumer
import pipeline as p
from replay import replay, emit

jobs = {}
tasks = queue.Queue()
def run():
    sp = p.session()
    while True:
        uid, name = tasks.get()
        jobs[uid] = {"status":"running"}
        try:
            if name == "stream":
                consume(sp)
            elif name == "replay":
                replay()
            else:
                {"historical":p.historical,"train":p.train,"publish":p.publish}[name](sp)
            jobs[uid] = {"status":"ok"}
        except Exception as exc:
            import traceback
            traceback.print_exc()
            jobs[uid] = {"status":"failed","error":str(exc)[-1200:]}

def consume(sp):
    consumer = KafkaConsumer("orders", bootstrap_servers="kafka:9092",group_id="gold-orders",
        auto_offset_reset="earliest",enable_auto_commit=False,max_poll_interval_ms=900000)
    # Replay appends a unique end marker. Repeat a failed microbatch before committing.
    marker=uuid.uuid4().hex
    producer=threading.Thread(target=emit,args=(marker,),daemon=True)
    producer.start()
    end=time.monotonic()+600
    try:
        while time.monotonic()<end:
            data=consumer.poll(timeout_ms=1500,max_records=120)
            records=[r for chunk in data.values() for r in chunk]
            if not records:
                continue
            events=[]; done=False
            for r in records:
                value=r.value.decode()
                item=json.loads(value)
                if "marker" in item:
                    done |= item["marker"]==marker
                else:
                    events.append((r.partition,r.offset,value,r.timestamp/1000))
            if events:
                p.ingest(sp,events)
            consumer.commit()
            if done:
                return
        raise TimeoutError("Marqueur de fin absent du flux")
    finally:
        consumer.close()

class API(BaseHTTPRequestHandler):
    def send(self, data, mime="application/json",status=200):
        body = data.encode("utf8")
        self.send_response(status)
        self.send_header("Content-Type",mime+"; charset=utf-8")
        self.send_header("Content-Length",str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_POST(self):
        name=self.path.removeprefix("/jobs/")
        if name not in ("historical","train","publish","replay","stream"):
            return self.send("{}",status=404)
        uid=uuid.uuid4().hex
        jobs[uid]={"status":"queued"}
        tasks.put((uid,name))
        self.send(json.dumps({"id":uid}),status=202)
    def do_GET(self):
        path=urlparse(self.path).path
        if path.startswith("/jobs/"):
            return self.send(json.dumps(jobs.get(path.split("/")[-1],{"status":"unknown"})))
        if path=="/metrics":
            stats=json.loads((p.ROOT/"monitor.json").read_text()) if (p.ROOT/"monitor.json").exists() else {}
            return self.send("".join(f"olist_{k} {v}\n" for k,v in stats.items()),"text/plain")
        if path in ("/dashboard.json","/evaluation.json"):
            file=p.ROOT/path[1:]
            return self.send(file.read_text(encoding="utf8") if file.exists() else "{}")
        if path=="/":
            return self.send(Path("dashboard.html").read_text(encoding="utf8"),"text/html")
        self.send("{}",status=404)

if __name__=="__main__":
    p.ROOT.mkdir(exist_ok=True)
    threading.Thread(target=run,daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0",8090),API).serve_forever()


