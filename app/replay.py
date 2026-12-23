"""Send real historical observations through Kafka; controlled duplicate, reorder and late replay."""
import os,datetime as dt,json,time
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient,NewTopic
from app.db import select,insert
from app.source import KST
RUN=os.environ["ENERGY_RUN"];TOPIC=os.environ["ENERGY_TOPIC"];BOOTSTRAP=os.getenv("KAFKA_BOOTSTRAP","kafka:9092")
def produce():
    rows=select("SELECT toString(ts) ts,demand_mw,operating_reserve_mw FROM energy.readings FINAL WHERE ts>='2026-12-16 00:00:00' AND ts<'2026-12-23 00:00:00' ORDER BY ts")
    if not rows:raise ValueError("Replay date range empty")
    source=[{"event_ms":int(dt.datetime.fromisoformat(r["ts"]).replace(tzinfo=KST).timestamp()*1000),"demand_mw":r["demand_mw"],"operating_reserve_mw":r["operating_reserve_mw"]} for r in rows]
    events=list(source);events[10],events[11]=events[11],events[10];events.insert(20,events[19]);events.insert(100,events[99])
    events.append(source[0]) # intentionally late duplicate, after watermark closes the first hour
    admin=AdminClient({"bootstrap.servers":BOOTSTRAP});admin.create_topics([NewTopic(TOPIC,num_partitions=1,replication_factor=1)])[TOPIC].result(25)
    p=Producer({"bootstrap.servers":BOOTSTRAP,"enable.idempotence":True,"acks":"all","linger.ms":5})
    errors=[]
    def delivered(err,msg):
        if err:errors.append(str(err))
    for e in events:p.produce(TOPIC,key=str(e["event_ms"]),value=json.dumps(e,separators=(",",":")),on_delivery=delivered);p.poll(0)
    if p.flush(30) or errors:raise RuntimeError("Kafka delivery failed")
    print(json.dumps({"topic":TOPIC,"source_rows":len(source),"messages":len(events),"duplicate_in_window":2,"reordered_pair":1,"late_duplicate":1}),flush=True)
def verify():
    expected=select("""SELECT toString(toStartOfHour(ts)) hour,count() samples,avg(demand_mw) avg_mw,min(demand_mw) min_mw,
       max(demand_mw) max_mw,min(operating_reserve_mw) min_operating_reserve_mw,countIf(operating_reserve_mw<5000) alerts
       FROM energy.readings FINAL WHERE ts>='2026-12-16 00:00:00' AND ts<'2026-12-23 00:00:00' GROUP BY hour ORDER BY hour""")
    actual=select("SELECT toString(hour) hour,samples,avg_mw,min_mw,max_mw,min_operating_reserve_mw,alerts FROM energy.stream_hour FINAL WHERE run_id={r:String} ORDER BY hour",{"param_r":RUN})
    late=select("SELECT count() n FROM energy.stream_late FINAL WHERE run_id={r:String}",{"param_r":RUN})[0]["n"]
    if len(expected)!=len(actual):raise ValueError("Hour count mismatch")
    for a,b in zip(expected,actual):
        if a["hour"]!=b["hour"] or int(a["samples"])!=int(b["samples"]) or int(a["alerts"])!=int(b["alerts"]):raise ValueError("Stream count mismatch")
        for k in ["avg_mw","min_mw","max_mw","min_operating_reserve_mw"]:
            if abs(float(a[k])-float(b[k]))>1e-6:raise ValueError("Stream measure mismatch")
    if int(late)!=1:raise ValueError("Expected one intentionally late event")
    report={"run_id":RUN,"period":"2026-12-16 through 2026-12-22 KST","unique_observations":sum(int(r["samples"]) for r in actual),
        "hours":len(actual),"in_window_duplicate_events":2,"out_of_order_pair":1,"late_events":int(late),"mismatches":0,
        "alert_rule":"operating reserve <5000 MW illustrative, not official grid emergency threshold"}
    insert("energy.stream_runs",[{"run_id":RUN,"created_at":dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),"summary":json.dumps(report)}])
    from pathlib import Path
    Path("/srv/evidence/stream-2026-12-23.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps(report),flush=True)
if __name__=="__main__":
    import sys
    (produce if sys.argv[1]=="produce" else verify)()