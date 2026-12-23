"""Official KPX 5-minute nationwide CSV. Raw bytes are kept with their source SHA."""
from pathlib import Path
import csv,datetime as dt,hashlib,io,json,math,time,requests
from app.db import insert,select
DATA=Path("/srv/data"); KST=dt.timezone(dt.timedelta(hours=9))
KPX="https://openapi.kpx.or.kr"
HEADER=["기준일시","공급능력(MW)","현재수요(MW)","최대예측수요(MW)","공급예비력(MW)","공급예비율(%)","운영예비력(MW)","운영예비율(%)"]
FIELDS=["supply_mw","demand_mw","kpx_max_forecast_mw","supply_reserve_mw","supply_reserve_pct","operating_reserve_mw","operating_reserve_pct"]
def normalise(path):
    raw=Path(path).read_bytes()
    try:text=raw.decode("cp949")
    except UnicodeDecodeError:text=raw.decode("utf-8-sig")
    reader=csv.reader(io.StringIO(text))
    head=[s.strip().lstrip("\ufeff") for s in next(reader)]
    if head!=HEADER:raise ValueError("Unexpected source CSV header")
    unique={};duplicate=0;source_count=0
    for row in reader:
        if not row or not any(x.strip() for x in row):continue
        source_count+=1
        if len(row)!=8:raise ValueError("Invalid row column count")
        stamp=dt.datetime.strptime(row[0].strip(),"%Y%m%d%H%M%S")
        if stamp.minute%5 or stamp.second:raise ValueError("Unexpected cadence")
        numbers=tuple(float(x.strip().replace(",","")) for x in row[1:])
        if not all(math.isfinite(x) for x in numbers) or numbers[0]<=0 or numbers[1]<=0:raise ValueError("Invalid source measurement")
        if stamp in unique:
            if unique[stamp]!=numbers:raise ValueError("Conflicting source duplicate")
            duplicate+=1
        else:unique[stamp]=numbers
    if not unique:raise ValueError("Empty CSV")
    version=int(time.time()*1000)
    ordered=sorted(unique)
    records=[dict(ts=t.strftime("%Y-%m-%d %H:%M:%S"),**dict(zip(FIELDS,unique[t])),source="archive",version=version) for t in ordered]
    expected=int((ordered[-1]-ordered[0]).total_seconds()/300)+1
    report={"source":"KPX official 5-minute nationwide CSV","sha256":hashlib.sha256(raw).hexdigest(),
            "source_rows":source_count,"unique_rows":len(records),"duplicate_rows":duplicate,"missing_intervals":expected-len(records),
            "expected_intervals":expected,"start":records[0]["ts"],"end":records[-1]["ts"],"version":version}
    return records,report
def load(path):
    rows,report=normalise(path)
    for i in range(0,len(rows),10000):insert("energy.readings",rows[i:i+10000])
    count=select("SELECT count() n FROM energy.readings FINAL WHERE version={v:UInt64} AND ts>=toDateTime({start:String},'Asia/Seoul') AND ts<=toDateTime({end:String},'Asia/Seoul')",
                 {"param_v":str(report["version"]),"param_start":report["start"],"param_end":report["end"]})[0]["n"]
    if int(count)!=len(rows):raise ValueError("Loaded partition count mismatch")
    insert("energy.ingestions",[{"version":report["version"],"observed_at":dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),"summary":json.dumps(report)}])
    output=DATA/"processed"/"archive.jsonl";output.parent.mkdir(parents=True,exist_ok=True)
    with output.open("w",encoding="utf-8") as fp:
        for row in rows:fp.write(json.dumps(row,separators=(",",":"))+"\n")
    print(json.dumps(report,ensure_ascii=False),flush=True)
    return rows,report
def download(start,end):
    # Use the provider's documented public CSV retrieval form, not a private API.
    form={"startDate":start,"endDate":end}
    try:
        with requests.Session() as s:
            s.get(KPX+"/sukub.do",timeout=25).raise_for_status()
            s.post(KPX+"/sukub.do",data=dict(form,pageIndex=1,searchUseYn="Y"),timeout=45).raise_for_status()
            r=s.post(KPX+"/downloadSukubCSV.do",data=form,timeout=90);r.raise_for_status()
    except requests.RequestException:raise RuntimeError("KPX archive download failed") from None
    if "csv" not in r.headers.get("Content-Type","").lower() or len(r.content)<100:raise ValueError("Not a CSV")
    sha=hashlib.sha256(r.content).hexdigest()
    folder=DATA/"raw";folder.mkdir(parents=True,exist_ok=True)
    path=folder/(f"kpx-{start}--{end}-{sha[:12]}.csv")
    if not path.exists():path.write_bytes(r.content)
    return path
if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser();p.add_argument("--file");p.add_argument("--start");p.add_argument("--end")
    a=p.parse_args();load(Path(a.file) if a.file else download(a.start,a.end))