"""Credentialed public APIs. All keys arrive through environment only."""
import datetime as dt,gzip,json,math,os,pathlib,time,xml.etree.ElementTree as ET
import requests
from app.db import insert,select
from app.source import KST,DATA,FIELDS
POWER="https://apis.data.go.kr/B552115/sukub5mMaxDatetime2/getSukub5mMaxDatetime2"
ASOS="https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList"
STATIONS=[108,133,143,156,159]
def safe_get(url,params):
    try:
        r=requests.get(url,params=params,timeout=(8,35))
        if r.status_code!=200:raise ValueError("Gateway HTTP "+str(r.status_code))
        return r.content
    except requests.RequestException:raise RuntimeError("Gateway connection failed (URL suppressed)") from None
def payload(raw):
    try:d=json.loads(raw)
    except (ValueError,UnicodeError):
        root=ET.fromstring(raw);code=root.findtext(".//resultCode")
        if code not in {"00","0","000","0000"}:raise ValueError("Gateway response not approved/available")
        return [{c.tag:c.text for c in r} for r in root.findall(".//item")],int(root.findtext(".//totalCount") or 0)
    r=d.get("response",d);header=r.get("header",{});body=r.get("body",{})
    if str(header.get("resultCode")) not in {"00","0","000","0000"}:raise ValueError("Gateway response not approved/available")
    items=body.get("items",{});items=items.get("item",[]) if isinstance(items,dict) else items
    if isinstance(items,dict):items=[items]
    return items,int(body.get("totalCount",len(items)))
def current():
    key=os.environ.get("KPX_API_KEY","").strip()
    if not key:raise RuntimeError("KPX_API_KEY missing")
    raw=safe_get(POWER,{"serviceKey":key,"dataType":"xml"})
    rows,_=payload(raw)
    if not rows:raise ValueError("Empty KPX observation")
    version=int(time.time()*1000);out=[]
    source_fields=["suppAbility","currPwrTot","forecastLoad","suppReservePwr","suppReserveRate","operReservePwr","operReserveRate"]
    for r in rows:
        stamp=str(r["baseDatetime"]).strip()
        t=dt.datetime.strptime(stamp,"%Y%m%d%H%M%S") if len(stamp)==14 and stamp.isdigit() else dt.datetime.fromisoformat(stamp)
        if t.tzinfo:t=t.astimezone(KST).replace(tzinfo=None)
        if t.minute%5 or t.second:raise ValueError("KPX cadence changed")
        vals=[float(r[f]) for f in source_fields]
        if not all(math.isfinite(x) for x in vals) or min(vals[:2])<=0:raise ValueError("Invalid KPX live values")
        out.append(dict(ts=t.strftime("%Y-%m-%d %H:%M:%S"),**dict(zip(FIELDS,vals)),source="live",version=version))
    # Archive has precedence for completed past days; only add current-day live snapshots.
    today=dt.datetime.now(KST).strftime("%Y-%m-%d")
    out=[r for r in out if r["ts"].startswith(today)]
    if not out:raise ValueError("KPX live result stale")
    insert("energy.readings",out)
    print(json.dumps({"source":"KPX live GW","records":len(out),"latest":max(r["ts"] for r in out)}),flush=True)
    return out
def number(v,lo,hi):
    try:
        x=float(v);return x if math.isfinite(x) and lo<=x<=hi else None
    except (TypeError,ValueError):return None
def asos(start,end):
    key=os.environ.get("ASOS_API_KEY","").strip()
    if not key:raise RuntimeError("ASOS_API_KEY missing")
    version=int(time.time()*1000);allrows=[]
    for station in STATIONS:
        t=start
        while t<=end:
            through=min(end,(t.replace(day=28)+dt.timedelta(days=4)).replace(day=1)-dt.timedelta(days=1))
            page=1;records=[];expected=None
            while True:
                req={"serviceKey":key,"pageNo":page,"numOfRows":999,"dataType":"JSON","dataCd":"ASOS","dateCd":"HR","startDt":t.strftime("%Y%m%d"),"startHh":"00","endDt":through.strftime("%Y%m%d"),"endHh":"23","stnIds":station}
                raw=safe_get(ASOS,req);items,total=payload(raw)
                if expected is None:expected=total
                if total!=expected or (not items and len(records)<total):raise ValueError("ASOS page mismatch")
                records.extend(items)
                if len(records)>=total:break
                page+=1
            if len(records)!=expected:raise ValueError("ASOS row count mismatch")
            for item in records:
                ts=dt.datetime.fromisoformat(item["tm"])
                if not t<=ts.date()<=through or int(item["stnId"])!=station:raise ValueError("ASOS partition mismatch")
                temp=number(item.get("ta"),-60,60) if str(item.get("taQcflg","")) in {"","0","None"} else None
                humid=number(item.get("hm"),0,100) if str(item.get("hmQcflag","")) in {"","0","None"} else None
                allrows.append({"station":station,"ts":str(ts),"temp_c":temp,"humid_pct":humid,"version":version})
            print("ASOS",station,t,through,len(records),flush=True)
            t=through+dt.timedelta(days=1)
    if not allrows:raise ValueError("No ASOS observations")
    if len({(r["station"],r["ts"]) for r in allrows})!=len(allrows):raise ValueError("Duplicate ASOS station-hour")
    for i in range(0,len(allrows),5000):insert("energy.weather",allrows[i:i+5000])
    print(json.dumps({"station_hours":len(allrows),"stations":STATIONS,"temp_valid":sum(r["temp_c"] is not None for r in allrows),"start":str(start),"end":str(end)}),flush=True)
    return allrows
if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser();p.add_argument("mode",choices=["power","weather"]);p.add_argument("--start");p.add_argument("--end")
    a=p.parse_args();current() if a.mode=="power" else asos(dt.date.fromisoformat(a.start),dt.date.fromisoformat(a.end))