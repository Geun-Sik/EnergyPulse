from fastapi import FastAPI,HTTPException,Query
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from app.db import select
from typing import Literal
import json,datetime as dt
app=FastAPI(title="EnergyPulse",version="1.0")
app.add_middleware(GZipMiddleware,minimum_size=1024)
KST=dt.timezone(dt.timedelta(hours=9))
def model():
    a=select("select version,summary from energy.model_runs order by version desc limit 1")
    return (int(a[0]["version"]),json.loads(a[0]["summary"])) if a else (None,None)
@app.get("/api/meta")
def meta():
    a=select("""select count() records,toString(min(ts)) start,toString(max(ts)) end,max(demand_mw) peak,
        min(operating_reserve_mw) min_operating_reserve,dateDiff('minute',min(ts),max(ts))/5+1-count() missing_intervals from energy.readings FINAL""")[0]
    if not int(a["records"]):raise HTTPException(503,"No data")
    latest=select("select toString(ts) ts,supply_mw,demand_mw,kpx_max_forecast_mw,supply_reserve_mw,supply_reserve_pct,operating_reserve_mw,operating_reserve_pct,source from energy.readings FINAL order by ts desc limit 1")[0]
    v,m=model();future=None
    if v:
        f=select("select toString(target_ts) target_ts,toString(origin_ts) origin_ts,predicted_mw from energy.forecasts FINAL where version={v:UInt64} and split='future' order by origin_ts desc limit 1",{"param_v":str(v)})
        if f:future=f[0]
    ing=select("select summary from energy.ingestions order by version desc limit 1")
    stream=select("select summary from energy.stream_runs FINAL order by created_at desc limit 1")
    weather=select("select count() records,uniqExact(station) stations,toString(max(ts)) through from energy.weather FINAL")[0]
    age=(dt.datetime.now(KST)-dt.datetime.fromisoformat(latest["ts"]).replace(tzinfo=KST)).total_seconds()/60
    gw=select("select toString(ts) ts from energy.readings FINAL where source='live' order by ts desc limit 1")
    gw_ts=gw[0]["ts"] if gw else None
    gw_age=(dt.datetime.now(KST)-dt.datetime.fromisoformat(gw_ts).replace(tzinfo=KST)).total_seconds()/60 if gw_ts else None
    return {"coverage":a,"latest":latest,"age_minutes":round(age,1),"live":gw_age is not None and 0<=gw_age<=35,"live_observed_at":gw_ts,
            "model":m,"future":future,"ingestion":json.loads(ing[0]["summary"]) if ing else None,
            "stream":json.loads(stream[0]["summary"]) if stream else None,"weather":weather}
@app.get("/api/series")
def series(days:int=Query(default=7)):
    step={1:5,7:15,30:60,90:180,365:1440}.get(days)
    if not step:raise HTTPException(422,"Unsupported range")
    bucket="toStartOfDay(ts)" if step==1440 else f"toStartOfInterval(ts, INTERVAL {step} MINUTE)"
    rows=select(f"""select toString({bucket}) bucket_ts,avg(demand_mw) demand_mw,avg(supply_mw) supply_mw,
      avg(supply_reserve_mw) supply_reserve_mw,avg(operating_reserve_mw) operating_reserve_mw,avg(operating_reserve_pct) operating_reserve_pct,
      max(demand_mw) peak_mw,count() samples
      from energy.readings FINAL where ts>=(select max(ts) from energy.readings FINAL)-INTERVAL {days} DAY
      group by bucket_ts order by bucket_ts""")
    # The SQL alias ts can shadow the column in GROUP BY; bucket rows are returned in KST.
    return {"days":days,"bucket_minutes":step,"rows":rows}
@app.get("/api/forecast")
def forecast(days:int=Query(default=7)):
    if days not in (1,7,30):raise HTTPException(422,"Unsupported range")
    v,m=model()
    if not v:return {"rows":[]}
    rows=select(f"""select toString(target_ts) ts,actual_mw,predicted_mw,persistence_mw,seasonal_mw,anomaly
      from energy.forecasts FINAL where version={{v:UInt64}} and split='test'
      and target_ts>=(select max(target_ts) from energy.forecasts FINAL where version={{v:UInt64}} and split='test')-INTERVAL {days} DAY
      order by target_ts""",{"param_v":str(v)})
    return {"version":v,"rows":rows}
@app.get("/api/pattern")
def pattern():
    return select("""select toDayOfWeek(ts) day,toHour(ts) hour,avg(demand_mw) demand_mw,count() samples from energy.readings FINAL group by day,hour order by day,hour""")
@app.get("/api/weather")
def weather():
    return select("""select toString(ts) ts,avg(temp_c) temp_c,avg(humid_pct) humid_pct,count(temp_c) stations
      from energy.weather FINAL where ts>=(select max(ts) from energy.weather FINAL)-INTERVAL 7 DAY group by ts order by ts""")
@app.get("/api/stream")
def stream():
    a=select("select run_id,summary from energy.stream_runs FINAL order by created_at desc limit 1")
    if not a:return {"summary":None,"rows":[]}
    r=a[0];rows=select("select toString(hour) ts,samples,avg_mw,min_mw,max_mw,min_operating_reserve_mw,alerts from energy.stream_hour FINAL where run_id={r:String} order by hour",{"param_r":r["run_id"]})
    return {"summary":json.loads(r["summary"]),"rows":rows}
app.mount("/",StaticFiles(directory="/srv/frontend",html=True),name="site")