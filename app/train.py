"""One-hour-ahead demand forecasting on real KPX observations.
Chronological train/validation/test; target-time split; features use only origin or earlier."""
from pathlib import Path
import datetime as dt,json,math,time,statistics
import numpy as np
import joblib
from sklearn.ensemble import HistGradientBoostingRegressor
from app.db import select,insert
from app.source import KST
DATA=Path("/srv/data")
DELTA=dt.timedelta(minutes=5);HORIZON=dt.timedelta(hours=1)
TRAIN_END=dt.datetime(2026,11,1);TEST_START=dt.datetime(2026,12,1)
def parse(t):return dt.datetime.fromisoformat(t)
def fetch(days=None):
    where="" if days is None else " where ts>=(select max(ts) from energy.readings FINAL)-INTERVAL 8 DAY"
    readings=select("select toString(ts) ts,demand_mw from energy.readings FINAL"+where+" order by ts")
    series={parse(r["ts"]):float(r["demand_mw"]) for r in readings}
    weather_rows=select("select toString(ts) ts,avg(temp_c) temp,count(temp_c) n from energy.weather FINAL"+where+" group by ts")
    weather={parse(r["ts"]):float(r["temp"]) for r in weather_rows if r["temp"] is not None and int(r["n"])>=3}
    return series,weather
def features(t,series,weather,use_weather):
    target=t+HORIZON; val=lambda x:series.get(x,float("nan"))
    recent=[val(t-DELTA*i) for i in range(12)]
    rolling=float(np.nanmean(recent)) if sum(math.isfinite(x) for x in recent)>=10 else float("nan")
    minute=target.hour*60+target.minute
    x=[val(t),val(t-DELTA),val(t-dt.timedelta(minutes=30)),val(t-HORIZON),
       val(target-dt.timedelta(days=1)),val(target-dt.timedelta(days=7)),rolling,
       val(t)-val(t-HORIZON),math.sin(2*math.pi*minute/1440),math.cos(2*math.pi*minute/1440),
       math.sin(2*math.pi*target.weekday()/7),math.cos(2*math.pi*target.weekday()/7),
       int(target.weekday()>=5),math.sin(2*math.pi*target.timetuple().tm_yday/365.25),
       math.cos(2*math.pi*target.timetuple().tm_yday/365.25)]
    if use_weather:
        # Only observations from previous calendar day: ASOS archive provides through D-1.
        w=weather.get(t.replace(minute=0)-dt.timedelta(hours=24),float("nan"))
        x.extend([w,max(0,18-w) if math.isfinite(w) else w,max(0,w-22) if math.isfinite(w) else w])
    return x
def scores(actual,pred):
    a=np.asarray(actual);p=np.asarray(pred);mask=np.isfinite(a)&np.isfinite(p);a=a[mask];p=p[mask]
    if not len(a):return None
    return {"n":int(len(a)),"mae_mw":round(float(np.mean(np.abs(a-p))),2),"rmse_mw":round(float(np.sqrt(np.mean((a-p)**2))),2),
            "mape_pct":round(float(np.mean(np.abs((a-p)/a))*100),3)}
def train():
    series,weather=fetch();times=sorted(series)
    if len(times)<20000:raise ValueError("Insufficient archive")
    use_weather=len(weather)>1000
    X=[];y=[];origin=[];target=[]
    for t in times:
        future=t+HORIZON
        if future not in series or t<times[0]+dt.timedelta(days=7):continue
        X.append(features(t,series,weather,use_weather));y.append(series[future]);origin.append(t);target.append(future)
    X=np.asarray(X,dtype=np.float64);y=np.asarray(y)
    mask_train=np.array([t<TRAIN_END for t in target])
    mask_val=np.array([TRAIN_END<=t<TEST_START for t in target])
    mask_test=np.array([t>=TEST_START for t in target])
    if not all(m.any() for m in [mask_train,mask_val,mask_test]):raise ValueError("Train/val/test split unavailable")
    model=HistGradientBoostingRegressor(max_iter=140,max_leaf_nodes=31,learning_rate=.08,l2_regularization=.1,random_state=42,early_stopping=False)
    model.fit(X[mask_train],y[mask_train])
    val=model.predict(X[mask_val]);threshold=float(np.quantile(np.abs(y[mask_val]-val),.99))
    version=int(time.time()*1000);rows=[];summary={}
    for phase,mask in [("validation",mask_val),("test",mask_test)]:
        idx=np.where(mask)[0];pred=model.predict(X[mask])
        summary[phase]={"model":scores(y[mask],pred),"persistence":scores(y[mask],X[mask,0]),"previous_day":scores(y[mask],X[mask,4]),
          "start":str(target[idx[0]]),"end":str(target[idx[-1]])}
        for i,p in zip(idx,pred):
            seasonal=float(X[i,4]) if math.isfinite(X[i,4]) else None
            rows.append({"target_ts":str(target[i]),"origin_ts":str(origin[i]),"actual_mw":float(y[i]),"predicted_mw":float(p),
              "persistence_mw":float(X[i,0]),"seasonal_mw":seasonal,"split":phase,"anomaly":int(abs(y[i]-p)>threshold),"version":version})
    latest=times[-1];future=latest+HORIZON;x=features(latest,series,weather,use_weather);p=float(model.predict(np.array([x]))[0])
    future_row={"target_ts":str(future),"origin_ts":str(latest),"actual_mw":None,"predicted_mw":p,"persistence_mw":series[latest],
      "seasonal_mw":x[4] if math.isfinite(x[4]) else None,"split":"future","anomaly":0,"version":version}
    rows.append(future_row)
    for i in range(0,len(rows),5000):insert("energy.forecasts",rows[i:i+5000])
    n=int(select("select count() n from energy.forecasts FINAL where version={v:UInt64}",{"param_v":str(version)})[0]["n"])
    if n!=len(rows):raise ValueError("Forecast publish mismatch")
    report={"model":"HistGradientBoostingRegressor","horizon_minutes":60,"version":version,"train_rows":int(mask_train.sum()),
        "train_target_end_exclusive":str(TRAIN_END),"test_start":str(TEST_START),"weather_enabled":use_weather,"weather_hourly_rows":len(weather),
        "weather_feature":"ASOS multi-station temperature lagged 24h" if use_weather else "Not available; demand lags and calendar only",
        "archive_start":str(times[0]),"archive_end":str(times[-1]),"anomaly_threshold_mw":round(threshold,2),
        "test_anomalies":sum(r["anomaly"] for r in rows if r["split"]=="test"),"scores":summary,"latest_forecast":future_row}
    insert("energy.model_runs",[{"version":version,"created_at":dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),"summary":json.dumps(report)}])
    Path("/srv/evidence/forecast-2026-12-23.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    model_dir=DATA/"processed";model_dir.mkdir(parents=True,exist_ok=True)
    tmp=model_dir/"demand-model.tmp"
    joblib.dump({"model":model,"version":version,"weather_enabled":use_weather},tmp)
    tmp.replace(model_dir/"demand-model.joblib")
    print(json.dumps(report,ensure_ascii=False),flush=True)
def predict_current():
    path=DATA/"processed"/"demand-model.joblib"
    if not path.exists():return
    model=joblib.load(path)
    series,weather=fetch(days=8);latest=max(series)
    # Refuse a forecast without recent actual context; never fill the gap with fabricated readings.
    if sum(latest-DELTA*i in series for i in range(12))<4:return
    x=features(latest,series,weather,model["weather_enabled"]);p=float(model["model"].predict(np.array([x]))[0])
    row={"target_ts":str(latest+HORIZON),"origin_ts":str(latest),"actual_mw":None,"predicted_mw":p,"persistence_mw":series[latest],
      "seasonal_mw":x[4] if math.isfinite(x[4]) else None,"split":"future","anomaly":0,"version":model["version"]}
    insert("energy.forecasts",[row])
    print(json.dumps({"origin":row["origin_ts"],"forecast_mw":p}),flush=True)
if __name__=="__main__":train()