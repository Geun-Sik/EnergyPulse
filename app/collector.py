import datetime as dt,os,time,json,pathlib,subprocess,sys
from app.source import KST,download,load,normalise
from app.db import select
from app.live import current,asos
def day_refresh(day):
    path=download(str(day),str(day));rows,meta=normalise(path)
    if len(rows)<270:raise ValueError("Incomplete daily archive; keep previous data")
    load(path)
    if os.getenv("ASOS_API_KEY"):
        try:asos(day,day)
        except Exception as exc:print('ASOS refresh delayed:',type(exc).__name__,flush=True)
    subprocess.run([sys.executable,"-m","app.train"],check=True)
def main():
    last_day=None;last_daily_attempt=None
    slot_file=pathlib.Path("/srv/data/processed/live-slot.txt")
    try:last_slot=int(slot_file.read_text().strip())
    except (FileNotFoundError,ValueError):last_slot=None
    while True:
        now=dt.datetime.now(KST);day=now.date()-dt.timedelta(days=1)
        if now.hour>=6 and last_day!=day and last_daily_attempt!=int(now.timestamp()//3600):
            last_daily_attempt=int(now.timestamp()//3600)
            try:
                latest=select("select max(ts) ts from energy.readings FINAL where source='archive'")[0]["ts"]
                if str(latest)<str(day)+" 23:55:00":day_refresh(day)
                last_day=day
            except Exception as e:print("Archive refresh failed:",type(e).__name__,flush=True)
        if os.getenv("KPX_API_KEY"):
            slot=int(now.timestamp()//900)
            if slot!=last_slot:
                last_slot=slot;slot_file.parent.mkdir(parents=True,exist_ok=True);slot_file.write_text(str(slot))
                try:
                    current()
                    # Forecast service is optional and only runs when the local model exists.
                    from app.train import predict_current
                    predict_current()
                except Exception as e:print("Live observation failed:",type(e).__name__,flush=True)
        time.sleep(60)
if __name__=="__main__":main()