"use strict";
const $=id=>document.getElementById(id),fmt=(v,d=0)=>v==null?"—":Number(v).toLocaleString("ko-KR",{maximumFractionDigits:d}), m=v=>Number(v),set=(id,val)=>{$(id).textContent=val};
const colors={mint:"#58e3c1",blue:"#77b7ff",gold:"#ffd086",violet:"#baa1fb",red:"#ff718b",muted:"#9eb2c5",grid:"#21394c"};
const store={};let metadata,seriesReq=0,forecastReq=0;
async function api(path){const r=await fetch(path,{cache:"no-store"});if(!r.ok)throw Error("API "+r.status);return r.json()}
const labelTime=ts=>ts?ts.slice(5,16):"—";
function make(tag,cls,text){const el=document.createElement(tag);if(cls)el.className=cls;if(text!=null)el.textContent=text;return el}
function stat(title,value){const el=make("article");el.append(make("label",null,title),make("strong",null,value));return el}
function draw(id,labels,datasets,options={}){
 if(store[id])store[id].destroy();const ctx=$(id).getContext("2d");
 store[id]=new Chart(ctx,{type:"line",data:{labels,datasets},options:{responsive:true,maintainAspectRatio:false,animation:false,normalized:true,interaction:{mode:"index",intersect:false},plugins:{legend:{display:false},tooltip:{titleColor:"#fff",bodyColor:"#fff",backgroundColor:"#142c40",callbacks:{label:c=>c.dataset.label+": "+fmt(c.parsed.y,1)+(options.unit||" MW")}}},scales:{x:{grid:{color:colors.grid},ticks:{color:colors.muted,autoSkip:true,maxTicksLimit:6,maxRotation:0}},y:{grid:{color:colors.grid},ticks:{color:colors.muted,callback:v=>fmt(v)},beginAtZero:!!options.zero}}}});
}
function line(label,data,color,fill=false){return {label,data,borderColor:color,pointRadius:0,borderWidth:1.7,backgroundColor:color+"20",fill,spanGaps:false,tension:0}}
function gapRows(rows,key,step){
 if(!rows.length)return [];
 const by=new Map(rows.map(r=>[Date.parse(r[key].replace(" ","T")+"+09:00"),r]));
 const start=Math.min(...by.keys()),end=Math.max(...by.keys()),out=[];
 for(let t=start;t<=end;t+=step*60000){const r=by.get(t);out.push(r||{[key]:new Date(t+9*3600000).toISOString().slice(0,19).replace("T"," ")})}
 return out;
}
function modelBars(mo){
 const container=$("modelBars");container.replaceChildren();
 if(!mo){container.append(make("p",null,"모델 학습 대기"));return}
 const scores=mo.scores.test, max=Math.max(...Object.values(scores).filter(Boolean).map(s=>s.mae_mw));
 for(const [name,value,color] of [["EnergyPulse",scores.model,colors.mint],["현재값 유지",scores.persistence,colors.blue],["전일 동일시간",scores.previous_day,colors.gold]]){
  const row=make("div","barrow");const track=make("div","progress");const bar=make("i");bar.style.width=100*value.mae_mw/max+"%";bar.style.background=color;track.append(bar);row.append(make("span",null,name),track,make("b",null,fmt(value.mae_mw)+" MW"));container.append(row)
 }
 const improve=100*(1-scores.model.mae_mw/scores.persistence.mae_mw);
 $("modelStats").replaceChildren(stat("RMSE",fmt(scores.model.rmse_mw)+" MW"),stat("MAE 개선",fmt(improve,1)+"%"),stat("잔차 이상치",fmt(mo.test_anomalies)+"건"));
 set("testRange",mo.scores.test.start.slice(0,10)+" ~ "+mo.scores.test.end.slice(0,10)+" · "+fmt(scores.model.n)+"개 테스트 · 기준 잔차 "+fmt(mo.anomaly_threshold_mw)+"MW 초과");
}
function renderMeta(meta){
 metadata=meta;const l=meta.latest,c=meta.coverage,mo=meta.model,f=meta.future;
 set("state",meta.live?"● GW 실시간 연결":"● 실제 CSV 관측");
 set("dataStatus",(meta.live?"GW 관측 "+meta.live_observed_at+" · 최신 기준 "+(l.source==="live"?"API":"CSV"):"과거/최근 CSV 스냅샷")+" · 마지막 실제 관측 "+l.ts+" KST · "+fmt(meta.age_minutes,0)+"분 전 · 5분 주기 원천 / "+fmt(c.records)+"개 저장");
 $("dataStatus").classList.toggle("warn",!meta.live);
 set("demand",fmt(l.demand_mw));set("supply",fmt(l.supply_mw));set("reserve",fmt(l.operating_reserve_mw));set("reservePct","MW · 운영예비율 "+fmt(l.operating_reserve_pct,1)+"%");
 set("prediction",f?fmt(f.predicted_mw):"—");set("predTime",f?labelTime(f.target_ts)+" KST · 관측시점 기준 예측":"예측 대기");
 set("mape",mo?fmt(mo.scores.test.model.mape_pct,2)+"%":"—");set("modelMeta",mo?"MAPE · "+fmt(mo.scores.test.model.n)+"개 독립 테스트":"모델 검증 대기");
 set("gaugeValue",fmt(l.operating_reserve_pct,1)+"%");document.querySelector(".gaugeRing").style.setProperty("--angle",Math.max(0,Math.min(360,m(l.operating_reserve_pct)/25*360))+"deg");
 const load=l.demand_mw/l.supply_mw*100;set("loadRatio",fmt(load,1)+"%");$("loadBar").style.width=Math.max(0,Math.min(100,load))+"%";
 modelBars(mo);
 const w=meta.weather;set("weatherState",Number(w.records)>0?fmt(w.stations)+"개 ASOS 지점 · "+fmt(w.records)+"개 시간 관측 · "+w.through:"ASOS 승인 대기 · 현재 모델은 전력 지연값 및 달력 피처 사용");
 $("sourceStats").replaceChildren(stat("총 실제 관측",fmt(c.records)),stat("최고 전력 수요",fmt(c.peak)+" MW"),stat("최저 운영예비력",fmt(c.min_operating_reserve)+" MW"),stat("최초 관측",c.start.slice(0,10)),stat("마지막 관측",c.end.slice(0,10)),stat("전체 5분 누락",fmt(c.missing_intervals)+"개"));
}
async function renderSeries(days){
 const token=++seriesReq;const d=await api("api/series?days="+days);if(token!==seriesReq)return;
 const rows=gapRows(d.rows,"bucket_ts",d.bucket_minutes),labels=rows.map(r=>labelTime(r.bucket_ts));
 set("chartRange",(rows[0]?.bucket_ts||"")+" ~ "+(rows.at(-1)?.bucket_ts||"")+" · "+d.bucket_minutes+"분 구간 평균 / 구간 최대 수요");
 draw("demandChart",labels,[line("수요",rows.map(r=>r.demand_mw??null),colors.mint,true),line("공급능력",rows.map(r=>r.supply_mw??null),colors.blue),line("구간 최고수요",rows.map(r=>r.peak_mw??null),colors.gold)]);
 draw("reserveChart",labels,[line("운영예비력",rows.map(r=>r.operating_reserve_mw??null),colors.gold,true),{...line("예시 기준 5,000",rows.map(()=>5000),colors.red),borderDash:[5,4],borderWidth:1}],{zero:true});
}
async function renderForecast(days){
 const token=++forecastReq;const d=await api("api/forecast?days="+days);if(token!==forecastReq)return;const rows=gapRows(d.rows,"ts",5),labels=rows.map(r=>labelTime(r.ts));
 const marks={...line("잔차 이상점",rows.map(r=>Number(r.anomaly)===1?r.actual_mw:null),colors.red),showLine:false,pointRadius:3,pointBackgroundColor:colors.red};
 draw("forecastChart",labels,[line("실제 수요",rows.map(r=>r.actual_mw??null),colors.mint),{...line("1시간 앞 예측",rows.map(r=>r.predicted_mw??null),colors.violet),borderDash:[4,2]},marks]);
}
function heatColor(t){const stops=[[36,69,106],[38,168,177],[103,219,175],[255,208,134]],x=Math.min(3,Math.max(0,t*3)),i=Math.min(2,Math.floor(x)),a=x-i;return "#"+stops[i].map((v,j)=>Math.round(v+(stops[i+1][j]-v)*a).toString(16).padStart(2,"0")).join("")}
async function renderPattern(){const rows=await api("api/pattern");const by=new Map(rows.map(r=>[r.day+":"+r.hour,r]));const vals=rows.map(r=>r.demand_mw),min=Math.min(...vals),max=Math.max(...vals);const h=$("heatmap");h.replaceChildren(make("span",null,""));for(let i=0;i<24;i++)h.append(make("span",null,i%3===0?String(i):""));
 const days=["월","화","수","목","금","토","일"];for(let d=1;d<=7;d++){h.append(make("span",null,days[d-1]));for(let hour=0;hour<24;hour++){const r=by.get(d+":"+hour),b=make("button");b.type="button";b.style.background=r?heatColor((r.demand_mw-min)/Math.max(1,max-min)):"#334054";const desc=days[d-1]+"요일 "+hour+"시 · "+(r?fmt(r.demand_mw)+" MW · "+fmt(r.samples)+"건":"관측 없음");b.title=desc;b.setAttribute("aria-label",desc);b.onclick=()=>set("heatInfo",desc);h.append(b)}}
}
async function renderWeather(){const rows=await api("api/weather");if(!rows.length){$("weatherChart").parentElement.hidden=true;return}draw("weatherChart",rows.map(r=>labelTime(r.ts)),[line("관측 평균 기온",rows.map(r=>r.temp_c),colors.blue,true)],{unit:" ℃"})}
async function renderStream(){const s=await api("api/stream");if(!s.summary){$("streamStats").replaceChildren(stat("스트리밍","검증 대기"));return}const m=s.summary;$("streamStats").replaceChildren(stat("실측 입력",fmt(m.unique_observations)+"건"),stat("시간 집계",fmt(m.hours)+"개"),stat("중복 제거",fmt(m.in_window_duplicate_events)+"건"),stat("지연 격리",fmt(m.late_events)+"건"),stat("대조 불일치",fmt(m.mismatches)+"건"),stat("상태","검증 완료"));set("streamNote",m.period+" · 실제 5분 관측을 Kafka에 유한 재생. 15분 워터마크와 시간 단위 집계를 ClickHouse의 원천 집계와 대조했습니다. 실행 후 브로커를 정지합니다.");
 draw("streamChart",s.rows.map(r=>labelTime(r.ts)),[line("Flink 시간 평균 수요",s.rows.map(r=>r.avg_mw),colors.mint,true)]);
}
function wire(id,callback){$(id).querySelectorAll("button").forEach(b=>{b.onclick=()=>{$(id).querySelectorAll("button").forEach(x=>x.classList.toggle("active",x===b));callback(Number(b.dataset.days)).catch(()=>set("dataStatus","일시 조회 실패 · 새로고침 후 다시 확인"))}})}
async function start(){try{if(!window.Chart)throw Error("Chart library missing");renderMeta(await api("api/meta"));wire("period",renderSeries);wire("forecastPeriod",renderForecast);await Promise.all([renderSeries(7),renderForecast(7),renderPattern(),renderWeather(),renderStream()]);}catch(e){set("state","● 조회 확인 필요");set("dataStatus","일부 조회 실패 · 잠시 후 새로고침해 주세요.")}}
start();