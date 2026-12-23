import os,requests,json
def call(sql,data=None,params=None):
    p={"query":sql,"database":"energy","prefer_column_name_to_alias":1,"max_threads":2,"max_memory_usage":200000000,"wait_end_of_query":1}
    if params:p.update(params)
    try:
        r=requests.post(os.environ["CH_URL"],params=p,data=data,auth=(os.environ["CH_USER"],os.environ["CH_PASSWORD"]),timeout=(8,120))
    except requests.RequestException:raise RuntimeError("ClickHouse connection failed") from None
    if r.status_code!=200: raise RuntimeError("ClickHouse query failed: "+r.text[:180])
    return r.text
def select(sql,params=None):return [json.loads(v) for v in call(sql+" FORMAT JSONEachRow",params=params).splitlines() if v.strip()]
def insert(table,rows):
    if rows:
        payload="\n".join(json.dumps(r,ensure_ascii=False,separators=(",",":"),allow_nan=False) for r in rows)
        call("INSERT INTO "+table+" FORMAT JSONEachRow",payload.encode("utf-8"))