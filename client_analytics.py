"""Read-only, parameterized client analytics over committed Delta snapshots."""
import math
import time
from collections import OrderedDict
from datetime import datetime, timezone, timedelta
from pathlib import Path
from threading import Lock
from fastapi import APIRouter, HTTPException, Query

CACHE = OrderedDict()
LOCK = Lock()


def bounds(start, end):
    def utc(value):
        return value.replace(tzinfo=timezone.utc) if value and value.tzinfo is None else value
    start, end = utc(start), utc(end)
    if start and end and start >= end:
        raise HTTPException(422, 'Start must be before end')
    return start, end


def rows(conn, statement, params=()):
    result = conn.execute(statement, params)
    return [dict(zip([c[0] for c in result.description], row)) for row in result.fetchall()]


def fill_series(data, grain, metrics):
    """Represent empty recorded-time buckets explicitly instead of interpolating activity."""
    if not data:return []
    indexed={(r['bucket'],r['event_type']):r for r in data}
    kinds=sorted({r['event_type'] for r in data})
    point=min(r['bucket'] for r in data);end=max(r['bucket'] for r in data);result=[]
    while point<=end:
        for kind in kinds:
            result.append(indexed.get((point,kind),{'bucket':point,'event_type':kind,**{m:0 for m in metrics}}))
        point+=timedelta(minutes=grain)
    return result


def where(start=None, end=None, event_type=(), region=(), device=(), search='', alias=''):
    clauses = []; params = []; prefix = alias + '.' if alias else ''
    start, end = bounds(start, end)
    for key, value, op in [('event_ts', start, '>='), ('event_ts', end, '<')]:
        if value:
            clauses.append(f'{prefix}{key} {op} ?'); params.append(value)
    for key, values in [('event_type', event_type), ('region', region), ('device', device)]:
        if len(values) > 20 or any(len(v) > 150 for v in values):
            raise HTTPException(422, 'Too many or overlong filter values')
        if values:
            clauses.append(f'{prefix}{key} IN (' + ','.join('?' for _ in values) + ')'); params.extend(values)
    if search:
        clauses.append(f'(contains(lower({prefix}event_id), lower(?)) OR contains(lower({prefix}user_id), lower(?)))')
        params.extend([search, search])
    return (' WHERE ' + ' AND '.join(clauses) if clauses else ''), params


def events_view(conn):
    conn.execute("""CREATE TEMP VIEW client_events AS
        SELECT s.*,
          coalesce(nullif(json_extract_string(try_cast(b.raw AS JSON), '$.region'), ''), 'Unknown') region,
          coalesce(nullif(json_extract_string(try_cast(b.raw AS JSON), '$.device'), ''), 'Unknown') device
        FROM silver s LEFT JOIN bronze b
        ON s.topic=b.topic AND s.partition=b.partition AND s.offset=b.offset""")


def create_router(connect, settings):
    router = APIRouter(prefix='/client', tags=['Client analytics'])

    def opened():
        cfg = settings()
        if not all((Path(cfg.lake)/t/'_delta_log').exists() for t in ['bronze','silver','quarantine','gold']):
            raise HTTPException(503, 'Data tables are initializing. Please try again shortly.')
        return connect()

    def cached(key, build):
        key = (settings().lake, *key)
        with LOCK:
            found = CACHE.get(key)
            if found and time.monotonic()-found[0] < 25:
                CACHE.move_to_end(key); return found[1]
            result = build(); CACHE[key] = (time.monotonic(), result)
            while len(CACHE) > 16: CACHE.popitem(last=False)
            return result

    @router.get('/catalog')
    def catalog():
        def build():
            c = opened()
            try:
                events_view(c)
                result = rows(c, 'SELECT min(event_ts) first_event, max(event_ts) latest_event, count(*) records FROM silver')[0]
                for key in ['event_type','region','device']:
                    result[key] = [r[key] for r in rows(c, f'SELECT DISTINCT {key} FROM client_events ORDER BY 1')]
                result['generated_at'] = datetime.now(timezone.utc)
                return result
            finally: c.close()
        return cached(('catalog',), build)

    @router.get('/analytics')
    def analytics(start: datetime | None = None, end: datetime | None = None,
                  event_type: list[str] = Query(default=[]), region: list[str] = Query(default=[]),
                  device: list[str] = Query(default=[])):
        start,end=bounds(start,end)
        condition, params = where(start,end,event_type,region,device)
        def build():
            c = opened()
            try:
                events_view(c)
                c.execute('CREATE TEMP TABLE selected AS SELECT * FROM client_events'+condition, params)
                stats_sql = """SELECT count(*) events, count(DISTINCT user_id) users,
                    count(DISTINCT CASE WHEN event_type='purchase' THEN user_id END) purchasing_users,
                    count(*) FILTER(WHERE event_type='purchase') purchases,
                    coalesce(sum(value) FILTER(WHERE event_type='purchase'),0) purchase_value,
                    coalesce(avg(value) FILTER(WHERE event_type='purchase'),0) average_purchase,
                    min(event_ts) first_event, max(event_ts) latest_event FROM selected"""
                stats = rows(c, stats_sql)[0]
                previous = None
                if start and end:
                    previous_condition, previous_params = where(start-(end-start),start,event_type,region,device)
                    previous = rows(c, stats_sql.replace('FROM selected','FROM client_events'+previous_condition),previous_params)[0]
                span = (stats['latest_event']-stats['first_event']).total_seconds()/60 if stats['events'] else 0
                grain = max(1, math.ceil(span/300))
                timeline = rows(c, f"""SELECT time_bucket(INTERVAL '{grain} minutes',event_ts) bucket,
                    event_type,count(*) events,count(DISTINCT user_id) users,
                    sum(CASE WHEN event_type='purchase' THEN value ELSE 0 END) purchase_value
                    FROM selected GROUP BY 1,2 ORDER BY 1""")
                timeline=fill_series(timeline,grain,['events','users','purchase_value'])
                types = rows(c, 'SELECT event_type,count(*) events,count(DISTINCT user_id) users,avg(value) average_value FROM selected GROUP BY 1 ORDER BY events DESC')
                segments = {}
                for dim in ['region','device']:
                    segments[dim] = rows(c, f"""SELECT {dim},count(*) events,count(DISTINCT user_id) users,
                        count(*) FILTER(WHERE event_type='purchase') purchases,
                        sum(CASE WHEN event_type='purchase' THEN value ELSE 0 END) purchase_value
                        FROM selected GROUP BY 1 ORDER BY events DESC""")
                users = rows(c, """SELECT user_id,count(*) events,count(*) FILTER(WHERE event_type='purchase') purchases,
                    sum(CASE WHEN event_type='purchase' THEN value ELSE 0 END) purchase_value,
                    max(event_ts) latest_event FROM selected GROUP BY 1 ORDER BY events DESC,user_id LIMIT 100""")
                engagement = rows(c, """WITH activity AS (SELECT user_id,count(*) n FROM selected GROUP BY 1)
                    SELECT CASE WHEN n=1 THEN '1 event' WHEN n<=5 THEN '2 to 5 events'
                    WHEN n<=20 THEN '6 to 20 events' ELSE '21 or more events' END band,
                    count(*) users FROM activity GROUP BY 1""")
                heatmap = rows(c, 'SELECT extract(hour FROM event_ts)::INTEGER AS "hour",event_type,count(*) events FROM selected GROUP BY 1,2 ORDER BY 1,2')
                return {'stats':stats,'previous':previous,'timeline':timeline,'types':types,'segments':segments,
                        'top_users':users,'engagement':engagement,'heatmap':heatmap,'bucket_minutes':grain,
                        'generated_at':datetime.now(timezone.utc)}
            finally: c.close()
        return cached(('analytics',str(start),str(end),tuple(event_type),tuple(region),tuple(device)),build)

    @router.get('/events')
    def event_page(start: datetime | None = None, end: datetime | None = None,
                   event_type: list[str] = Query(default=[]), region: list[str] = Query(default=[]),
                   device: list[str] = Query(default=[]), search: str = Query('',max_length=200),
                   order: str = Query('event_desc',pattern='^(event_desc|ingest_desc|value_desc)$'),
                   limit: int = Query(50,ge=1,le=250), offset: int = Query(0,ge=0,le=10000000)):
        condition, params = where(start,end,event_type,region,device,search)
        c = opened()
        try:
            events_view(c)
            total = rows(c,'SELECT count(*) n FROM client_events'+condition,params)[0]['n']
            ordering = {'event_desc':'event_ts DESC','ingest_desc':'kafka_ts DESC','value_desc':'value DESC'}[order]
            data = rows(c,'SELECT * FROM client_events'+condition+f' ORDER BY {ordering},topic,partition,"offset" LIMIT ? OFFSET ?',params+[limit,offset])
            return {'total':total,'rows':data,'limit':limit,'offset':offset}
        finally: c.close()

    @router.get('/quality')
    def quality():
        def build():
            c=opened()
            try:
                counts=rows(c,'SELECT (SELECT count(*) FROM bronze) raw,(SELECT count(*) FROM silver) clean,(SELECT count(*) FROM quarantine) rejected')[0]
                reasons=rows(c,'SELECT reason,count(*) events FROM quarantine GROUP BY 1 ORDER BY events DESC')
                timeline=rows(c,"SELECT date_trunc('hour',kafka_ts) bucket,count(*) events FROM quarantine GROUP BY 1 ORDER BY 1")
                return {**counts,'reasons':reasons,'timeline':timeline,'scope':'All broker ingestion history'}
            finally:c.close()
        return cached(('quality',),build)

    @router.get('/quarantine')
    def quarantine(reason: str = Query('',max_length=150), search: str = Query('',max_length=200),
                   limit: int = Query(50,ge=1,le=250), offset: int = Query(0,ge=0,le=10000000)):
        clauses=[];params=[]
        if reason:clauses.append('reason=?');params.append(reason)
        if search:clauses.append('contains(lower(raw),lower(?))');params.append(search)
        condition=' WHERE '+' AND '.join(clauses) if clauses else ''
        c=opened()
        try:
            total=rows(c,'SELECT count(*) n FROM quarantine'+condition,params)[0]['n']
            data=rows(c,'SELECT * FROM quarantine'+condition+' ORDER BY kafka_ts DESC,topic,partition,"offset" LIMIT ? OFFSET ?',params+[limit,offset])
            return {'total':total,'rows':data}
        finally:c.close()

    @router.get('/gold')
    def gold(start: datetime | None = None,end: datetime | None = None,
             event_type: list[str] = Query(default=[]),limit: int = Query(100,ge=1,le=500),offset: int = Query(0,ge=0,le=10000000)):
        condition,params=where(start,end,event_type)
        condition=condition.replace('event_ts','window_start')
        c=opened()
        try:
            c.execute('CREATE TEMP TABLE selected_gold AS SELECT * FROM gold'+condition,params)
            stats=rows(c,'SELECT count(*) AS "groups",coalesce(sum(events),0) events,coalesce(max(users),0) peak_window_users,max(window_end) latest_window,min(window_start) first_window FROM selected_gold')[0]
            span=(stats['latest_window']-stats['first_window']).total_seconds()/60 if stats['groups'] else 0
            grain=max(1,math.ceil(span/300))
            series=rows(c,f"SELECT time_bucket(INTERVAL '{grain} minutes',window_start) bucket,event_type,sum(events) events,max(users) peak_window_users,sum(total_value) total_value FROM selected_gold GROUP BY 1,2 ORDER BY 1")
            series=fill_series(series,grain,['events','peak_window_users','total_value'])
            data=rows(c,'SELECT * FROM selected_gold ORDER BY window_end DESC,event_type LIMIT ? OFFSET ?',[limit,offset])
            return {'stats':stats,'series':series,'rows':data,'bucket_minutes':grain,'window':settings().window,'watermark':settings().watermark}
        finally:c.close()

    @router.get('/schema')
    def schema():
        from deltalake import DeltaTable
        result={}
        for name in ['bronze','silver','quarantine','gold']:
            path=Path(settings().lake)/name
            if (path/'_delta_log').exists():
                result[name]=[{'column':f.name,'type':str(f.type)} for f in DeltaTable(str(path)).schema().to_pyarrow()]
        return result

    return router
