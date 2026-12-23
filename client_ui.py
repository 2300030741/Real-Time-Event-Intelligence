"""Client-facing views using committed pipeline records and read-only APIs."""
import html
import json
import math
import os
import time
from datetime import datetime, timedelta, timezone
import altair as alt
import pandas as pd
import requests
import streamlit as st

API=os.getenv('API_URL','http://localhost:8000')
COLORS=['#16a394','#5665d9','#eeac4b','#9c6ade','#498cc7','#db647b']
TYPE_LABELS={'page_view':'Page views','click':'Clicks','purchase':'Purchases','sensor':'Sensor readings'}


@st.cache_data(ttl=20,show_spinner=False,max_entries=60)
def get(path,params=None):
    r=requests.get(API+path,params=params or {},timeout=90);r.raise_for_status();return r.json()


def load(path,params=None):
    try:return get(path,params)
    except requests.RequestException as exc:
        st.error('This view is temporarily unavailable. Check Operations or refresh after startup.')
        with st.expander('Connection details'):st.code(str(exc))
        st.stop()


def heading(eyebrow,title,description):
    st.markdown(f'<div class="eyebrow">{html.escape(eyebrow)}</div>',unsafe_allow_html=True)
    st.title(title);st.write(description)


def number(v):return f'{v:,.0f}' if v is not None else '—'
def decimal(v):return f'{v:,.2f}' if v is not None else '—'
def stamp(v):return pd.to_datetime(v,utc=True).strftime('%d %b %Y, %H:%M UTC') if v else 'No records'
def frame(items):return pd.DataFrame(items)


def filters(gold=False):
    cat=load('/client/catalog')
    if not cat.get('latest_event'):st.info('No processed events yet. Load the sample dataset to populate this workspace.');st.stop()
    first=pd.to_datetime(cat['first_event'],utc=True).to_pydatetime();latest=pd.to_datetime(cat['latest_event'],utc=True).to_pydatetime()
    prefix='gold_' if gold else ''
    with st.container(border=True):
        cols=st.columns([1.5,2] if gold else [1.5,2,2,2])
        with cols[0]:period=st.selectbox('Reporting period',['All recorded data','Latest 24 recorded hours','Latest 7 recorded days','Custom dates'],key=prefix+'period')
        params={}
        with cols[1]:
            chosen=st.multiselect('Event types',cat['event_type'],format_func=lambda x:TYPE_LABELS.get(x,x),key=prefix+'types')
            if chosen:params['event_type']=chosen
        if not gold:
            for col,key,label in [(cols[2],'region','Regions'),(cols[3],'device','Devices')]:
                with col:
                    chosen=st.multiselect(label,cat[key],key=key)
                    if chosen:params[key]=chosen
        if period=='Custom dates':
            dates=st.date_input('Dates in UTC',value=(first.date(),latest.date()),key=prefix+'dates')
            if len(dates)!=2:st.info('Choose both a start and end date.');st.stop()
            start=datetime.combine(dates[0],datetime.min.time(),tzinfo=timezone.utc)
            end=datetime.combine(dates[1]+timedelta(days=1),datetime.min.time(),tzinfo=timezone.utc)
            params.update(start=start.isoformat(),end=end.isoformat())
        elif period!='All recorded data':
            end=latest+timedelta(microseconds=1);start=end-timedelta(days=7 if '7 ' in period else 1)
            params.update(start=start.isoformat(),end=end.isoformat())
        st.caption(f"Recorded range: {stamp(cat['first_event'])} — {stamp(cat['latest_event'])}. Filters use event time. Recent periods end at the latest recorded event.")
    return params


def plot(data,x,y,color=None,kind='bar',height=280,x_title=None,y_title=None):
    if not data:st.info('No data matches this selection.');return
    chart=alt.Chart(frame(data))
    if kind=='area':chart=chart.mark_area(opacity=.75,line=True)
    elif kind=='line':chart=chart.mark_line(strokeWidth=2.5)
    else:chart=chart.mark_bar(cornerRadiusTopLeft=4,cornerRadiusTopRight=4)
    x_axis=alt.X(x,title=x_title,scale=alt.Scale(type='utc')) if x.endswith(':T') else alt.X(x,title=x_title)
    enc={'x':x_axis,'y':alt.Y(y,title=y_title),'tooltip':list(data[0])}
    enc['color']=alt.Color(color,scale=alt.Scale(range=COLORS),legend=alt.Legend(orient='bottom',title=None)) if color else alt.value(COLORS[0])
    st.altair_chart(chart.encode(**enc).properties(height=height,padding={"left":16,"right":16,"top":10,"bottom":16}).configure_view(strokeWidth=0).configure_axis(gridColor='#edf0f5',labelColor='#617087',titleColor='#617087'),use_container_width=True)


def csv_bytes(items):
    df=frame(items)
    for col in df.select_dtypes(include=['object','string']).columns:
        df[col]=df[col].map(lambda v:"'"+v if isinstance(v,str) and v[:1] in ('=','+','-','@') else v)
    return df.to_csv(index=False).encode('utf-8-sig')


def export(items,name,label='Export table'):
    st.download_button(label,csv_bytes(items),name+'.csv','text/csv',key='download_'+name)


def cards(stats,previous=None):
    fields=[('Events','events',number),('Active users','users',number),('Purchases','purchases',number),('Purchase value','purchase_value',decimal)]
    for col,(label,key,fmt) in zip(st.columns(4),fields):
        delta=f"{(stats[key]-previous[key])/previous[key]:+.1%} vs prior period" if previous and previous['events'] and previous[key] else None
        col.metric(label,fmt(stats[key]),delta=delta)
    st.caption('Purchase value uses purchase events only in source value units. Comparisons use the preceding equal-length interval when data is available; sensor and click values are not added to purchase value.')


def overview():
    heading('CLIENT WORKSPACE','Your events, in perspective','A clear view of customer activity, purchase performance and the data behind it.')
    params=filters();data=load('/client/analytics',params);s=data['stats'];cards(s,data['previous'])
    a,b=st.columns([2,1])
    with a:
        st.subheader('Activity over time');plot(data['timeline'],'bucket:T','events:Q','event_type:N',kind='area',x_title='Event time · UTC',y_title='Events')
        st.caption(f"{data['bucket_minutes']} minute(s) per point. Includes valid late events retained in cleaned data.")
    with b:
        st.subheader('Event composition')
        if data['types']:
            chart=alt.Chart(frame(data['types'])).mark_arc(innerRadius=50).encode(theta='events:Q',color=alt.Color('event_type:N',scale=alt.Scale(range=COLORS),legend=alt.Legend(orient='bottom',title=None,columns=2)),tooltip=['event_type','events','users']).properties(height=320,padding={"left":20,"right":20,"top":10,"bottom":20})
            st.altair_chart(chart,use_container_width=True)
        else:st.info('No event types in this selection.')
    st.subheader('What stands out');cols=st.columns(3)
    top=data['types'][0] if data['types'] else None;region=data['segments']['region'][0] if data['segments']['region'] else None
    cols[0].info(f"Most active event: **{TYPE_LABELS.get(top['event_type'],top['event_type'])}** · {number(top['events'])} records" if top else 'No activity in this selection.')
    cols[1].info(f"Leading region: **{region['region']}** · {number(region['events'])} records" if region else 'No regions in this selection.')
    cols[2].info(f"Average purchase value: **{decimal(s['average_purchase'])}** · {number(s['purchasing_users'])} purchasing users")
    st.subheader('Activity by hour')
    if data['heatmap']:
        chart=alt.Chart(frame(data['heatmap'])).mark_rect(cornerRadius=3).encode(x=alt.X('hour:O',title='Hour of day · UTC'),y=alt.Y('event_type:N',title=None),color=alt.Color('events:Q',scale=alt.Scale(scheme='tealblues')),tooltip=['hour','event_type','events']).properties(height=185)
        st.altair_chart(chart,use_container_width=True)
    st.caption('Snapshot generated '+stamp(data['generated_at']))


def audience():
    heading('AUDIENCE INTELLIGENCE','Understand your audience','Explore regional reach, device mix and engagement across the selected records.')
    data=load('/client/analytics',filters());s=data['stats'];a,b,c=st.columns(3)
    a.metric('Distinct active users',number(s['users']));b.metric('Events per active user',decimal(s['events']/s['users'] if s['users'] else 0));c.metric('Purchasing users',number(s['purchasing_users']))
    left,right=st.columns(2)
    for area,dim,title in [(left,'region','Regional distribution'),(right,'device','Device distribution')]:
        with area:
            st.subheader(title);plot(data['segments'][dim],dim+':N','events:Q',dim+':N',y_title='Events');st.dataframe(frame(data['segments'][dim]),use_container_width=True,hide_index=True)
    st.caption('Region and device come from the original payload linked to each cleaned record. Unknown means the source did not supply the field. A user can appear in multiple segments.')
    a,b=st.columns([1,2])
    with a:st.subheader('Engagement bands');plot(data['engagement'],'band:N','users:Q',height=290,y_title='Users')
    with b:
        st.subheader('Most active users');st.dataframe(frame(data['top_users']),use_container_width=True,hide_index=True,height=340);export(data['top_users'],'active-users','Export top 100 users')


def explorer():
    heading('RECORD EXPLORER','Find the event behind the metric','Search event and user identifiers, sort records and inspect their source details.')
    params=filters();a,b,c=st.columns([2,1,1]);search=a.text_input('Search event or user ID',placeholder='Type an identifier or part of it');order=b.selectbox('Sort by',['Event time','Ingestion time','Highest value']);size=c.selectbox('Rows per page',[25,50,100],index=1)
    params.update(search=search,order={'Event time':'event_desc','Ingestion time':'ingest_desc','Highest value':'value_desc'}[order],limit=size)
    signature=json.dumps(params,sort_keys=True)
    if st.session_state.get('event_signature')!=signature:st.session_state.event_page=1;st.session_state.event_signature=signature
    page=st.number_input('Page',min_value=1,step=1,key='event_page');params['offset']=(page-1)*size;data=load('/client/events',params)
    st.caption(f"{data['total']:,} matching records · page {page} of {max(1,math.ceil(data['total']/size))}")
    if not data['rows']:st.info('No records on this page. Change the filters or return to page 1.');return
    st.dataframe(frame(data['rows'])[['event_ts','event_type','user_id','value','region','device','event_id']],use_container_width=True,hide_index=True,height=430)
    export(data['rows'],'events-page','Export this page')
    with st.expander('Inspect an individual record'):
        idx=st.selectbox('Record',range(len(data['rows'])),format_func=lambda i:data['rows'][i]['event_id']);st.json(data['rows'][idx]);st.caption('Topic, partition and offset identify the source occurrence. Business event IDs can recur after their retention horizon.')


def quality():
    heading('DATA TRUST','Quality you can inspect','Understand rejected inputs and investigate exactly what reached quarantine.')
    d=load('/client/quality');mon=load('/monitoring');cols=st.columns(4)
    for col,label,key in zip(cols[:3],['Source records','Cleaned records','Quarantined records'],['raw','clean','rejected']):col.metric(label,number(d[key]))
    cols[3].metric('Quarantine share',f"{d['rejected']/max(1,d['raw']):.2%}")
    st.caption('Scope: all broker ingestion history. Event-time and audience filters do not apply to rejected payloads, which may lack those fields. The three record counts are not an exhaustive deduplication accounting while processing is active.')
    a,b=st.columns(2)
    with a:st.subheader('Why records were rejected');plot(d['reasons'],'events:Q','reason:N',height=300,x_title='Records')
    with b:st.subheader('Rejected inputs over time');plot(d['timeline'],'bucket:T','events:Q',kind='line',height=300,x_title='Ingestion time · UTC')
    samples=[]
    for batch in mon.get('batches',[]):
        for key in ['accepted','quarantined','duplicates_suppressed']:samples.append({'time':batch['committed_at'],'outcome':key.replace('_',' '),'records':batch.get(key,0)})
    if samples:
        st.subheader('Recent processing outcomes');plot(samples,'time:T','records:Q','outcome:N',kind='line',height=240);st.caption('Reported outcomes from recent completed batches, not lifetime totals.')
    st.subheader('Quarantine workbench');a,b=st.columns([1,2]);reason=a.selectbox('Rejection reason',['All reasons']+[r['reason'] for r in d['reasons']]);search=b.text_input('Search rejected payload',placeholder='Find an ID or text in the original input')
    if st.session_state.get('quarantine_signature')!=(reason,search):st.session_state.quarantine_page=1;st.session_state.quarantine_signature=(reason,search)
    page=st.number_input('Quarantine page',min_value=1,step=1,key='quarantine_page');data=load('/client/quarantine',{'reason':'' if reason=='All reasons' else reason,'search':search,'limit':25,'offset':(page-1)*25})
    st.caption(f"{data['total']:,} matching rejected records");st.dataframe(frame(data['rows']),use_container_width=True,hide_index=True);export(data['rows'],'quarantine-page','Export this page')
    if data['rows']:
        with st.expander('Read the original rejected payload'):
            idx=st.selectbox('Rejected record',range(len(data['rows'])),format_func=lambda i:f"{data['rows'][i]['reason']} · {data['rows'][i]['partition']}:{data['rows'][i]['offset']}");st.code(data['rows'][idx]['raw'],language='json')


def finalized():
    heading('FINALIZED METRICS','Settled windows, exact counts','Review results that have passed the event-time watermark boundary.')
    params=filters(gold=True);signature=json.dumps(params,sort_keys=True)
    if st.session_state.get('gold_signature')!=signature:st.session_state.gold_page=1;st.session_state.gold_signature=signature
    page=st.number_input('Results page',min_value=1,step=1,key='gold_page');params.update(limit=100,offset=(page-1)*100);d=load('/client/gold',params);s=d['stats'];a,b,c=st.columns(3)
    a.metric('Finalized event count',number(s['events']));b.metric('Finalized window groups',number(s['groups']));c.metric('Peak users in one window',number(s['peak_window_users']))
    st.caption(f"{d['window']} event windows · {d['watermark']} watermark delay. Region and device filters are unavailable because these dimensions are not stored in Gold.")
    a,b=st.columns(2)
    with a:st.subheader('Finalized activity');plot(d['series'],'bucket:T','events:Q','event_type:N',kind='line',x_title='Window time · UTC')
    with b:st.subheader('Peak window audience');plot(d['series'],'bucket:T','peak_window_users:Q','event_type:N',kind='line',x_title='Window time · UTC')
    st.caption(f"{d['bucket_minutes']} minute(s) per chart point. Audience values are the maximum exact distinct-user count of a single window in that point, never a sum across windows.")
    st.subheader('Window ledger');st.dataframe(frame(d['rows']),use_container_width=True,hide_index=True,height=380);export(d['rows'],'finalized-windows-page','Export this window page')
    st.info('Open windows finalize as event time advances. Valid late records can remain in Event Explorer without revising finalized results.')


@st.fragment(run_every='30s')
def operations():
    heading('OPERATIONS','See the pipeline at work','Monitor freshness, processing behavior and notifications. Refreshes every 30 seconds.')
    status=load('/status');mon=load('/monitoring');summary=load('/summary');notifications=load('/notifications')
    (st.success if status.get('healthy') else st.warning)('Streaming online · all four queries active' if status.get('healthy') else 'Streaming needs attention. Review the stages below.')
    lat=mon.get('latest',{}).get('commit_latency_seconds',{}).get('p95');cols=st.columns(4)
    cols[0].metric('Kafka ingestion lag',number(mon.get('kafka_offset_lag',0)));cols[1].metric('Commit latency p95',f'{lat:.2f}s' if lat is not None else 'Waiting');cols[2].metric('Heartbeat age',f"{mon.get('heartbeat_age_seconds',0):.1f}s");cols[3].metric('Latest reported state',f"{mon.get('state_store_bytes',0)/1024/1024:.2f} MB")
    st.caption(('Live broker offsets' if mon.get('lag_is_live') else 'Query-progress offset snapshot')+' · Ingestion lag measures Bronze only. Commit latency includes outage queueing. State memory is from the latest query progress report.')
    names={'bronze':'Capture raw events','clean':'Validate and deduplicate','gold':'Finalize metrics','dlq':'Publish rejected inputs'}
    for col,q in zip(st.columns(4),status.get('queries',[])):
        with col:
            with st.container(border=True):st.markdown('**'+names.get(q['name'],q['name'])+'**');st.caption('Active' if q['active'] else 'Stopped');st.write(q.get('status',{}).get('message','Waiting'));st.caption('Last batch '+str((q.get('progress') or {}).get('batchId','—')))
    latency=[];durations=[]
    for batch in mon.get('batches',[]):
        durations.append({'time':batch['committed_at'],'seconds':batch.get('duration_seconds',0),'records':batch.get('raw_records',0)})
        for key,value in batch.get('commit_latency_seconds',{}).items():
            if value is not None:latency.append({'time':batch['committed_at'],'quantile':key,'seconds':value})
    a,b=st.columns(2)
    with a:st.subheader('Commit latency distribution');plot(latency,'time:T','seconds:Q','quantile:N',kind='line')
    with b:st.subheader('Completed batch duration');plot(durations,'time:T','seconds:Q',kind='line')
    st.subheader('Active notifications');alerts=summary.get('alerts',[])
    if not alerts:st.success('No active alert conditions in the latest snapshot.')
    for alert in alerts:(st.error if alert['severity']=='critical' else st.warning)(alert['message'])
    severity=st.selectbox('Inbox severity',['All','critical','warning']);inbox=[x for x in notifications if severity=='All' or x.get('severity')==severity]
    st.dataframe(frame(inbox),use_container_width=True,hide_index=True);export(inbox,'notification-inbox')
    with st.expander('Query progress details'):st.json(mon.get('queries',[]))


PRESETS={
 'Activity by type':'SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT user_id) AS users FROM silver GROUP BY event_type ORDER BY events DESC',
 'Purchase performance':"SELECT COUNT(*) AS purchases, SUM(value) AS purchase_value, AVG(value) AS average_value FROM silver WHERE event_type = 'purchase'",
 'Quality reasons':'SELECT reason, COUNT(*) AS records FROM quarantine GROUP BY reason ORDER BY records DESC',
 'Latest finalized windows':'SELECT * FROM gold ORDER BY window_end DESC LIMIT 100',
 'Data freshness':'SELECT current_timestamp() - MAX(event_ts) AS age FROM silver',
 'Delta version zero':'SELECT COUNT(*) AS records FROM silver VERSION AS OF 0',
}


def studio():
    heading('ANALYST WORKSPACE','Ask a better question','Run read-only native Spark SQL, inspect the schema and export the result.')
    with st.expander('Table reference'):
        for name,columns in load('/client/schema').items():st.markdown('**'+name+'**');st.dataframe(frame(columns),use_container_width=True,hide_index=True)
    a,b=st.columns([3,1]);preset=a.selectbox('Query template',list(PRESETS))
    if 'sql_editor' not in st.session_state:st.session_state.sql_editor=PRESETS[preset]
    if b.button('Use template',use_container_width=True):st.session_state.sql_editor=PRESETS[preset]
    sql=st.text_area('SQL query',key='sql_editor',height=180)
    st.caption('Up to 1,000 result rows. Queries use the shared Spark cluster and may take two minutes. Page filters are not added to SQL.')
    if st.button('Run Spark SQL',type='primary'):
        started=time.monotonic();record={'sql':sql,'executed_at':datetime.now(timezone.utc).isoformat()}
        try:
            with st.spinner('Running your query on Spark…'):r=requests.post(API+'/sql',json={'sql':sql},timeout=150);body=r.json()
            if not r.ok:raise ValueError(body.get('detail','Query failed'))
            st.session_state.sql_result=body;st.session_state.sql_error=None;record['status']='Completed'
        except (requests.RequestException,ValueError) as exc:st.session_state.sql_error=str(exc);st.session_state.sql_result=None;record['status']='Failed'
        record['seconds']=round(time.monotonic()-started,2);st.session_state.sql_history=([record]+st.session_state.get('sql_history',[]))[:10]
    if st.session_state.get('sql_error'):st.error(st.session_state.sql_error)
    result=st.session_state.get('sql_result')
    if result:
        df=pd.DataFrame(result['rows'],columns=result['columns']);st.success(f"Query complete · {len(df):,} rows · {result.get('engine','Apache Spark SQL')}");st.dataframe(df,use_container_width=True,hide_index=True);export(df.to_dict('records'),'sql-result','Download query result')
    with st.expander('Your recent queries in this session'):st.dataframe(frame(st.session_state.get('sql_history',[])),use_container_width=True,hide_index=True)


def report_html(data,client,note,params):
    esc=lambda x:html.escape(str(x));s=data['stats']
    types=''.join(f'<tr><td>{esc(TYPE_LABELS.get(r["event_type"],r["event_type"]))}</td><td>{r["events"]:,}</td><td>{r["users"]:,}</td></tr>' for r in data['types'])
    regions=''.join(f'<tr><td>{esc(r["region"])}</td><td>{r["events"]:,}</td><td>{r["users"]:,}</td></tr>' for r in data['segments']['region'])
    metrics=''.join(f'<div class="metric"><span>{label}</span><strong>{esc(value)}</strong></div>' for label,value in [('Events',number(s['events'])),('Active users',number(s['users'])),('Purchases',number(s['purchases'])),('Purchase value',decimal(s['purchase_value']))])
    return f'''<!doctype html><html lang="en"><meta charset="utf-8"><title>Event Intelligence Client Brief</title><style>
    body{{font:15px/1.6 Arial,sans-serif;color:#18263d;max-width:920px;margin:50px auto;padding:0 28px}}h1{{font-size:32px}}h2{{font-size:20px;margin-top:32px}}.eyebrow{{color:#158577;letter-spacing:2px;font-size:12px;font-weight:bold}}.metrics{{display:flex;gap:16px;margin:28px 0}}.metric{{flex:1;border:1px solid #dde4ed;border-radius:10px;padding:16px}}span{{display:block;color:#64748b;font-size:13px}}strong{{display:block;font-size:24px}}table{{width:100%;border-collapse:collapse}}td,th{{text-align:left;border-bottom:1px solid #e2e8f0;padding:10px}}small{{color:#64748b}}.note{{white-space:pre-wrap}}@media print{{body{{margin:0;max-width:none}}@page{{size:A4;margin:20mm}}h2,table{{break-inside:avoid}}}}</style>
    <div class="eyebrow">EVENT INTELLIGENCE / CLIENT BRIEF</div><h1>{esc(client or 'Client review')}</h1><p>Recorded activity from {esc(stamp(s['first_event']))} to {esc(stamp(s['latest_event']))}.</p>
    <div class="metrics">{metrics}</div><small>Purchase value uses purchase events only in source value units. Distinct users are not additive across segments.</small>
    <h2>Event composition</h2><table><tr><th>Type</th><th>Events</th><th>Distinct users</th></tr>{types}</table>
    <h2>Regional reach</h2><table><tr><th>Region</th><th>Events</th><th>Distinct users</th></tr>{regions}</table>
    <h2>Analyst commentary</h2><p class="note">{esc(note or 'No additional commentary.')}</p><h2>Scope and provenance</h2><p>Filters: {esc(json.dumps(params,ensure_ascii=False))}</p>
    <p>Generated {esc(stamp(data['generated_at']))} from committed pipeline records. The bundled demonstration workload is synthetic. This brief uses cleaned events, including valid late records, and is not a finalized Gold-only report.</p><small>Open in a browser and use Print to save as PDF.</small></html>'''


def reports():
    heading('CLIENT REPORTS','Turn the data into a conversation','Prepare a shareable brief and download the numbers behind your review.')
    params=filters();data=load('/client/analytics',params);cards(data['stats'],data['previous'])
    with st.container(border=True):
        st.subheader('Prepare your client brief')
        with st.form('client_brief_form'):
            client=st.text_input('Prepared for',value='Client review',max_chars=150)
            note=st.text_area('Analyst commentary',placeholder='Add observations and follow-up actions.',max_chars=4000,height=120)
            prepared=st.form_submit_button('Prepare brief',type='primary')
        signature=json.dumps(params,sort_keys=True)
        if prepared:
            st.session_state.client_brief=report_html(data,client,note,params)
            st.session_state.client_brief_scope=signature
        if st.session_state.get('client_brief'):
            if st.session_state.get('client_brief_scope')!=signature:
                st.info('Your filters changed. Prepare a new brief to include this selection.')
            else:
                st.success('Your client brief is ready to download.')
                brief_download(st.session_state.client_brief)
        st.caption('Prepare a standalone HTML report, then open it in a browser to print or save as PDF. Commentary remains in your session until downloaded.')
    st.subheader('Export the underlying summaries');a,b,c=st.columns(3)
    with a:export(data['timeline'],'activity-summary','Activity summary CSV')
    with b:export(data['segments']['region'],'region-summary','Region summary CSV')
    with c:st.download_button('Analytics snapshot JSON',json.dumps({'filters':params,**data},indent=2,default=str),'analytics-snapshot.json','application/json')
    st.subheader('Metric definitions');st.dataframe(frame([
        {'Metric':'Active users','Definition':'Distinct user IDs within the selected event-time range and segments.'},
        {'Metric':'Purchase value','Definition':'Purchase events only; no currency conversion is assumed.'},
        {'Metric':'Prior-period change','Definition':'Preceding equal-length interval with identical segment filters.'},
        {'Metric':'Finalized metrics','Definition':'Available separately after event-time watermarking.'},
        {'Metric':'Unknown segment','Definition':'Original payload did not supply a region or device.'},
    ]),use_container_width=True,hide_index=True)


@st.fragment
def brief_download(content):
    st.download_button('Download printable client brief',content,'event-intelligence-client-brief.html','text/html',type='primary')
