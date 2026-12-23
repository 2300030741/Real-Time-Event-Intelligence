"""Exercise every client page against the running API and Spark SQL."""
import json
from datetime import datetime,timezone
from pathlib import Path
import requests
from streamlit.testing.v1 import AppTest

results=[]
for name,path in [('Overview','overview'),('Audience','audience'),('Event Explorer','explorer'),('Finalized Metrics','finalized'),('Data Quality','quality'),('Operations','operations'),('SQL Studio','studio'),('Client Reports','reports')]:
    at=AppTest.from_file('app/views/'+path+'.py',default_timeout=180).run()
    assert not at.exception,[x.message for x in at.exception]
    assert not at.error,[x.value for x in at.error]
    if path=='overview':
        assert len(at.metric)==4 and int(at.metric[0].value.replace(',',''))>0
        at.multiselect(key='types').set_value(['purchase']).run(timeout=180)
        expected=requests.get('http://api:8000/client/analytics',params={'event_type':'purchase'},timeout=90).json()['stats']['events']
        assert int(at.metric[0].value.replace(',',''))==expected
        at.multiselect(key='types').set_value([]).run(timeout=180)
    if path=='studio':
        at.text_area(key='sql_editor').set_value('SELECT COUNT(*) AS events FROM silver')
        next(b for b in at.button if b.label=='Run Spark SQL').click().run(timeout=180)
        assert not at.error and not at.exception
        assert any('Query complete' in x.value for x in at.success)
    result={'page':name,'charts':len(at.get('arrow_vega_lite_chart')),'metrics':len(at.metric),'tables':len(at.dataframe),'status':'passed'}
    results.append(result);print(result,flush=True)
output={'status':'passed','evidence_kind':'live_Streamlit_AppTest_with_native_Spark_SQL','pages':results,'checked_at':datetime.now(timezone.utc).isoformat()}
Path('/data/paper/reports/client-dashboard.json').write_text(json.dumps(output,indent=2));print(json.dumps(output),flush=True)
