import streamlit as st
from app.client_ui import get

st.set_page_config(page_title='Event Intelligence | Client Workspace',page_icon='◈',layout='wide')
st.logo('app/assets/brand.svg',size='large',icon_image='app/assets/icon.svg')
st.markdown("""<style>
.stApp{background:#f5f7fb;color:#17263d;font-family:Segoe UI,Arial,sans-serif}.block-container{max-width:1510px;padding:3.5rem 2.8rem 3rem}[data-testid="stToolbar"]{display:none}[data-testid="stHeader"]{background:transparent;height:2rem}
h1{font-size:2.35rem!important;letter-spacing:-.045em!important;font-weight:750!important;color:#17263d}h2,h3{color:#17263d;letter-spacing:-.025em}
.stApp p,.stApp label,.stApp button,.stApp input{font-family:Segoe UI,Arial,sans-serif!important}.eyebrow{color:#158577;font-size:.76rem;letter-spacing:.15em;font-weight:750;margin-bottom:.45rem}
[data-testid="stSidebar"]{background:#edf1f7;border-right:1px solid #e0e6ef}
[data-testid="stSidebarNavLink"]{border-radius:8px;margin:3px 0}[data-testid="stSidebarNavLink"][aria-current="page"]{background:#dbece8;color:#116d62}
[data-testid="stMetric"]{background:white;border:1px solid #e1e7ef;border-radius:12px;padding:1rem 1.25rem;box-shadow:0 3px 12px #18325204}
[data-testid="stMetricLabel"]{color:#67778e;font-size:.88rem}[data-testid="stMetricValue"]{color:#17263d;font-size:1.9rem;font-weight:700}
[data-testid="stVerticalBlockBorderWrapper"]>div{border-radius:12px}[data-testid="stDataFrame"]{border-radius:10px}div[data-testid="stCaptionContainer"]{color:#64748b}
.brand{display:flex;gap:10px;align-items:center;margin:5px 0 20px}.brand-mark{background:#17334a;color:white;font-size:20px;border-radius:11px;width:39px;height:39px;display:grid;place-items:center}.brand strong{font-size:17px}.brand small{display:block;color:#6c7b91;font-size:12px;letter-spacing:1px}
@media(max-width:800px){.block-container{padding:4rem 1.2rem 1.2rem}h1{font-size:1.9rem!important}}
</style>""",unsafe_allow_html=True)
pages={
 'Explore':[
  st.Page('views/overview.py',title='Overview',icon=':material/dashboard:',default=True),
  st.Page('views/audience.py',title='Audience',icon=':material/groups:',url_path='audience'),
  st.Page('views/explorer.py',title='Event Explorer',icon=':material/manage_search:',url_path='events'),
  st.Page('views/finalized.py',title='Finalized Metrics',icon=':material/verified:',url_path='finalized')],
 'Trust and analyze':[
  st.Page('views/quality.py',title='Data Quality',icon=':material/fact_check:',url_path='quality'),
  st.Page('views/operations.py',title='Operations',icon=':material/monitor_heart:',url_path='operations'),
  st.Page('views/studio.py',title='SQL Studio',icon=':material/code:',url_path='sql'),
  st.Page('views/reports.py',title='Client Reports',icon=':material/description:',url_path='reports')]}
page=st.navigation(pages)
with st.sidebar:
    st.divider()
    if st.button('Refresh view',icon=':material/refresh:',use_container_width=True):get.clear()
    st.caption('All timestamps use UTC. Snapshots may be cached for up to 25 seconds.')
    st.caption('The sample dataset is synthetic. Use Client Reports to prepare a shareable review.')
page.run()
