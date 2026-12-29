"""UK/China avocado imports to world from UN Comtrade monthly preview.

Missing reporting months remain missing. In particular China is publication-
lagged in the public API and is historical context rather than current demand.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import json,os,time
import pandas as pd
from import_utils import _ensure_utils_import
from produce_sources.common import ROOT,get,publish
from extractors.utils import get_datasets_dir
URL='https://comtradeapi.un.org/public/v1/preview/C/M/HS'
COUNTRIES={826:'United Kingdom',156:'China'}


def fetch_period(country,period):
    cache=ROOT/'cache'/'produce'/'destination-trade';cache.mkdir(parents=True,exist_ok=True)
    path=cache/f'{country}-{period}.json'
    closed=pd.Period(period,freq='M').end_time<pd.Timestamp.today()-pd.Timedelta(days=180)
    if closed and path.exists():payload=json.loads(path.read_text())
    else:
        payload=get(URL,params={'period':period,'reporterCode':country,'cmdCode':'080440','flowCode':'M','partnerCode':0},timeout=45).json()
        # Empty months may be published later, so never freeze an empty response.
        if closed and payload.get('data'):path.write_text(json.dumps(payload))
        time.sleep(.5)
    output=[]
    for r in payload.get('data',[]):
        if str(r.get('cmdCode'))!='080440' or r.get('partnerCode')!=0 or r.get('flowCode')!='M':continue
        output.append({'DATE':f"{int(r['refYear'])}-{int(r['refMonth']):02d}-01",'MARKET':COUNTRIES[country],
            'PARTNER':'World','VALUE_USD':r.get('primaryValue'),'NET_WEIGHT_KG':r.get('netWgt'),
            'WEIGHT_ESTIMATED':r.get('isNetWgtEstimated'),'REPORTED':r.get('isReported'),
            'CLASSIFICATION':r.get('classificationCode'),'SOURCE':URL})
    return output


def run():
    path=get_datasets_dir()/'GLOBAL_AVOCADO_DESTINATION_IMPORTS_MONTHLY.csv'
    start=os.getenv('PRODUCE_START_DATE','2024-01-01')
    if path.exists() and not os.getenv('PRODUCE_START_DATE'):
        # Per-market starts avoid letting fresh UK data hide missing China months.
        starts={country:(pd.Timestamp.today()-pd.DateOffset(months=4)).strftime('%Y-%m-01') for country in COUNTRIES}
    else:starts={}
    tasks=[(country,p.strftime('%Y%m')) for country in COUNTRIES
           for p in pd.period_range(starts.get(country,start),pd.Timestamp.today()-pd.offsets.MonthEnd(1),freq='M')]
    def query(pair):
        try:return fetch_period(*pair),None
        except RuntimeError:
            return [],f'{COUNTRIES[pair[0]]}:{pair[1]}'
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(query,tasks))
    rows=[r for batch,_ in results for r in batch]
    failed=[failure for _,failure in results if failure]
    # Countries/months are independent observations. Archive successful periods
    # without calling a failed query a zero, and explicitly disclose partial pulls.
    return publish(pd.DataFrame(rows),'GLOBAL_AVOCADO_DESTINATION_IMPORTS_MONTHLY',keys=['DATE','MARKET','PARTNER'],
        numeric=['VALUE_USD','NET_WEIGHT_KG'],source=URL,
        status='partial' if failed else 'available',
        note='HS080440 world import totals, separate UK/China panels. Public preview can be reporting-lagged; missing months are not zero. Reporting and weight-estimation flags retained. Unit values are customs values, not wholesale prices. Initial history starts2024; optional PRODUCE_START_DATE extends backfill. Failed source windows: '+(', '.join(failed) or 'none'))

if __name__=='__main__':run()
