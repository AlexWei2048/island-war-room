"""Island Decision Desk: source-specific, fail-closed election count collector."""
import os,json,re,time,sqlite3,threading,datetime,urllib.request,urllib.error,unicodedata,hashlib,gzip,shutil
import media
from html.parser import HTMLParser
from pathlib import Path
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.parse import urlsplit,parse_qs,urljoin
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor
ROOT=Path(__file__).resolve().parent
TZ=datetime.timezone(datetime.timedelta(hours=8))
START=datetime.datetime(2026,11,28,16,tzinfo=TZ)
END=datetime.datetime(2026,12,1,0,tzinfo=TZ)
# 2026 election-specific root; old /zh-TW/ has been returning 403.
CEC_BASE=os.environ.get('CEC_BASE','https://vote.cec.gov.tw/2026-local/zh-TW/').rstrip('/')+'/'
if urlsplit(CEC_BASE).scheme!='https' or urlsplit(CEC_BASE).netloc!='vote.cec.gov.tw':
 raise ValueError('CEC_BASE must use the official HTTPS counting host')
PREFLIGHT={'state':'pending'}
UPSTREAM_LOCK=threading.Lock()
UPSTREAM_UNTIL=0.0
DIRECTORY={'state':'pending','town_links':0,'configured':0}
TOWN_PAGES={}

ROSTER=json.loads((ROOT/'roster.json').read_text())
GROUP={}
for r in ROSTER: GROUP.setdefault(r['districtId'],[]).append(r)
MAYORS={k:v for k,v in GROUP.items() if v[0]['category']=='mayor'}
# Geographical breakdowns of county mayor elections: NOT township mayor elections.
# Only use codes from a documented CEC menu and verify against the local map.
def build_mayor_towns():
 data=json.loads((ROOT/'mayor-town-pages.json').read_text())
 out={};missing=[]
 for c in data['counties']:
  code=c['code'];parent=MAYORS.get('mayor:'+code)
  if not parent:missing.append(code);continue
  geometry=json.loads((ROOT/'maps'/f'{code}.json').read_text())
  names={f['id'].split(':')[-1]:f['name'] for f in geometry['town']}
  for town in c['towns']:
   tc=town['code'];gid=code+tc
   if not re.fullmatch(r'\d{3}',tc) or gid not in names:
    missing.append(gid);continue
   key='mayor-town:'+code+':'+tc
   page='TC/'+code+'00'+tc+'0000000.html'
   out[key]=[{**r,'category':'mayor-town','page':page,'townOriginal':town['name'],'cecCityOriginal':c['name'],'townDisplay':names[gid],'mapId':'township:'+code+':'+gid,'parentDistrict':'mayor:'+code} for r in parent]
 return out,missing
MAYOR_TOWNS,MAYOR_TOWN_UNMATCHED=build_mayor_towns()
print('CEC configured mayor-town geographic pages',len(MAYOR_TOWNS),'unmatched',MAYOR_TOWN_UNMATCHED,flush=True)
# Historical CEC compiled menu: Candidate Votes for Township and Municipal
# Indigenous District Chief uses serial prefix TD and district component d.
# Reference fixture: hopehhchen/twn-watch-party-2026/tests/fixtures/cec/tree-compiled.min.json.gz.
# These are candidate probe paths, not verified current-year results. Only
# current official title, timestamp, station progress and full roster can pass.
def town_probe_pages():
 return {g[0]['mapId']:g[0]['page'].replace('TC/','TD/',1) for g in MAYOR_TOWNS.values()
         if g[0]['mapId'] in GROUP and GROUP[g[0]['mapId']][0]['category']=='town'}
TOWN_PROBE_PAGES=town_probe_pages()
DIRECTORY.update(historical_format_probes=len(TOWN_PROBE_PAGES))
print('CEC town historical-format probe paths',len(TOWN_PROBE_PAGES),flush=True)
# LINE TODAY public topic supplied by the operator; discovery only until verified.
media.HOSTS['linetoday']=['today.line.me','line.today','line-scdn.net','line-apps.com']
media.LANDING['linetoday']='https://today.line.me/tw/v3/tab/TOPIC-Election2026'
media.PROBES['linetoday']=['https://line.today/tw/v3/tab/TOPIC-Election2026']
SOURCES={'cec':{'name':'中选会','url':CEC_BASE,'kind':'官方计票','interval':60}}
STATE={s:{'state':'waiting' if 'interval' in x else 'unconfigured','message':'等待正式开票' if 'interval' in x else '尚未验证数字接口'} for s,x in SOURCES.items()}
DB=Path(os.environ.get('DB_PATH','/data/warroom.sqlite'));DB.parent.mkdir(parents=True,exist_ok=True)
LOCK=threading.RLock()
@contextmanager
def connect():
 db=sqlite3.connect(DB,timeout=20)
 try:
  with db:yield db
 finally:db.close()
with connect() as db:
 db.execute('PRAGMA journal_mode=WAL')
 db.execute('CREATE TABLE IF NOT EXISTS snapshots(source TEXT,district TEXT,stamp TEXT,observed TEXT,digest TEXT,payload TEXT,PRIMARY KEY(source,district,stamp,digest))')
 db.execute('CREATE INDEX IF NOT EXISTS history ON snapshots(source,district,stamp)')
 db.execute('CREATE TABLE IF NOT EXISTS checks(source TEXT,district TEXT,checked TEXT,stamp TEXT,PRIMARY KEY(source,district))')
 db.execute('CREATE TABLE IF NOT EXISTS partial_tallies(source TEXT,district TEXT,stamp TEXT,payload TEXT,PRIMARY KEY(source,district))')
 db.execute('CREATE TABLE IF NOT EXISTS news_calls(source TEXT,district TEXT,candidate TEXT,stamp TEXT,url TEXT,PRIMARY KEY(source,district,candidate))')
 db.execute('CREATE TABLE IF NOT EXISTS official_electorates(district TEXT PRIMARY KEY, electorate INTEGER NOT NULL, valid_votes INTEGER NOT NULL, url TEXT NOT NULL)')
CACHE_LOCK=threading.Lock()
LATEST_CACHE={'at':0,'payload':None,'json':None,'gzip':None}
STATIC={}
THREADS={}
WORKER_STATUS={}
WORKER_LOCK=threading.RLock()
def now():return datetime.datetime.now(TZ)
def norm(s):return ''.join(unicodedata.normalize('NFKC',str(s)).replace('臺','台').split())
def number(x):
 if type(x)==int and x>=0:return x
 if isinstance(x,str) and re.fullmatch(r'\d+|\d{1,3}(?:,\d{3})+',x.strip()):return int(x.replace(',',''))
 raise ValueError('无效数字')
def stamp(s):
 if not s:raise ValueError('缺失来源时间')
 s=re.sub(r'\s+',' ',str(s)).strip()
 if re.fullmatch(r'(?:\d{4}[-/])?\d{1,2}[-/]\d{1,2}[ T]\d{1,2}:\d{2}',s):s+=':00'
 if re.fullmatch(r'\d{1,2}[-/]\d{1,2} \d{1,2}:\d{2}:\d{2}',s):s='2026/'+s.replace('-','/')
 try:dt=datetime.datetime.fromisoformat(s.replace('Z','+00:00'))
 except ValueError:dt=datetime.datetime.strptime(s,'%Y/%m/%d %H:%M:%S')
 if dt.tzinfo is None:dt=dt.replace(tzinfo=TZ)
 dt=dt.astimezone(TZ)
 if dt<START or dt>now()+datetime.timedelta(minutes=2) or dt>=END:raise ValueError('非本次正式开票时间')
 return dt.isoformat()
class Tables(HTMLParser):
 def __init__(self):
  super().__init__(convert_charrefs=True);self.tables=[];self.depth=0;self.table=[];self.row=None;self.cell=None;self.all=[]
 def handle_starttag(self,t,a):
  if t=='table':
   self.depth+=1
   if self.depth==1:self.table=[]
  if self.depth!=1:return
  if t=='tr':self.row=[]
  if t in ('td','th') and self.row is not None:self.cell=[]
 def handle_data(self,x):
  self.all.append(x)
  if self.depth==1 and self.cell is not None:self.cell.append(x)
 def handle_endtag(self,t):
  if self.depth==1:
   if t in ('td','th') and self.cell is not None:self.row.append(''.join(self.cell).strip());self.cell=None
   if t=='tr' and self.row is not None:self.table.append(self.row);self.row=None
   if t=='table':self.tables.append(self.table)
  if t=='table' and self.depth:self.depth-=1
def retry_delay(value):
 try:return max(30,min(900,int(value)))
 except (TypeError,ValueError):
  try:return max(30,min(900,int((parsedate_to_datetime(value)-now()).total_seconds())))
  except (TypeError,ValueError,OverflowError):return 90
def upstream_delay():
 with UPSTREAM_LOCK:return max(0,UPSTREAM_UNTIL-time.monotonic())
def upstream_pause(seconds):
 global UPSTREAM_UNTIL
 with UPSTREAM_LOCK:UPSTREAM_UNTIL=max(UPSTREAM_UNTIL,time.monotonic()+seconds)
class DirectoryLinks(HTMLParser):
 def __init__(self):
  super().__init__(convert_charrefs=True);self.links=[];self.link=None;self.scripts=[]
 def handle_starttag(self,tag,attrs):
  attrs=dict(attrs)
  if tag=='a' and attrs.get('href'):self.link=[attrs['href'],attrs.get('title','')]
  if tag=='script' and attrs.get('src'):self.scripts.append(attrs['src'])
 def handle_data(self,data):
  if self.link is not None:self.link[1]+=data
 def handle_endtag(self,tag):
  if tag=='a' and self.link is not None:self.links.append(tuple(self.link));self.link=None
def official_page(href):
 url=urljoin(CEC_BASE,href);parts=urlsplit(url);root=urlsplit(CEC_BASE)
 if parts.scheme!='https' or parts.netloc!=root.netloc or parts.query or parts.fragment or not parts.path.startswith(root.path):return None
 relative=parts.path[len(root.path):]
 return relative if re.fullmatch(r'[A-Z][A-Z0-9]{0,4}/\d{17}\.html',relative) else None
def town_directory(body):
 # Only use explicit official result links, never guess prefixes.
 parser=DirectoryLinks();parser.feed(body)
 matches={};ambiguous=set();town_links=0
 for href,label in parser.links:
  label=norm(label)
  if not re.search(r'鄉[（(]?鎮[、，,）)]?市[）)]?長|鄉長|鎮長|區長|市長',label):continue
  page=official_page(href)
  if not page or page.startswith(('TC/','SC/','T1/','T2/','T3/')):continue
  code=page.split('/')[1][:5]
  # Require the exact township code from the official geographical list.
  for key,g in MAYOR_TOWNS.items():
   r=g[0]
   if r['parentDistrict']!='mayor:'+code:continue
   if norm(r['townOriginal']) not in label:continue
   if not re.search(r'鄉長|鎮長|區長|鄉[（(]?鎮[、，,）)]?市[）)]?長|市長',label):continue
   town_key=r['mapId']
   if town_key not in GROUP or GROUP[town_key][0]['category']!='town':continue
   # County + town code must match the documented page addressing, not the label alone.
   if page.split('/')[1][7:10]!=key.rsplit(':',1)[-1]:continue
   town_links+=1
   if town_key in matches and matches[town_key]!=page:ambiguous.add(town_key)
   matches[town_key]=page
 for key in ambiguous:matches.pop(key,None)
 return matches,{'town_links':town_links,'ambiguous':len(ambiguous),'official_links':sum(bool(official_page(a)) for a,_ in parser.links),'scripts':len(parser.scripts)}
def inspect_directory(body):
 pages,diag=town_directory(body)
 TOWN_PAGES.update(pages)
 DIRECTORY.update(state='reachable',checked_at=now().isoformat(),configured=len(TOWN_PAGES),**diag)
 print('CEC directory',json.dumps(DIRECTORY,ensure_ascii=False),flush=True)
def cec_name_match(row,observed):
 raw=candidate_name_token(row.get('nameOriginal',row['name']))
 token=candidate_name_token(observed)
 if token==raw:return True
 # 2026 Changhua district 8, no. 9: the official bulletin and official
 # live count use different spellings. Keep the bulletin roster and ID.
 # https://eebulletin.cec.gov.tw/115/09彰化縣/02縣議員/彰化縣第08選舉區.pdf
 return (row.get('districtId')=='council:10007:08' and row.get('number')==9
         and raw=='洪建興' and token=='洪健興')
def cec_parse(body,group):
 p=Tables();p.feed(body);txt=re.sub(r'\s+',' ',' '.join(p.all))
 # The result page title precedes its candidate table. Reject a different region or election.
 title_match=re.search(r'<b\b[^>]*>(.*?)</b>',body,re.I|re.S)
 if title_match:
  title=norm(re.sub(r'<[^>]*>','',title_match.group(1))).replace('縣','县').replace('區','区').replace('鄉','乡').replace('鎮','镇')
  city=norm(group[0].get('cecCityOriginal') or group[0].get('cityOriginal') or group[0].get('cityDisplay','')).replace('縣','县').replace('區','区')
  city=city.translate(str.maketrans({'東':'东','蘭':'兰','蓮':'莲','義':'义','雲':'云','縣':'县','門':'门','連':'连','澎':'澎'}));title=title.translate(str.maketrans({'東':'东','蘭':'兰','蓮':'莲','義':'义','雲':'云','縣':'县','門':'门','連':'连','澎':'澎'}))
  if city and '候選人得票數' in title and city not in title:raise ValueError('计票页面县市不符')
  cat=group[0].get('category')
  if '候選人得票數' in title and cat=='mayor' and not any(x in title for x in ('市長選舉','县長選舉')):raise ValueError('计票页面类别不符')
  if '候選人得票數' in title and cat=='council' and '議員選舉' not in title:raise ValueError('计票页面类别不符')
  if cat=='mayor' and '候選人在' in title:raise ValueError('县市长总票页面误返回乡镇数据')
  if cat=='town':
   raw=norm(re.sub(r'<[^>]*>','',title_match.group(1)))
   if not city or city not in title or norm(group[0].get('townOriginal','')) not in raw or not re.search(r'鄉長選舉|鎮長選舉|區長選舉|市長選舉|鄉鎮市長選舉',raw) or '候選人得票數' not in raw or '候選人在' in raw:raise ValueError('乡镇市区长计票页面地区/类别不符')
  if cat=='mayor-town':
   raw=norm(re.sub(r'<[^>]*>','',title_match.group(1)))
   expected_town=norm(group[0]['townOriginal'])
   if not city or city not in title or not any(x in title for x in ('市長選舉','县長選舉')) or '候選人' not in raw or expected_town not in raw:raise ValueError('县市长乡镇计票页面地区/类别不符')
 elif group[0].get('category') in ('mayor-town','town'):raise ValueError('乡镇计票页面缺少标题')

 mt=re.search(r'(?:資料更新時間|最後更新時間|更新時間|資料時間)\s*[:：]?\s*((?:(?:\d{4}[-/])?\d{1,2}[-/]\d{1,2})[ T]+\d{1,2}:\d{2}(?::\d{2})?(?:\+08:00)?)',txt)
 if not mt:raise ValueError('没有来源更新时间')
 dt=stamp(mt.group(1))
 m=re.search(r'已送[^0-9]{0,40}([0-9,]+)\s*/\s*([0-9,]+)',txt)
 if not m:raise ValueError('没有开票所进度')
 sent,total=map(number,m.groups())
 if not 0<sent<=total:raise ValueError('尚未有已回报投开票所')
 expected={r['number']:r for r in group};found={};marks={};mark_column=False
 if len(expected)!=len(group):raise ValueError('名单号次重复')
 for tab in p.tables:
  for i,h in enumerate(tab):
   h=list(map(norm,h))
   if not all(k in h for k in ('號次','姓名','得票數')):continue
   ix=[h.index(k) for k in ('號次','姓名','得票數')];mi=h.index('註記') if '註記' in h else None;mark_column=mi is not None
   for tr in tab[i+1:]:
    if len(tr)!=len(h):continue
    try:no=number(tr[ix[0]])
    except ValueError:continue
    r=expected.get(no)
    # CEC retains withdrawn ballot numbers as unnamed zero-vote placeholder rows.
    # Accept only a missing roster number with no identity, party, gender or mark.
    if not r and no>0 and not norm(tr[ix[1]]) and number(tr[ix[2]])==0 and all(not norm(tr[h.index(k)]) for k in ('性別','推薦之政黨','註記') if k in h):
     continue
    if not r or not cec_name_match(r,tr[ix[1]]) or no in found:raise ValueError('候选人号次/姓名不符')
    found[no]=number(tr[ix[2]])
    if mi is not None and norm(tr[mi]):marks[expected[no]['id']]=norm(tr[mi])
   break
 if set(found)!=set(expected):raise ValueError('候选人名单未完整匹配')
 return {'as_of':dt,'sent':sent,'total':total,'rows':{expected[n]['id']:v for n,v in found.items()},'marks':marks if sent==total else {},'marks_available':mark_column and sent==total}
def cec_stat_electorate(body,group,tally):
 # A result is accepted only from the exact district's official statistics
 # page and only when valid ballots reconcile to the complete candidate tally.
 p=Tables();p.feed(body)
 plain=norm(' '.join(p.all))
 title_match=re.search(r'<b\b[^>]*>(.*?)</b>',body,re.I|re.S)
 title=norm(re.sub(r'<[^>]*>','',title_match.group(1))) if title_match else plain[:300]
 if '選舉概況' not in title:raise ValueError('not an election statistics page')
 first=group[0];city=norm(first.get('cityOriginal') or first.get('cityDisplay',''))
 if city not in title:raise ValueError('statistics city mismatch')
 cat=first['category']
 if cat=='council':
  no=int(first['districtId'].rsplit(':',1)[-1])
  if '議員選舉' not in title or not re.search(r'第0*'+str(no)+r'選舉區',title):raise ValueError('statistics district mismatch')
 elif cat=='town':
  if norm(first['townOriginal']) not in title or not re.search(r'鄉長選舉|鎮長選舉|區長選舉|市長選舉|鄉鎮市長選舉',title):raise ValueError('statistics township mismatch')
 else:raise ValueError('unsupported statistics category')
 if tally.get('sent')!=tally.get('total') or not tally.get('total'):raise ValueError('incomplete tally')
 expected=sum(tally['rows'].values())
 def label(x):
  x=norm(x)
  if re.match(r'^選舉人(?:人)?(?:總)?數(?:[（(].*|[A-Z])?
 if urlsplit(url).netloc=='vote.cec.gov.tw' and upstream_delay()>0:raise urllib.error.URLError('upstream cooldown')
 req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json,text/html'})
 with urllib.request.urlopen(req,timeout=10) as r:
  if urlsplit(url).netloc=='vote.cec.gov.tw' and urlsplit(r.geturl()).netloc!='vote.cec.gov.tw':raise ValueError('官方页面重定向至非官方域名')
  b=r.read(4_000_001)
  if len(b)>4_000_000:raise ValueError('响应过大')
  return b.decode(r.headers.get_content_charset() or 'utf-8-sig')
def save(source,district,p):
 digest=hashlib.sha256(json.dumps({k:p.get(k) for k in ('sent','total','rows','marks','marks_available','media_calls','provenance','upstream','time_basis')},sort_keys=True).encode()).hexdigest()
 with LOCK,connect() as db:
  prev=db.execute('SELECT stamp,digest FROM snapshots WHERE source=? AND district=? ORDER BY stamp DESC,rowid DESC LIMIT 1',(source,district)).fetchone()
  last_check=db.execute('SELECT stamp FROM checks WHERE source=? AND district=?',(source,district)).fetchone()
  if (prev and prev[0]>p['as_of']) or (last_check and last_check[0]>p['as_of']):return 'stale'
  checked=now().isoformat()
  db.execute('INSERT INTO checks VALUES(?,?,?,?) ON CONFLICT(source,district) DO UPDATE SET checked=excluded.checked,stamp=MAX(checks.stamp,excluded.stamp)',(source,district,checked,p['as_of']))
  if prev and prev[1]==digest:return 'unchanged'
  db.execute('INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?,?)',(source,district,p['as_of'],checked,digest,json.dumps(p,ensure_ascii=False)))
  return 'saved'
# Rotate pending probes so a single late district cannot block other returns.
CURSORS={}
READY=set()
COLLECTION={}
LAST_OUTCOMES={}
POLL_ERRORS={}
def select_batch(category,items,limit):
 if not items:return []
 offset=CURSORS.get(category,0)%len(items)
 n=min(limit,len(items))
 batch=[items[(offset+i)%len(items)] for i in range(n)]
 CURSORS[category]=(offset+n)%len(items)
 return batch
CEC_SAMPLE_AT={}
TOWN_WORKING={}
TOWN_PATH_TRIES={}
def cec_sample(category,district,body,error):
 # Do not let routine no-return samples hide genuine roster mismatches.
 sample_key=(category,district,'roster') if '姓名不符' in str(error) or '名单未完整匹配' in str(error) else category
 if time.monotonic()-CEC_SAMPLE_AT.get(sample_key,-1000)<(300 if isinstance(sample_key,tuple) else 90):return
 CEC_SAMPLE_AT[sample_key]=time.monotonic()
 p=Tables();p.feed(body)
 txt=re.sub(r'\s+',' ',' '.join(p.all)).strip()
 print('CEC sample',json.dumps({'category':category,'district':district,'error':str(error),'bytes':len(body),'text':txt[:1800],'tail':txt[-700:],'headers':[tab[0] for tab in p.tables if tab][:5]},ensure_ascii=False),flush=True)
 if isinstance(sample_key,tuple):
  group=GROUP.get(district) or MAYOR_TOWNS.get(district) or []
  print('CEC roster mismatch',json.dumps({'district':district,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in group],'observed':[[row[0],row[1]] for tab in p.tables for row in tab if len(row)>=3 and re.fullmatch(r'\\d+',str(row[0]).strip())]},ensure_ascii=False)[:5000],flush=True)
def collect_category(category):
 items=list(MAYOR_TOWNS.items()) if category=='mayor-town' else [(k,g) for k,g in GROUP.items() if g[0]['category']==category and g[0].get('page')]
 if category=='town':
  # Directory discovered paths are used only with strict local title and roster validation.
  by_map={g[0]['mapId']:g[0] for g in MAYOR_TOWNS.values()}
  items=[(k,[{**r,'page':path,'townOriginal':by_map[k]['townOriginal'],'cecCityOriginal':by_map[k]['cecCityOriginal']} for r in GROUP[k]]) for k,path in {**TOWN_PROBE_PAGES,**TOWN_PAGES.copy()}.items() if k in GROUP and k in by_map]
 if not items:return 0
 def one(item):
  district,g=item
  body=None
  try:
   page=g[0]['page']
   if category=='town' and district not in TOWN_PAGES:
    original=TOWN_PROBE_PAGES.get(district,page)
    prefix='D2' if district.split(':')[1] in ('63000','65000','68000','66000','67000','64000') else 'D1'
    options=list(dict.fromkeys([original,original.replace('TD/',prefix+'/',1),original.replace('TD/',('D1' if prefix=='D2' else 'D2')+'/',1)]))
    page=TOWN_WORKING.get(district) or options[TOWN_PATH_TRIES.get(district,0)%len(options)]
    TOWN_PATH_TRIES[district]=TOWN_PATH_TRIES.get(district,0)+1
   body=fetch(SOURCES['cec']['url']+page)
   data=cec_parse(body,g)
   if category=='town':TOWN_WORKING[district]=page
   outcome=save('cec',district,data)
   return 'stale' if outcome=='stale' else 'ok'
  except urllib.error.HTTPError as e:
   if e.code in (429,503):upstream_pause(retry_delay(e.headers.get('Retry-After') if e.headers else None))
   return 'http_'+str(e.code)
  except (TimeoutError,urllib.error.URLError):return 'network'
  except ValueError as e:
   if body is not None:cec_sample(category,district,body,e)
   return 'invalid:'+str(e)[:90]
  except Exception as e:
   print('CEC collector:',category,district,type(e).__name__,str(e)[:120],flush=True)
   return 'error'
 # Small rotating probes until a valid result arrives. Then bounded batches.
 limit=(18 if category=='mayor-town' else 18 if category=='town' else 22 if category=='mayor' else 36) if category in READY else (22 if category=='mayor' else 18 if category=='council' else 12 if category=='town' else 6)
 # Preserve rotating fairness; prioritize unfinished races after the first validated cycle.
 # Resume prioritization immediately on restart when a persisted CEC snapshot exists.
 if category not in READY:
  with connect() as db:
   saved_ids={r[0] for r in db.execute("SELECT DISTINCT district FROM snapshots WHERE source='cec'")}
  if any(k in saved_ids for k,_ in items):READY.add(category)
 if category in READY:
  with connect() as db:
   recent=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY district) a ON s.rowid=a.id").fetchall()
  complete={d for d,p in recent if (lambda x:x['sent']==x['total'])(json.loads(p))}
  covered={d for d,_ in recent}
  missing=[x for x in items if x[0] not in covered]
  active=[x for x in items if x[0] in covered and x[0] not in complete]
  done=[x for x in items if x[0] in complete]
  # Prefer missing districts without starving unfinished or completed ones,
  # preserving the original bounded request budget and rotating fairness.
  if missing and (active or done):
   m=min(len(missing),max(1,limit//3))
   n=min(len(done),max(1,limit//6),limit-m) if done else 0
   a=min(len(active),limit-m-n)
   remaining=limit-m-n-a
   extra=min(len(missing)-m,remaining);m+=extra;remaining-=extra
   n+=min(len(done)-n,remaining)
   batch=select_batch(category+':missing',missing,m)+select_batch(category+':active',active,a)+select_batch(category+':done',done,n)
  elif active and done:
   n=min(len(done),max(1,limit//6))
   batch=select_batch(category+':active',active,limit-n)+select_batch(category+':done',done,n)
  else:batch=select_batch(category,items,limit)
 else:batch=select_batch(category,items,limit)
 with ThreadPoolExecutor(max_workers=1 if category in ('mayor-town','town') else 3) as ex: outcomes=list(ex.map(one,batch))
 count=outcomes.count('ok')
 if count:READY.add(category)
 observed=now().isoformat()
 for (district,_),outcome in zip(batch,outcomes):LAST_OUTCOMES[district]={'checked_at':observed,'outcome':outcome}
 with connect() as db:
  latest_rows=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY district) a ON s.rowid=a.id").fetchall()
 current={k:json.loads(v) for k,v in latest_rows}
 covered=sum(k in current for k,_ in items);completed=sum(k in current and current[k]['sent']==current[k]['total'] for k,_ in items)
 errors={x:outcomes.count(x) for x in set(outcomes)}
 COLLECTION[category]={'checked_at':observed,'districts':len(items),'checked':len(batch),'validated':count,'covered':covered,'complete':completed,'outcomes':errors}
 # Publish concise, exact gap IDs and progress to production logs for reconciliation.
 missing_ids=[k for k,_ in items if k not in current]
 incomplete=[{'district':k,'sent':current[k]['sent'],'total':current[k]['total'],'as_of':current[k]['as_of'],'last_outcome':LAST_OUTCOMES.get(k,{}).get('outcome')} for k,_ in items if k in current and current[k]['sent']!=current[k]['total']]
 COLLECTION[category]['missing_districts']=missing_ids
 COLLECTION[category]['incomplete_districts']=incomplete
 print('CEC',category,json.dumps(COLLECTION[category],ensure_ascii=False),flush=True)
 return count
def preflight():
 # Root only before polls open; never ingest pre-election votes.
 while now()<START:
  try:
   body=fetch(CEC_BASE)
   inspect_directory(body)
   PREFLIGHT.update(state='reachable',checked_at=now().isoformat(),message='计票入口可访问；正式票数尚未验证')
  except Exception as e:
   PREFLIGHT.update(state='unavailable',checked_at=now().isoformat(),message=type(e).__name__+': '+str(e)[:100])
  print('CEC preflight',json.dumps(PREFLIGHT,ensure_ascii=False),flush=True)
  delay=(START-now()).total_seconds()
  if delay<=0:break
  time.sleep(min(300,max(1,delay)))
def poll_category(category):
 start=START+datetime.timedelta(minutes=3) if category=='mayor-town' else START
 while now()<start:time.sleep(min(15,max(1,(start-now()).total_seconds())))
 failures=0;next_directory=0
 while now()<END:
  if upstream_delay()>0:
   time.sleep(min(30,max(1,upstream_delay())));continue
  if category=='town' and time.monotonic()>=next_directory:
   next_directory=time.monotonic()+300
   try:inspect_directory(fetch(CEC_BASE))
   except Exception as e:print('CEC directory unavailable',type(e).__name__,str(e)[:100],flush=True)
  if category=='town' and not (TOWN_PROBE_PAGES or TOWN_PAGES):time.sleep(300);continue
  try:
   # Give official county/council collectors priority if upstream is rate-limiting.
   if category in ('mayor-town','town') and any(k in COLLECTION.get(c,{}).get('outcomes',{}) for c in ('mayor','council') for k in ('http_429','http_503')):
    time.sleep(120);continue
   count=collect_category(category);diagnostic=COLLECTION.get(category,{})
   failures=0 if count else failures+1
   POLL_ERRORS[category]=failures
   if category=='mayor':
    STATE['cec']={'state':'ok' if count else ('degraded' if diagnostic.get('covered') else 'waiting'),'message':f'县市长本轮 {count} 个选区通过校验；累计 {diagnostic.get("covered",0)}/{diagnostic.get("districts",0)}','checked_at':now().isoformat()}
  except Exception as e:
   failures+=1;POLL_ERRORS[category]=failures
   print('CEC poll:',category,type(e).__name__,str(e)[:120],flush=True)
  diag=COLLECTION.get(category,{})
  if diag.get('districts',0)>0 and diag.get('complete')==diag['districts']:delay=300
  elif now()>=datetime.datetime(2026,11,29,12,tzinfo=TZ):delay=300
  elif failures:
   # A valid HTTP response with no ballots yet is normal during first returns.
   errors=diag.get('outcomes',{})
   waiting=bool(errors) and all(k.startswith('invalid:') for k in errors)
   delay=(30 if category in ('mayor','council') else 60) if waiting else min(300,30*2**min(3,failures-1))
  else:delay=60 if category=='mayor-town' else 45 if category=='mayor' else 20
  if category in ('mayor-town','town'):delay=max(delay,60)
  # Respect overload signals and never hammer an unavailable upstream.
  if any(k in diag.get('outcomes',{}) for k in ('http_429','http_503','http_403')):delay=max(delay,90)
  time.sleep(delay)
 if category=='mayor':STATE['cec']={'state':'finished','message':'采集时段结束，保留最后有效数据'}
MEDIA_DIAG={}
MEDIA_CONFIG=Path(os.environ.get('MEDIA_CONFIG_PATH',str(DB.parent/'media-feeds.json')))
KAIVOTE_MISMATCH_LOGGED=set()
def kaivote_parse(doc):
 # Real schema-2 envelope verified by production probe. Nested records are
 # accepted only when their geography, current timestamp and entire roster match.
 if not isinstance(doc,dict) or doc.get('schema')!=2:raise ValueError('未知开票网 schema')
 if doc.get('stage')=='prior' and not doc.get('generatedAt'):return {},{}
 if doc.get('stage') not in ('prior','count','counting','live','final','complete','completed','finished'):raise ValueError('非本届即时计票阶段')
 if doc.get('year') is not None and str(doc['year'])!='2026':raise ValueError('非2026年结果')
 if doc.get('voteDate') and str(doc['voteDate'])[:10]!='2026-11-28':raise ValueError('非本次投票日')
 generated=stamp(doc.get('generatedAt'))
 def get(obj,*keys):
  return next((obj[k] for k in keys if k in obj and obj[k] is not None),None)
 def token(v):
  return norm(v).translate(str.maketrans({'縣':'县','區':'区','鄉':'乡','鎮':'镇','東':'东','蘭':'兰','蓮':'莲','義':'义','雲':'云','門':'门','連':'连','園':'园','萬':'万','鳳':'凤','龜':'龟','龍':'龙','橋':'桥','豐':'丰'}))
 def equal(a,b):
  a,b=token(a),token(b)
  return a==b or (a.isdigit() and b.isdigit() and int(a)==int(b))
 groups={**GROUP,**MAYOR_TOWNS}
 geographic={g[0]['mapId']:g[0] for g in MAYOR_TOWNS.values()}
 def match(cat,key,g,context):
  parts=key.split(':');county=parts[1];row=g[0]
  ct=[county,row.get('cityOriginal'),row.get('cityDisplay'),row.get('cecCityOriginal')]
  if any(equal(x,key) for x in context):return True
  if cat in ('town','mayor-town') and any(equal(x,county+parts[-1][-3:]) for x in context):return True
  if not any(equal(x,v) for x in context for v in ct if v):return False
  if cat=='mayor':return True
  if cat=='council':
   n=parts[-1]
   if not n.isdigit():return False
   targets=[n,'第'+str(int(n))+'選區','第'+str(int(n))+'選舉區',row.get('district')]
  else:
   geo=row if cat=='mayor-town' else geographic.get(key,{})
   targets=[parts[-1][-3:],geo.get('townOriginal'),geo.get('townDisplay')]
  return any(equal(x,v) for x in context for v in targets if v)
 def candidate_rows(obj):
  for field in ('candidates','rows','results','candidateVotes','candidateResults','votes'):
   val=obj.get(field)
   if isinstance(val,list) and val and all(isinstance(x,dict) and get(x,'name','candidateName','cand_name','姓名') is not None for x in val):return val
   if isinstance(val,dict) and val and all(isinstance(x,dict) and get(x,'name','candidateName','cand_name','姓名') is not None for x in val.values()):return [{**x,'_key':k} for k,x in val.items()]
  return None
 def validate(obj,cands,g):
  expected={r['number']:r for r in g};votes={}
  for c in cands:
   no=number(get(c,'number','no','candNo','candidateNo','cand_no','號次','_key'));r=expected.get(no)
   name=get(c,'name','candidateName','cand_name','姓名')
   if not r or r['id'] in votes or (name is not None and not dual_name_match(g,r,name)) or (name is None and g[0]['category']!='mayor-town'):raise ValueError('候选人名单不符')
   votes[r['id']]=number(get(c,'votes','vote','voteCount','count','tks','得票數'))
  if set(votes)!={r['id'] for r in g}:raise ValueError('候选人名单不完整')
  sent=get(obj,'sent','received','reported','boxesSent','stationsReported','tbox_rcv');total=get(obj,'total','expected','boxesTotal','stationsTotal','tbox_tot')
  if isinstance(obj.get('stations'),dict):
   sent=obj['stations'].get('reported');total=obj['stations'].get('total')
  if sent is None and total is None:
   if not any(votes.values()):raise ValueError('尚无有效票数')
  elif sent is None or total is None:raise ValueError('回报进度字段不完整')
  else:
   sent,total=number(sent),number(total)
   if not 0<sent<=total:raise ValueError('尚无有效回报')
  ts=get(obj,'updatedAt','asOf','as_of','updated','record_time','timestamp')
  ts=stamp(ts) if ts is not None else generated
  if doc.get('stage')=='prior' and (ts is None or sent is None or not any(votes.values())):raise ValueError('选前状态未有实际回报')
  return {'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
 out={};bad={};seen=set()
 for field,cat in [('mayors','mayor'),('mayorTowns','mayor-town'),('council','council'),('townMayors','town')]:
  expected=[(k,g) for k,g in groups.items() if g[0]['category']==cat]
  def walk(obj,path=()):
   if isinstance(obj,list):
    for item in obj:walk(item,path)
   elif isinstance(obj,dict):
    ctx=path+tuple(str(obj[k]) for k in ('county','countyCode','city','cityCode','countyName','cityName','district','districtId','districtCode','districtNo','districtName','town','townCode','townName','township','townshipCode','area','areaCode','code','id','name') if isinstance(obj.get(k),(str,int)))
    cs=candidate_rows(obj)
    if cat=='mayor-town' and isinstance(obj.get('candidates'),list) and obj['candidates'] and all(isinstance(c,dict) and 'no' in c and 'votes' in c for c in obj['candidates']):
     cs=obj['candidates']
    if cs:
     matches=[(k,g) for k,g in expected if match(cat,k,g,ctx)]
     if len(matches)!=1:bad[field]=bad.get(field,0)+1;return
     k,g=matches[0]
     if k in seen:out.pop(k,None);bad[field]=bad.get(field,0)+1;return
     seen.add(k)
     try:
      if cat=='mayor-town':
       title=token(obj.get('title',''));geo=g[0];town=token(geo.get('townOriginal',''));city=token(geo.get('cecCityOriginal',''))
       if not town or town not in title or (city and city not in title) or '候選人得票數' not in title:raise ValueError('乡镇标题不匹配')
      out[k]=validate(obj,cs,g)
     except (ValueError,TypeError,KeyError) as e:
      bad[field]=bad.get(field,0)+1
      reason=str(e)
      if reason=='候选人名单不符' and k not in KAIVOTE_MISMATCH_LOGGED:
       KAIVOTE_MISMATCH_LOGGED.add(k)
       print('KAIVOTE roster mismatch',json.dumps({'district':k,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in g],'observed':[[get(c,'number','no','candNo','candidateNo','cand_no','號次','_key'),get(c,'name','candidateName','cand_name','姓名')] for c in cs]},ensure_ascii=False)[:5000],flush=True)
     return
    for k,v in obj.items():
     if isinstance(v,(dict,list)):walk(v,ctx+(str(k),))
  walk(doc.get(field,{}))
 return out,bad
def poll_kaivote():
 etag=None;last_full=0
 while now()<END:
  try:
   if time.monotonic()-last_full>=60:etag=None;last_full=time.monotonic()
   req=urllib.request.Request(SOURCES['kaivote']['url'],headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json','Cache-Control':'no-cache',**({'If-None-Match':etag} if etag else {})})
   with urllib.request.urlopen(req,timeout=12) as res:
    if urlsplit(res.geturl()).hostname not in ('kaivote.com','www.kaivote.com'):raise ValueError('非开票网域名')
    raw=res.read(12_000_001)
    if len(raw)>12_000_000:raise ValueError('响应过大')
    doc=json.loads(raw)
    def shape(x,depth=0):
     if depth>=9:return type(x).__name__
     if isinstance(x,dict):return {str(k):shape(v,depth+1) for k,v in list(x.items())[:8]}
     if isinstance(x,list):return [shape(x[0],depth+1)] if x else []
     return x if isinstance(x,(int,float,bool)) or x is None else str(x)[:100]
    try:rows,bad=kaivote_parse(doc)
    except (ValueError,TypeError,KeyError):
     print('KAIVOTE envelope',json.dumps({'stage':doc.get('stage'),'generatedAt':doc.get('generatedAt'),'sample':{k:shape(doc.get(k)) for k in ('mayors','mayorTowns','council','townMayors')}},ensure_ascii=False)[:14000],flush=True)
     raise
    valid=sum(save('kaivote',k,v)!='stale' for k,v in rows.items())
    diag={'checked_at':now().isoformat(),'state':'validated' if valid else 'no_valid_rows','bytes':len(raw),'keys':list(doc),'stage':doc.get('stage'),'valid':valid,'rejected':bad}
    if not valid:diag['sample']={k:shape(next(iter(doc.get(k,{}).values()),{}) if isinstance(doc.get(k),dict) else doc.get(k),0) for k in ('mayors','mayorTowns','council','townMayors')}
    MEDIA_DIAG['kaivote']=diag
    print('KAIVOTE',json.dumps(diag,ensure_ascii=False)[:12000],flush=True)
    STATE['kaivote']={'state':'ok' if valid else 'waiting','message':f'本轮 {valid} 个地区通过校验' if valid else '公开API可访问，等待有效票数','checked_at':diag['checked_at'],'provenance':'cec_republished'}
    etag=res.headers.get('ETag')
  except urllib.error.HTTPError as e:
   if e.code!=304:
    STATE['kaivote']={**STATE['kaivote'],'state':'degraded','message':'开票网接口异常，保留最后有效票数'}
    MEDIA_DIAG['kaivote']={'checked_at':now().isoformat(),'state':'error','http':e.code}
    print('KAIVOTE HTTP',e.code,flush=True)
    if e.code in (429,503):time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  except Exception as e:
   STATE['kaivote']={**STATE['kaivote'],'state':'degraded','message':'开票网接口或字段校验异常，保留最后有效票数'}
   MEDIA_DIAG['kaivote']={'checked_at':now().isoformat(),'state':'error','error':type(e).__name__,'message':str(e)[:100]}
   print('KAIVOTE error',type(e).__name__,str(e)[:100],flush=True)
  time.sleep(30 if now()>=START else min(60,max(1,(START-now()).total_seconds())))
def pts_parse(doc):
 # PTS 2026 public results feed: county code + official candidate ballot number.
 # Reject stale test snapshots and incomplete rosters; no synthetic zero filling.
 ts=stamp(doc.get('record_time'))
 counties=doc.get('counties')
 if not isinstance(counties,list):raise ValueError('县市集合无效')
 out={};seen=set();bad=0
 for c in counties:
  try:
   key='mayor:'+str(c['county'])
   if key not in MAYORS:raise ValueError('县市代码不符')
   if key in seen:out.pop(key,None);raise ValueError('重复县市')
   seen.add(key)
   group=MAYORS[key];expected={r['number']:r for r in group}
   sent,total=number(c['tbox_rcv']),number(c['tbox_tot'])
   if not 0<sent<=total:raise ValueError('尚无有效回报')
   votes={}
   for cand in c['candidates']:
    no=number(cand['cand_no']);r=expected.get(no)
    if not r or r['id'] in votes:raise ValueError('候选人号次不符')
    name=cand.get('cand_name') or cand.get('name')
    if name is not None and norm(name)!=norm(r.get('nameOriginal',r['name'])):raise ValueError('候选人姓名不符')
    votes[r['id']]=number(cand['tks'])
   if set(votes)!={r['id'] for r in group}:raise ValueError('候选人名单不完整')
   out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
  except (ValueError,TypeError,KeyError) as e:
   bad+=1
   if bad==1:print('PTS rejected sample',str(e),json.dumps(media.json_shape(c),ensure_ascii=False)[:1800],flush=True)
 return out,bad
PTS_PAGE='https://news.pts.org.tw/projects/2026-election/election/'
PTS_API='https://news.pts.org.tw/projects/2026-election/api/public/election/2026/'
def pts_get(url):
 if urlsplit(url).scheme!='https' or urlsplit(url).hostname!='news.pts.org.tw':raise ValueError('非公视域名')
 req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json,text/html,application/javascript'})
 with urllib.request.urlopen(req,timeout=12) as res:
  if urlsplit(res.geturl()).hostname!='news.pts.org.tw':raise ValueError('非公视域名')
  raw=res.read(3_000_001)
  if len(raw)>3_000_000:raise ValueError('响应过大')
 return raw.decode('utf-8-sig')
def pts_discover():
 body=pts_get(PTS_PAGE);parser=media.Assets();parser.feed(body)
 scripts=[urljoin(PTS_PAGE,u) for u in parser.urls if re.search(r'\.js(?:\?|$)',u) and urlsplit(urljoin(PTS_PAGE,u)).hostname=='news.pts.org.tw']
 candidates=set();contexts=[];queue=list(dict.fromkeys(scripts));seen=set()
 # Trace route module imports and runtime configuration, rather than guess endpoint names.
 for url,raw in [(PTS_PAGE,body)]:
  for m in re.finditer(r'(?i)(?:apiBase|baseURL|/api/public/election|runtimeConfig|electionApi)',raw):
   if len(contexts)<12:contexts.append({'url':url,'text':raw[max(0,m.start()-100):m.end()+180]})
 while queue and len(seen)<32:
  url=queue.pop(0)
  if url in seen:continue
  seen.add(url)
  try:raw=pts_get(url)
  except Exception as e:
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):raise
   continue
  for m in re.finditer(r'["\x27](\./[A-Za-z0-9_-]+\.js)["\x27]',raw):
   u=urljoin(url,m[1])
   if u not in seen and u not in queue:queue.append(u)
  for m in re.finditer(r'(?i)/api/public/election|(?:loadCouncil|fetchCouncil|councilResults|councilRoster|councilVotes|councilSummary|apiBase|mayors)[^;]{0,100}(?:fetch|json|/council|/mayors)|["\x27\x60][^"\x27\x60]{0,100}/(?:council|district|mayors|head|roster)[^"\x27\x60]{0,100}["\x27\x60]',raw):
   if len(contexts)<65:contexts.append({'url':url,'text':raw[max(0,m.start()-90):m.end()+160]})
  for m in re.finditer(r'(?i)(?:https://news\.pts\.org\.tw)?(?:/projects/2026-election)?/api/public/election/(?:2026/)?[a-z][a-z0-9_-]*',raw):
   u=m[0]
   if re.search(r'council|district',u,re.I):candidates.add(PTS_API+u.rstrip('/').split('/')[-1])
 print('PTS DISCOVERY',json.dumps({'scripts_checked':len(seen),'contexts':contexts,'candidates':sorted(candidates)},ensure_ascii=False)[:28000],flush=True)
 return candidates
def pts_council_parse(doc):
 # Same documented PTS election feed conventions; only accept explicit
 # county and district identifiers and full candidate rows.
 ts=stamp(doc.get('record_time'))
 counties=doc.get('counties')
 if not isinstance(counties,list):raise ValueError('议员县市集合无效')
 out={};seen=set();bad={}
 for c in counties:
  code=str(c.get('county',''))
  districts=c.get('districts')
  if not isinstance(districts,list):continue
  for d in districts:
   try:
    district=d.get('district') or d.get('district_no') or d.get('district_code') or d.get('elect_dist')
    if district is None:raise ValueError('缺少选区代码')
    key='council:'+code+':'+str(number(district)).zfill(2)
    g=GROUP[key]
    if key in seen:out.pop(key,None);raise ValueError('重复选区')
    seen.add(key)
    sent,total=number(d['tbox_rcv']),number(d['tbox_tot'])
    if not 0<sent<=total:raise ValueError('尚无有效回报')
    votes=media_mayor_rows(g,[{'no':x['cand_no'],'name':x.get('cand_name') or x.get('name'),'votes':x['tks']} for x in d['candidates']],'no','name','votes')
    out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
   except (ValueError,TypeError,KeyError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def poll_pts():
 council_url=None;next_discovery=0;pts_detail_cursor=0
 while now()<END:
  delay=60;counts={};bad={};checked=now().isoformat()
  try:
   doc=json.loads(pts_get(SOURCES['pts']['url']))
   rows,rejected=pts_parse(doc)
   counts['mayor']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['mayor']=rejected
   MEDIA_DIAG['pts']={'checked_at':checked,'state':'validated' if counts['mayor'] else 'no_valid_rows','valid':counts['mayor'],'rejected':rejected,'record_time':doc.get('record_time')}
   STATE['pts']={'state':'ok' if counts['mayor'] else 'waiting','message':f'本轮 {counts["mayor"]} 个县市有效回报','checked_at':checked,'provenance':'cec_republished'}
   print('PTS',json.dumps(MEDIA_DIAG['pts'],ensure_ascii=False),flush=True)
  except Exception as e:
   STATE['pts']={**STATE['pts'],'state':'degraded','message':'公视接口等待有效回报或校验异常'}
   print('PTS error',type(e).__name__,str(e)[:140],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
    time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  # Explicit public route found in PTS's CylyqOMV.js. Inspect actual schema before activating.
  if time.monotonic()>=next_discovery:
   try:
    for route in ('councils-v2/63000','mayors/63000'):
     doc=json.loads(pts_get(PTS_API+route))
     print('PTS VERIFIED ROUTE',route,json.dumps(media.json_shape(doc),ensure_ascii=False)[:15000],flush=True)
   except Exception as e:print('PTS VERIFIED ROUTE error',str(e)[:160],flush=True)
  try:
   if not council_url and time.monotonic()>=next_discovery:
    next_discovery=time.monotonic()+600
    candidates=set()
    try:candidates=pts_discover()
    except Exception as e:print('PTS DISCOVERY error',str(e)[:180],flush=True)
    # Read-only probes; only a verified full response may be activated.
    # Previous guessed endpoints returned 404; do not repeat them.
    for url in sorted(candidates)[:6]:
     try:
      doc=json.loads(pts_get(url))
      print('PTS COUNCIL PROBE',url,json.dumps(media.json_shape(doc),ensure_ascii=False)[:9000],flush=True)
      rows,rejected=pts_council_parse(doc)
      if rows:
       council_url=url
       counts['council']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['council']=rejected;break
     except Exception as e:
      print('PTS COUNCIL PROBE error',url,str(e)[:120],flush=True)
      if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
       delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));break
   elif council_url:
    doc=json.loads(pts_get(council_url));rows,rejected=pts_council_parse(doc)
    counts['council']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['council']=rejected
  except Exception as e:
   print('PTS COUNCIL error',str(e)[:160],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
  if counts.get('council'):
   MEDIA_DIAG['pts'].update(state='validated',valid=sum(counts.values()),categories=counts,council_url=council_url)
   STATE['pts'].update(state='ok',message=f'本轮县市长 {counts.get("mayor",0)}、议员 {counts["council"]} 个有效地区')
  print('PTS SYNC',json.dumps({'counts':counts,'rejected':bad,'council_url':council_url},ensure_ascii=False),flush=True)
  time.sleep(delay)
EBC_FEED='https://s3-ap-northeast-1.amazonaws.com/img.news.ebc.net.tw/vote2026/vote2026.json'
LTN_CHANNELS={'setn':'SET','tvbs':'TVBS','ltn':'CEC'}
LTN_CODES={2:'63000',3:'65000',4:'68000',5:'66000',6:'67000',7:'64000',21:'10017',22:'10018',10:'10004',11:'10005',18:'10015',17:'10002',24:'09020',25:'09007',12:'10007',13:'10008',14:'10009',23:'10020',15:'10010',16:'10013',19:'10014',20:'10016'}
def city_token(x):
 return norm(x).translate(str.maketrans({'縣':'县','園':'园','東':'东','蘭':'兰','義':'义','雲':'云','蓮':'莲','門':'门','連':'连','灣':'湾'}))
def candidate_name_token(name):
 # Only typographic equivalents; do not equate different given-name characters.
 value=norm(name).translate(str.maketrans({'黃':'黄','啓':'啟','豊':'豐','’':"'",'ʼ':"'",'‘':"'",'＇':"'"}))
 return re.sub(r'[·・‧•･．.]','',value)
def media_mayor_rows(group,cands,no_key,name_key,vote_key,allow_zero=False,name_match=None):
 expected={r['number']:r for r in group};votes={}
 if not isinstance(cands,list):raise ValueError('候选人集合无效')
 for c in cands:
  no=number(c[no_key]);r=expected.get(no)
  if not r or r['id'] in votes or not (name_match(group,r,c[name_key]) if name_match else candidate_name_token(c[name_key])==candidate_name_token(r.get('nameOriginal',r['name']))):raise ValueError('候选人号次/姓名不符')
  value=c.get(vote_key)
  if value is None or value=='':continue
  votes[r['id']]=number(value)
 if set(votes)!={r['id'] for r in group}:raise ValueError('候选人名单不完整')
 if not allow_zero and not any(votes.values()):raise ValueError('尚无实际票数')
 return votes
def ebc_parse(doc):
 ts=stamp(doc['update']);out={};bad={};seen=set()
 for area in doc['data']:
  for city in area['city']:
   try:
    name=city_token(city['city_name'])
    matches=[(k,g) for k,g in MAYORS.items() if name in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay','')))]
    if len(matches)!=1:raise ValueError('县市不匹配')
    key,g=matches[0]
    if key in seen:out.pop(key,None);raise ValueError('重复县市')
    seen.add(key)
    votes=media_mayor_rows(g,city['candidate'],'can_id','name','count')
    out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'independent'}
   except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def ltn_stamp(value):
 t=str(value or '').strip()
 if re.fullmatch(r'\d{10}',t):t='2026-'+t[:2]+'-'+t[2:4]+'T'+t[4:6]+':'+t[6:8]+':'+t[8:10]+'+08:00'
 elif re.fullmatch(r'\d{14}',t):t=t[:4]+'-'+t[4:6]+'-'+t[6:8]+'T'+t[8:10]+':'+t[10:12]+':'+t[12:14]+'+08:00'
 return stamp(t)
def ltn_partial_rows(cands,g,vote_key,observed,time_key=None):
 # Never fill missing candidates or combine partial snapshots across times.
 expected={r['number']:r for r in g};rows={};times={};seen=set()
 if not isinstance(cands,list):raise ValueError('候选人集合无效')
 for c in cands:
  no=number(c['Number']);r=expected.get(no)
  if not r or no in seen or candidate_name_token(c['Name'])!=candidate_name_token(r.get('nameOriginal',r['name'])):raise ValueError('候选人不符')
  seen.add(no)
  try:
   v=number(c.get(vote_key))
   t=ltn_stamp(c[time_key]) if time_key else stamp(observed)
  except (ValueError,KeyError,TypeError):continue
  rows[r['id']]=v;times[r['id']]=t
 if not rows or not any(rows.values()) or len(rows)==len(g):return None
 return {'as_of':max(times.values()),'rows':rows,'candidate_times':times,'expected':len(g),'partial':True,'provenance':'published_media','upstream':'LTN relay','time_basis':'source' if time_key else 'observed'}
def save_partial(source,key,p):
 if not p:return False
 with LOCK,connect() as db:
  prev=db.execute('SELECT stamp,payload FROM partial_tallies WHERE source=? AND district=?',(source,key)).fetchone()
  if prev:
   if prev[0]>p['as_of']:return False
   # An unchanged feed without publisher timestamps cannot imply new votes.
   old=json.loads(prev[1])
   if p['time_basis']=='observed' and p['rows']==old['rows']:return True
  db.execute('INSERT INTO partial_tallies VALUES(?,?,?,?) ON CONFLICT(source,district) DO UPDATE SET stamp=excluded.stamp,payload=excluded.payload',(source,key,p['as_of'],json.dumps(p,ensure_ascii=False)))
 return True
def ltn_collect_partials(doc,sid):
 n=0
 for code,cands in doc.get('data',{}).items():
  try:
   key='mayor:'+LTN_CODES[int(code)];g=MAYORS[key]
   n+=save_partial(sid,key,ltn_partial_rows(cands,g,'tvNum',now().isoformat(),'tvTime'))
  except (ValueError,KeyError,TypeError):continue
 return n
def ltn_parse(doc,sid):
 out={};bad={};data=doc['data']
 if not isinstance(data,dict):raise ValueError('县市集合无效')
 for code,cands in data.items():
  try:
   key='mayor:'+LTN_CODES[int(code)];g=MAYORS[key]
   votes=media_mayor_rows(g,cands,'Number','Name','tvNum')
   times=[ltn_stamp(c['tvTime']) for c in cands if number(c['tvNum'])>0]
   if not times:raise ValueError('缺少报票时间')
   out[key]={'as_of':max(times),'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
  except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def ltn_city_parse(doc,code):
 data=doc['data'];ts=ltn_stamp(data['CT_Time']);key='mayor:'+LTN_CODES[code];g=MAYORS[key]
 out={}
 for sid,ch in LTN_CHANNELS.items():
  try:
   cands=[{**c,'_votes':c.get('votes',{}).get(ch)} for c in data['candidates']]
   votes=media_mayor_rows(g,cands,'Number','Name','_votes')
   out[sid]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
  except (ValueError,TypeError,KeyError):continue
 return key,out
def poll_ltn_cities():
 codes=list(LTN_CODES);cursor=0
 while now()<END:
  # Shared city endpoint carries all three channels; one bounded rotation, not
  # three separate fetches. Never substitute zero for missing candidate returns.
  counts={};errors={};delay=30
  for _ in range(4):
   code=codes[cursor%len(codes)];cursor+=1
   try:
    url='https://vote2-dot-ltn-election.de.r.appspot.com/outer/mayorVote_1_'+str(code)+'.txt'
    doc=json.loads(media.get('ltn',url))
    key,rows=ltn_city_parse(doc,code)
    for sid in ('tvbs','setn'):
     if sid in rows:continue
     try:
      cands=[{**c,'_votes':c.get('votes',{}).get(LTN_CHANNELS[sid])} for c in doc['data']['candidates']]
      save_partial(sid,key,ltn_partial_rows(cands,MAYORS[key],'_votes',now().isoformat()))
     except (ValueError,KeyError,TypeError):pass
    for sid,p in rows.items():
     if save(sid,key,p)!='stale':counts[sid]=counts.get(sid,0)+1
   except Exception as e:
    name=type(e).__name__;errors[name]=errors.get(name,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
     delay=retry_delay(e.headers.get('Retry-After') if e.headers else None);break
  print('LTN CITY',json.dumps({'valid':counts,'errors':errors,'cursor':cursor},ensure_ascii=False),flush=True)
  time.sleep(delay)
def poll_published_media(sid):
 url=EBC_FEED if sid=='ebc' else 'https://vote2-dot-ltn-election.de.r.appspot.com/outer/tvVote_1_'+LTN_CHANNELS[sid]+'.txt'
 while now()<END:
  delay=30 if sid=='ebc' else 60
  try:
   raw=media.get(sid,url);doc=json.loads(raw.lstrip('\ufeff'))
   rows,bad=ebc_parse(doc) if sid=='ebc' else ltn_parse(doc,sid)
   partial_n=ltn_collect_partials(doc,sid) if sid in ('tvbs','setn') else 0
   n=sum(save(sid,k,v)!='stale' for k,v in rows.items());checked=now().isoformat()
   MEDIA_DIAG[sid]={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'rejected':bad,'url':url,'partial_valid':partial_n}
   STATE[sid]={'state':'ok' if n else 'waiting','message':f'本轮 {n} 个县市有效回报','checked_at':checked,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
   print('LIVE MEDIA',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
  except Exception as e:
   STATE[sid]={**STATE[sid],'state':'degraded','message':'公开报票接口暂时异常，保留有效数据'}
   print('LIVE MEDIA error',sid,type(e).__name__,str(e)[:160],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):delay=retry_delay(e.headers.get('Retry-After') if e.headers else None)
  time.sleep(delay)
UDN_BASE='https://udn.com/vote2026/api/'
UDN_CODES={'tpc':'63000','ntpc':'65000','tyh':'68000','tcc':'66000','tnh':'67000','khc':'64000','klc':'10017','hct':'10018','hch':'10004','mlh':'10005','hlh':'10015','ilh':'10002','kmc':'09020','lcc':'09007','chh':'10007','ntc':'10008','ylh':'10009','cic':'10020','cih':'10010','pth':'10013','tth':'10014','phc':'10016'}
def udn_parse(doc,observed):
 if not isinstance(doc,dict):raise ValueError('县市集合无效')
 out={};bad={}
 for code,c in doc.items():
  try:
   key='mayor:'+UDN_CODES[code];g=MAYORS[key]
   if city_token(c['city']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   sent,total=number(c['station']['active']),number(c['station']['total'])
   if not 0<sent<=total:raise ValueError('尚无回报')
   candidates=c['candidate']
   # UDN's public candidate.list carries separate source-specific tallies.
   # Only use a source present exactly once for EVERY candidate. Never mix
   # channels, infer absent votes, or silently label CEC data independent.
   upstream=None;provenance='published_media'
   if candidates and all(isinstance(cand.get('list'),list) for cand in candidates):
    maps=[]
    for cand in candidates:
     by_source={};duplicate=set()
     for item in cand['list']:
      label=str(item.get('source') or '').strip()
      if not label or item.get('votes') is None:continue
      if label in by_source:duplicate.add(label)
      by_source[label]=item['votes']
     for label in duplicate:by_source.pop(label,None)
     maps.append(by_source)
    shared=set.intersection(*(set(m) for m in maps))
    def source_rank(label):
     tag=label.casefold().replace(' ','')
     if tag in ('udn','聯合報','联合报','聯合新聞網','联合新闻网'):return 0
     if tag in ('cec','中選會','中选会','中央選舉委員會','中央选举委员会'):return 1
     return 2
    known=[label for label in shared if source_rank(label)<2]
    if not known:raise ValueError('未识别或不完整的同源票数')
    upstream=sorted(known,key=lambda label:(source_rank(label),label))[0]
    candidates=[{**cand,'_votes':m[upstream]} for cand,m in zip(candidates,maps)]
    provenance='cec_republished' if source_rank(upstream)==1 else 'published_media'
   else:
    candidates=[{**cand,'_votes':next((cand[k] for k in ('count','votes','voteCount','tickets') if k in cand),None)} for cand in candidates]
   votes=media_mayor_rows(g,candidates,'number','name','_votes')
   raw_time=c.get('updatedAt') or c.get('updateTime') or c.get('record_time')
   ts=stamp(raw_time) if raw_time else stamp(observed)
   out[key]={'as_of':ts,'sent':sent if provenance=='cec_republished' or upstream is None else None,'total':total if provenance=='cec_republished' or upstream is None else None,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,candidates,'number','udn'),'provenance':provenance,'upstream':upstream,'time_basis':'source' if raw_time else 'observed'}
  except (ValueError,TypeError,KeyError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def udn_city_parse(doc,code,observed):
 # Published application calls the mayor endpoint with city=.
 if isinstance(doc,dict) and isinstance(doc.get('candidate'),list):doc={code:doc}
 if not isinstance(doc,dict) or code not in doc:raise ValueError('县市详情结构不符')
 return udn_parse({code:doc[code]},observed)
def udn_town_parse(doc,code,observed):
 county=UDN_CODES[code];parent=MAYORS['mayor:'+county]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 ts=stamp(doc.get('updatedAt') or doc.get('updateTime') or observed)
 sent,total=number(doc['station']['active']),number(doc['station']['total'])
 if not 0<sent<=total:return {}
 out={};seen=set()
 for area in doc['area_list']:
  try:
   key='mayor-town:'+county+':'+str(area['district']).zfill(3);g=MAYOR_TOWNS[key]
   if key in seen:out.pop(key,None);continue
   seen.add(key)
   if city_token(area['desc']) not in (city_token(g[0]['townOriginal']),city_token(g[0]['townDisplay'])):continue
   votes=media_mayor_rows(g,area['candidates'],'number','name','votes')
   # County station totals are NOT township station totals.
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'published_media','time_basis':'source' if doc.get('updatedAt') or doc.get('updateTime') else 'observed'}
  except (ValueError,KeyError,TypeError):continue
 return out
def udn_complete_town_sum(doc,code,observed):
 # Use a single published county response, never combine cached rows across
 # times. Require every configured township and every candidate explicitly.
 county=UDN_CODES[code];key='mayor:'+county;parent=MAYORS[key]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 expected={k:g for k,g in MAYOR_TOWNS.items() if g[0]['parentDistrict']==key}
 if not expected or not isinstance(doc.get('area_list'),list) or len(doc['area_list'])!=len(expected):raise ValueError('乡镇覆盖不完整')
 totals={r['id']:0 for r in parent};seen=set()
 for area in doc['area_list']:
  k='mayor-town:'+county+':'+str(area['district']).zfill(3);g=expected.get(k)
  if not g or k in seen or city_token(area['desc']) not in (city_token(g[0]['townOriginal']),city_token(g[0]['townDisplay'])):raise ValueError('乡镇标识不符')
  seen.add(k)
  rows=media_mayor_rows(g,area['candidates'],'number','name','votes',allow_zero=True)
  for rid,v in rows.items():totals[rid]+=v
 if seen!=set(expected) or not any(totals.values()):raise ValueError('尚无完整有效县市票数')
 raw_time=doc.get('updatedAt') or doc.get('updateTime')
 return key,{'as_of':stamp(raw_time or observed),'sent':None,'total':None,'rows':totals,'marks':{},'marks_available':False,'provenance':'published_media','upstream':'UDN township subtotals','time_basis':'source' if raw_time else 'observed','aggregation':'complete_same_response_townships','townships':len(seen)}
def save_udn_town_sum(key,p):
 # Do not replace a direct county result with a computed subtotal.
 with LOCK,connect() as db:
  prev=db.execute("SELECT payload FROM snapshots WHERE source='udn' AND district=? ORDER BY stamp DESC,rowid DESC LIMIT 1",(key,)).fetchone()
  if prev and json.loads(prev[0]).get('aggregation')!='complete_same_response_townships':return 'direct_preferred'
 return save('udn',key,p)
def explicit_media_calls(group,cands,no_key,kind):
 # Only actual publisher declarations, not leading status or inferred seat allocation.
 expected={r['number']:r['id'] for r in group};out={}
 for c in cands:
  if kind=='cti':
   declared=c.get('status')=='elected' and c.get('sourceMark')=='V' and c.get('declarationSource') in ('self','cec')
  elif kind=='udn':declared=c.get('stamp_elected') is True
  else:declared=False
  if declared:out[expected[number(c[no_key])]]='◎'
 return out
def dual_name_match(group,row,observed):
 # Some publishers omit the romanized portion of a registered dual name.
 # Accept only an exact Han-name prefix, with a wholly Latin suffix in the
 # registered name, unique among candidates in the same district.
 raw=row.get('nameOriginal',row['name']);token=candidate_name_token(observed)
 if token==candidate_name_token(raw):return True
 def short_name(r):
  full=candidate_name_token(r.get('nameOriginal',r['name']))
  m=re.fullmatch(r"([\u3400-\u9fff\U00020000-\U000323af]+)([A-Za-z\u00c0-\u024f\u0300-\u036f'\-]+)",full)
  return m.group(1) if m else full
 return token==short_name(row) and sum(short_name(r)==token for r in group)==1
def udn_council_name_match(group,row,observed):
 raw=row.get('nameOriginal',row['name']);token=candidate_name_token(observed)
 # Explicit spelling variant confirmed in live UDN data.
 if row.get('number')==4 and raw=='戴瑋姗' and token=='戴瑋姍':return True
 return dual_name_match(group,row,observed)
UDN_COUNCIL_MISMATCH_LOGGED=set()
def udn_council_parse(doc,code,observed):
 county=UDN_CODES[code];parent=MAYORS['mayor:'+county]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 raw_time=doc.get('updatedAt') or doc.get('updateTime');ts=stamp(raw_time or observed)
 if not isinstance(doc.get('area_list'),list):raise ValueError('议员选区集合无效')
 out={};seen=set();bad={}
 for area in doc['area_list']:
  key=None;g=None
  try:
   match=re.fullmatch(re.escape(code)+r'(\d{1,3})',str(area['code']),re.I)
   if not match:raise ValueError('议员选区代码不符')
   key='council:'+county+':'+str(int(match[1])).zfill(2);g=GROUP[key]
   if key in seen:out.pop(key,None);raise ValueError('重复选区')
   seen.add(key)
   if g[0]['category']!='council':raise ValueError('选举类别不符')
   sent,total=number(area['station']['active']),number(area['station']['total'])
   if not 0<sent<=total:raise ValueError('尚无有效回报')
   votes=media_mayor_rows(g,area['candidates'],'number','name','votes',name_match=udn_council_name_match)
   out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,area['candidates'],'number','udn'),'provenance':'published_media','upstream':'UDN council detail','time_basis':'source' if raw_time else 'observed'}
  except (ValueError,KeyError,TypeError,AttributeError) as e:
   bad[str(e)]=bad.get(str(e),0)+1
   if str(e) in ('候选人号次/姓名不符','候选人名单不完整') and key and g and isinstance(area,dict):
    expected=[[r['number'],r.get('nameOriginal',r['name'])] for r in g]
    observed_rows=[[c.get('number'),c.get('name')] for c in area.get('candidates',[]) if isinstance(c,dict)] if isinstance(area.get('candidates'),list) else []
    marker=(key,str(e),json.dumps(observed_rows,ensure_ascii=False))
    if marker not in UDN_COUNCIL_MISMATCH_LOGGED:
     UDN_COUNCIL_MISMATCH_LOGGED.add(marker)
     print('UDN council roster mismatch',json.dumps({'district':key,'reason':str(e),'expected':expected,'observed':observed_rows},ensure_ascii=False)[:5000],flush=True)
 return out,bad
def udn_batch_codes(codes,cursor,limit=8):
 if not codes:return [],cursor
 batch=[codes[(cursor+i)%len(codes)] for i in range(min(limit,len(codes)))]
 return batch,cursor+len(batch)
def poll_udn():
 cursor=0;council_cursor=0;round_no=0;codes=list(UDN_CODES)
 while now()<END:
  delay=45;n=0;town_n=0;sum_n=0;council_n=0;council_errors={};sum_errors={};bad={};detail_errors={};county_valid=[];rate_limited=False
  # Summary endpoint is frequently leader-only. Failure must not block the
  # independently working township detail feed.
  try:
   doc=json.loads(media.get('udn',UDN_BASE+'votecounting'))
   rows,bad=udn_parse(doc,now().isoformat())
   n=sum(save('udn',k,p)!='stale' for k,p in rows.items())
  except Exception as e:
   bad[str(e)[:100]]=1
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
    delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True
  # Replace four fruitless per-city summary requests with four useful detail
  # requests: eight instead of four counties, same normal request budget.
  batch,_=udn_batch_codes(codes,cursor)
  if not rate_limited:
   for code in batch:
    cursor+=1
    try:
     payload=json.loads(media.get('udn',UDN_BASE+'votecounting_mayor?city='+code))
     observed=now().isoformat()
     town_n+=sum(save('udn',k,p)!='stale' for k,p in udn_town_parse(payload,code,observed).items())
     try:
      key,p=udn_complete_town_sum(payload,code,observed)
      if save_udn_town_sum(key,p) in ('saved','unchanged'):
       sum_n+=1;county_valid.append(UDN_CODES[code])
     except (ValueError,KeyError,TypeError) as e:sum_errors[str(e)]=sum_errors.get(str(e),0)+1
    except Exception as e:
     reason=('HTTP '+str(e.code)) if isinstance(e,urllib.error.HTTPError) else str(e)[:100]
     detail_errors[reason]=detail_errors.get(reason,0)+1
     if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
      delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True;break
   # Verified public council endpoint, bounded to eleven counties per round; two rounds cover every county.
   if not rate_limited:
    council_batch,_=udn_batch_codes(codes,council_cursor,11)
    for code in council_batch:
     council_cursor+=1
     try:
      payload=json.loads(media.get('udn',UDN_BASE+'votecounting_member?city='+code))
      rows,rejected=udn_council_parse(payload,code,now().isoformat())
      council_n+=sum(save('udn',k,p)!='stale' for k,p in rows.items())
      for reason,num in rejected.items():council_errors[reason]=council_errors.get(reason,0)+num
     except Exception as e:
      reason=str(e)[:120];council_errors[reason]=council_errors.get(reason,0)+1
      if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
       delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True;break
  checked=now().isoformat()
  with connect() as db:
   covered=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'mayor:%'").fetchone()[0]
   towns=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'mayor-town:%'").fetchone()[0]
   councils=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'council:%'").fetchone()[0]
  with connect() as db:
   council_reported={r[0] for r in db.execute("SELECT DISTINCT district FROM snapshots WHERE source='udn' AND district LIKE 'council:%'")}
  missing_council=sorted(k for k,g in GROUP.items() if k.startswith('council:') and k not in council_reported)
  valid=n+sum_n+town_n+council_n
  MEDIA_DIAG['udn']={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'direct_valid':n,'town_valid':town_n,'complete_town_sum_valid':sum_n,'complete_town_sum_rejected':sum_errors,'rejected':bad,'detail_errors':detail_errors,'county_codes':county_valid,'covered_mayors':covered,'covered_towns':towns,'council_valid':council_n,'council_rejected':council_errors,'covered_councils':councils,'missing_council_districts':missing_council,'rate_limited':rate_limited,'url':UDN_BASE+'votecounting_mayor'}
  STATE['udn']={'state':'ok' if valid and not rate_limited else 'degraded','message':f'累计 {covered}/22 县市、{towns}/368 乡镇细分、{councils}/221 议员选区；本轮县市汇总 {sum_n}、乡镇 {town_n}、议员 {council_n}' + ('；上游限流，退避重试' if rate_limited else ''),'checked_at':checked,'provenance':'published_media'}
  print('UDN SYNC',json.dumps(MEDIA_DIAG['udn'],ensure_ascii=False),flush=True)
  round_no+=1
  time.sleep(delay)
VOCO_BASE='https://news.vocofm.com/voco-election-data.php?p='
VOCO_MISMATCH_LOGGED=set()
def voco_parse(doc,part):
 if doc.get('part')!=part or doc.get('stage') not in ('live','count','final','complete','completed') or doc.get('stale') is not False:raise ValueError('非有效开票数据')
 ts=stamp(doc['updatedAt']);out={};bad={}
 def store(key,g,cands,race,upstream):
  votes=media_mayor_rows(g,cands,'no','name','votes')
  sent=number(race['s']['reported']);total=number(race['s']['total'])
  if total and not 0<=sent<=total:raise ValueError('回报进度不符')
  if upstream=='CEC' and not 0<sent<=total and part=='council':raise ValueError('尚无有效回报')
  if not total:sent=total=None
  out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'mixed' if part=='mayors' else 'cec_republished','upstream':upstream}
 for county,entry in doc['counties'].items():
  if part=='mayors':
   try:
    key='mayor:'+county;g=MAYORS[key];names=doc['names'][county];src=doc['src'][county]
    if src not in ('CEC','TVBS','SET','EBC'):raise ValueError('未识别票数来源')
    cands=[{'no':k,'name':names[k],'votes':val} for k,val in entry['c'].items()]
    store(key,g,cands,entry,src)
   except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
  else:
   for district,race in entry.items():
    try:
     matches=[(k,g) for k,g in GROUP.items() if g[0]['category']=='council' and k.split(':')[1]==county and k.split(':')[-1].isdigit() and int(k.split(':')[-1])==int(district)]
     if len(matches)!=1:raise ValueError('选区不匹配')
     key,g=matches[0]
     cands=[{'no':c[0],'name':c[1],'votes':c[3]} for c in race['c']]
     # CEC's official bulletin names #9 洪建興; this publisher prints 洪健興.
     # Scope this documented spelling correction to the one race and ballot.
     if key=='council:10007:08':
      for c in cands:
       if str(c['no'])=='9' and c['name']=='洪健興':c['name']='洪建興'
     store(key,g,cands,race,'CEC')
    except (ValueError,KeyError,TypeError,IndexError) as e:
     bad[str(e)]=bad.get(str(e),0)+1
     marker=(county,str(district))
     if '号次/姓名不符' in str(e) and marker not in VOCO_MISMATCH_LOGGED and len(matches)==1:
      VOCO_MISMATCH_LOGGED.add(marker)
      print('VOCO roster mismatch',json.dumps({'district':key,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in g],'observed':[[c[0],c[1]] for c in race['c'] if isinstance(c,list) and len(c)>=2]},ensure_ascii=False)[:3500],flush=True)
 return out,bad
def poll_voco():
 while now()<END:
  delay=60;counts={};bad={};urls=[]
  for part in ('mayors','council'):
   try:
    url=VOCO_BASE+part;doc=json.loads(media.get('voco',url))
    rows,reject=voco_parse(doc,part)
    counts[part]=sum(save('voco',k,v)!='stale' for k,v in rows.items());bad[part]=reject;urls.append(url)
   except Exception as e:
    bad[part]={'error':str(e)[:120]}
    if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
     delay=retry_delay(e.headers.get('Retry-After') if e.headers else None);break
  n=sum(counts.values());checked=now().isoformat()
  MEDIA_DIAG['voco']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'categories':counts,'rejected':bad,'url':VOCO_BASE+'mayors','urls':urls}
  STATE['voco']={'state':'ok' if n else 'waiting','message':f'县市长 {counts.get("mayors",0)} · 议员 {counts.get("council",0)} 个有效地区','checked_at':checked,'provenance':'mixed'}
  print('VOCO LIVE',json.dumps(MEDIA_DIAG['voco'],ensure_ascii=False),flush=True)
  time.sleep(delay)
# CNA's own published sheets-api.js specifies this public, election-specific
# Google Visualization endpoint and the A-D candidate fields. No credentials.
CNA_SHEET='1ojqORzDl--J7KK0PeJGede-g2yz026D0BrzixKozJ4o'
CNA_GIDS=dict(zip(('63000','65000','68000','66000','67000','64000','10017','10004','10018','10005','10007','10008','10009','10010','10020','10013','10002','10015','10014','10016','09020','09007'),(0,1312828917,6432247,1267105506,1360744506,672681357,1022968606,1503087550,1315092678,106650817,1907566750,430737134,1294513341,1986244949,576517213,1902162957,1641044648,565167687,1121064582,660561465,352931208,1282096937)))
def cna_parse(raw,county,observed):
 # GViz is a JSONP envelope; parse JSON only, never execute JavaScript.
 match=re.search(r'google\.visualization\.Query\.setResponse\s*\((.*)\)\s*;?\s*$',raw,re.S)
 if not match:raise ValueError('CNA 非有效 GViz 响应')
 doc=json.loads(match.group(1))
 if doc.get('status')!='ok':raise ValueError('CNA 试算表未回传资料')
 table=doc['table'];cols=[str(c.get('label') or '').strip() for c in table['cols']]
 if len(cols)<4 or not all(re.search(pattern,label) for pattern,label in zip((r'號次|号次',r'姓名',r'政黨|政党',r'得票|票數|票数'),cols[:4])):raise ValueError('CNA 表头不符')
 key='mayor:'+county;group=MAYORS[key];cands=[]
 for row in table['rows']:
  cells=row.get('c') or []
  def val(i):return cells[i].get('v') if i<len(cells) and isinstance(cells[i],dict) else None
  def whole(v):return int(v) if type(v)==float and v>=0 and v.is_integer() and v<=2**53-1 else v
  if val(0) is None or not val(1):continue
  if str(val(1)).strip() in ('合計','總計','合计','总计'):continue
  cands.append({'number':whole(val(0)),'name':val(1),'votes':whole(val(3))})
 votes=media_mayor_rows(group,cands,'number','name','votes')
 return key,{'as_of':stamp(observed),'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'published_media','time_basis':'observed'}
CNA_CALL_URL='https://www.cna.com.tw/news/aipl/202611285005.aspx'
class CNACallSections(HTMLParser):
 def __init__(self):
  super().__init__(convert_charrefs=True);self.heading=None;self.sections=[];self.current=None
 def handle_starttag(self,tag,attrs):
  if tag=='h2':self.heading=[]
  if tag in ('script','style'):self.hidden=getattr(self,'hidden',0)+1
 def handle_endtag(self,tag):
  if tag=='h2' and self.heading is not None:
   self.current=[''.join(self.heading).strip(),[]];self.sections.append(self.current);self.heading=None
  if tag in ('script','style'):self.hidden=max(0,getattr(self,'hidden',0)-1)
 def handle_data(self,data):
  if getattr(self,'hidden',0):return
  if self.heading is not None:self.heading.append(data)
  elif self.current is not None and data.strip():self.current[1].append(data.strip())
def cna_call_parse(body):
 if '2026/11/28' not in body or '九合一' not in body:raise ValueError('中央社文章日期/类别不符')
 p=CNACallSections();p.feed(body)
 by_city={}
 for key,g in MAYORS.items():
  for name in (g[0].get('cityOriginal',''),g[0].get('cityDisplay','')):
   if name:by_city[city_token(name)]=key
 seen=set();out={}
 for heading,chunks in p.sections:
  key=by_city.get(city_token(heading))
  if not key:continue
  if key in seen:raise ValueError('中央社县市标题重复')
  seen.add(key)
  # Only the explicit self-declaration label, not biographies, leads or headline mentions.
  flags=[i for i,t in enumerate(chunks) if re.fullmatch(r'自行宣布當選(?:[（(][^）)]{1,30}[）)])?',t)]
  if not flags:continue
  if len(flags)!=1:raise ValueError('中央社当选标签重复')
  before={candidate_name_token(t) for t in chunks[:flags[0]]}
  matches=[r for r in MAYORS[key] if candidate_name_token(r.get('nameOriginal',r['name'])) in before]
  if len(matches)!=1:raise ValueError('中央社宣布当选姓名不唯一 '+key)
  out[key]=matches[0]['id']
 if seen!=set(MAYORS):raise ValueError('中央社县市名单不完整 '+str(len(seen)))
 return out
def save_cna_calls(calls,observed):
 # Independent of vote totals: even a county with no numeric snapshot may have a reported declaration.
 with LOCK,connect() as db:
  db.execute("DELETE FROM news_calls WHERE source='cna'")
  db.executemany('INSERT INTO news_calls VALUES(?,?,?,?,?)',[('cna',key,rid,observed,CNA_CALL_URL) for key,rid in calls.items()])
def poll_cna_calls():
 # Seed only the four declarations verified in CNA's 18:20 article, without inventing vote counts.
 seed={'mayor:10017':'謝國樑','mayor:10005':'鍾東錦','mayor:09020':'陳玉珍','mayor:09007':'王忠銘'}
 with LOCK,connect() as db:
  if not db.execute("SELECT 1 FROM news_calls WHERE source='cna' LIMIT 1").fetchone():
   for key,name in seed.items():
    matches=[r for r in MAYORS[key] if candidate_name_token(r.get('nameOriginal',r['name']))==candidate_name_token(name)]
    if len(matches)==1:db.execute('INSERT OR IGNORE INTO news_calls VALUES(?,?,?,?,?)',('cna',key,matches[0]['id'],'2026-11-28T18:20:00+08:00',CNA_CALL_URL))
 while now()<END:
  delay=60
  try:
   calls=cna_call_parse(media.get('cna',CNA_CALL_URL))
   # A valid complete page can retract earlier declarations; avoid replacing
   # a populated page with a wholly empty cached pre-count response.
   if calls:save_cna_calls(calls,now().isoformat())
   print('CNA CALLS',json.dumps({'valid':len(calls),'districts':list(calls),'url':CNA_CALL_URL},ensure_ascii=False),flush=True)
  except Exception as e:
   print('CNA CALLS error',type(e).__name__,str(e)[:180],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
  time.sleep(delay)
def poll_cna():
 cursor=0;failures=0;counties=list(CNA_GIDS)
 while now()<END:
  if now()<START:time.sleep(30);continue
  valid=0;errors={};delay=45;checked=now().isoformat()
  for _ in range(6):
   county=counties[cursor%len(counties)];cursor+=1
   try:
    from urllib.parse import urlencode
    url='https://docs.google.com/spreadsheets/d/'+CNA_SHEET+'/gviz/tq?'+urlencode({'gid':CNA_GIDS[county],'headers':1,'tq':'select *','tqx':'out:json'})
    req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/javascript, application/json'})
    with urllib.request.urlopen(req,timeout=9) as res:
     if urlsplit(res.geturl()).hostname!='docs.google.com':raise ValueError('CNA 非公开试算表地址')
     raw=res.read(750001)
     if len(raw)>750000:raise ValueError('CNA 响应过大')
    key,p=cna_parse(raw.decode('utf-8-sig'),county,now().isoformat())
    valid+=save('cna',key,p)!='stale'
    failures=0
   except Exception as e:
    error=('HTTP '+str(e.code)) if isinstance(e,urllib.error.HTTPError) else str(e)[:100]
    errors[error]=errors.get(error,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (401,403,429,503):
     failures+=1;delay=max(retry_delay(e.headers.get('Retry-After') if e.headers else None),min(600,45*2**min(4,failures)));break
   time.sleep(1)
  MEDIA_DIAG['cna']={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'errors':errors,'cursor':cursor,'time_basis':'observed'}
  STATE['cna']={**STATE['cna'],'state':'ok' if valid else 'waiting','message':f'本轮 {valid} 个县市有效回报；时间为采集时间','checked_at':checked,'provenance':'published_media'}
  print('CNA LIVE',json.dumps(MEDIA_DIAG['cna'],ensure_ascii=False),flush=True)
  time.sleep(delay)
NEWTALK_FEED='https://backendapi.newtalk.tw/api/v1/elections/2026-local/mayors/results/all'
def newtalk_parse(doc):
 if doc.get('status') is not True:raise ValueError('媒体接口未成功')
 result=doc['result'];meta=result['meta']
 if meta.get('eventCode')!='2026-local' or meta.get('eventStatus') not in ('running','final'):raise ValueError('非正式开票状态')
 cities=result['cities']
 if not isinstance(cities,list) or len(cities)>22:raise ValueError('县市集合无效')
 out={};bad={};seen=set()
 for c in cities:
  try:
   code=str(c['areaCode']);key='mayor:'+code;g=MAYORS[key]
   if c['contestCode']!='mayor-'+code or city_token(c['areaName']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   if key in seen:out.pop(key,None);raise ValueError('重复县市')
   seen.add(key)
   snapshot=c.get('snapshotId')
   if c.get('isStale') is not False or c.get('health')!='healthy' or c.get('contestStatus') not in ('running','final') or snapshot is None or snapshot=='':raise ValueError('尚无有效快照')
   ts=stamp(c['sourceUpdatedAt'])
   opts=c['options']
   if not isinstance(opts,list) or c['summary']['candidateCount']!=len(opts) or any(o.get('optionType')!='candidate' for o in opts):raise ValueError('名单结构不符')
   votes=media_mayor_rows(g,opts,'ballotNumber','candidateName','votes')
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished','upstream':'CEC','time_basis':'source'}
  except (ValueError,TypeError,KeyError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def poll_newtalk():
 while now()<END:
  delay=60;checked=now().isoformat()
  try:
   doc=json.loads(media.get('newtalk',NEWTALK_FEED))
   rows,bad=newtalk_parse(doc)
   n=sum(save('newtalk',k,v)!='stale' for k,v in rows.items())
   hint=doc['result']['meta'].get('recommendedPollSeconds')
   if type(hint)==int and hint>0:delay=max(60,hint)
   # A publisher-marked stale snapshot must not refresh our last-good data.
   # Report a degraded state even when the underlying HTTP request succeeds.
   health_counts={}
   for c in doc['result']['cities']:
    tag=str(c.get('contestStatus'))+' / '+str(c.get('health'))+' / stale='+str(c.get('isStale'))
    health_counts[tag]=health_counts.get(tag,0)+1
   MEDIA_DIAG['newtalk']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'rejected':bad,'publisher_health':health_counts,'url':NEWTALK_FEED}
   STATE['newtalk']={'state':'ok' if n else 'degraded','message':f'本轮 {n} 个县市有效回报' if n else '上游暂无有效新快照，保留最后通过校验的票数','checked_at':checked,'provenance':'cec_republished'}
  except Exception as e:
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
   MEDIA_DIAG['newtalk']={'checked_at':checked,'state':'error','error':str(e)[:150],'url':NEWTALK_FEED}
   STATE['newtalk']={**STATE['newtalk'],'state':'degraded','message':'接口异常，保留最后有效票数','checked_at':checked}
  print('NEWTALK LIVE',json.dumps(MEDIA_DIAG['newtalk'],ensure_ascii=False),flush=True)
  time.sleep(delay)
CTI_BASE='https://ctinews.com/election/live'
def cti_state(body):
 # Nuxt serializes its public state as a devalue reference table. Decode only
 # the known election state, never execute scripts or decode the static roster.
 m=re.search(r'<script\b[^>]*\bid=["\x27]__NUXT_DATA__["\x27][^>]*>(.*?)</script>',body,re.S|re.I)
 if not m:raise ValueError('中天页面缺少实时状态')
 a=json.loads(m.group(1))
 if not isinstance(a,list) or not 2<=len(a)<=100000:raise ValueError('中天状态结构无效')
 memo={};active=set()
 def decode(i,depth=0):
  if type(i)!=int or not 0<=i<len(a) or depth>80:raise ValueError('中天状态引用无效')
  if i in memo:return memo[i]
  if i in active:raise ValueError('中天状态循环引用')
  active.add(i);v=a[i]
  if isinstance(v,dict):out={k:decode(j,depth+1) for k,j in v.items()}
  elif isinstance(v,list):
   if v and isinstance(v[0],str):
    if v[0] in ('Reactive','ShallowReactive','Ref','ShallowRef') and len(v)==2:out=decode(v[1],depth+1)
    else:raise ValueError('中天实时状态含未知类型')
   else:out=[decode(j,depth+1) for j in v]
  else:out=v
  active.remove(i);memo[i]=out;return out
 # Only follow the state pointer, not the whole app (which includes unrelated sets).
 root=a[1]
 if not isinstance(root,dict) or 'state' not in root:raise ValueError('中天页面根结构不符')
 state=decode(root['state'])
 live=state.get('$slive')
 if not isinstance(live,dict):raise ValueError('中天尚无实时数据')
 # The publisher displays its actual tally update time in Taipei local time.
 # Use this same SSR response's explicit time rather than the settings clock.
 displayed=re.search(r'更新時間\s*[:：]\s*<time\b[^>]*>\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s*</time>',body)
 if displayed:live={**live,'_display_time':displayed[1]}
 return live
def cti_parse_state(live,category,county=None):
 # Locate explicit settings and reported race objects in the live state alone.
 def walk(x):
  if isinstance(x,dict):
   yield x
   for v in x.values():yield from walk(v)
  elif isinstance(x,list):
   for v in x:yield from walk(v)
 objects=list(walk(live))
 settings=[x for x in objects if all(k in x for k in ('mode','phase','updatedAt'))]
 if len(settings)!=1:raise ValueError('中天缺少唯一实时设置')
 cfg=settings[0];mode=str(cfg['mode']).lower();phase=str(cfg['phase']).lower()
 # Accept only explicitly live/real operating modes, never demo, replay or test.
 if mode not in ('live','real','production','official','manual','normal','counting','actual') or any(x in mode+' '+phase for x in ('demo','mock','test','simulat','replay','preview','practice')):raise ValueError('中天非已验证正式报票模式: '+mode+' / '+phase)
 try:ts=stamp(live.get('_display_time') or cfg['updatedAt'])
 except ValueError as e:raise ValueError(str(e)+'; 中天时间='+str(cfg['updatedAt'])[:80]+'; 页面时间='+str(live.get('_display_time'))[:80])
 out={};bad={};seen={}
 for x in objects:
  if not all(k in x for k in ('raceId','reported','candidates','county','progress')):continue
  try:
   rid=x['raceId'];m=re.fullmatch(r'mayor-(\d{5})' if category=='mayor' else r'councilor-(\d{5})-(\d{1,3})',rid)
   if not m:continue
   code=m[1]
   if county and code!=county:continue
   key='mayor:'+code if category=='mayor' else 'council:'+code+':'+m[2].zfill(2)
   g=GROUP[key]
   if str(x['county']['code'])!=code or city_token(x['county']['name']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   if x['reported'] is not True:raise ValueError('尚无有效回报')
   c=x['candidates']
   if not isinstance(c,list) or any(type(y.get('votes'))!=int or y['votes']<0 for y in c):raise ValueError('候选人票数不完整')
   votes=media_mayor_rows(g,c,'no','name','votes')
   # The published progress.counted is total candidate votes, not precincts.
   if number(x['progress']['counted'])!=sum(votes.values()):raise ValueError('候选人合计与发布总票不符')
   if key in seen:
    if seen[key]!=votes:out.pop(key,None);raise ValueError('同页重复选区票数冲突')
    continue
   seen[key]=votes
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,c,'no','cti'),'provenance':'published_media','upstream':'CTI live page','time_basis':'source'}
  except (ValueError,KeyError,TypeError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad,{'mode':mode,'phase':phase,'updated_at':ts,'settings_time':str(cfg['updatedAt'])[:80],'time_basis':'displayed' if live.get('_display_time') else 'settings'}
def poll_cti():
 codes=[k.split(':')[1] for k in MAYORS];cursor=0
 while now()<END:
  delay=60;counts={};bad={};metadata={}
  jobs=[('mayor',None,CTI_BASE+'?region=%E5%85%AD%E9%83%BD&tab=mayor')]
  # Four county pages per round, reusing the source's own route convention.
  for _ in range(4):
   code=codes[cursor%len(codes)];cursor+=1
   jobs.append(('council',code,CTI_BASE+'/map/councilor/'+code))
  for category,code,url in jobs:
   try:
    live=cti_state(media.get('cti',url))
    rows,reject,meta=cti_parse_state(live,category,code)
    metadata[category]=meta
    counts[category]=counts.get(category,0)+sum(save('cti',k,p)!='stale' for k,p in rows.items())
    for k,v in reject.items():bad[k]=bad.get(k,0)+v
   except Exception as e:
    error=str(e)[:180];bad[error]=bad.get(error,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
     delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));break
   time.sleep(1)
  n=sum(counts.values());checked=now().isoformat()
  MEDIA_DIAG['cti']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'categories':counts,'rejected':bad,'metadata':metadata,'url':CTI_BASE}
  STATE['cti']={'state':'ok' if n else 'degraded','message':f'本轮县市长 {counts.get("mayor",0)}、议员 {counts.get("council",0)} 个有效地区' if n else '中天暂未返回通过校验的实时票数','checked_at':checked,'provenance':'published_media'}
  print('CTI LIVE',json.dumps(MEDIA_DIAG['cti'],ensure_ascii=False),flush=True)
  time.sleep(delay)
def poll_media(sid):
 if sid=='cti':return poll_cti()
 if sid=='newtalk':return poll_newtalk()
 if sid=='cna':return poll_cna()
 if sid=='voco':return poll_voco()
 if sid=='udn':return poll_udn()
 if sid in ('ebc','setn','tvbs','ltn'):
  return poll_published_media(sid)
 # Separate per-source worker: a failed media connection never blocks CEC.
 next_probe=0;failures=0
 while now()<END:
  try:
   cfg=media.read_config(MEDIA_CONFIG,sid)
   if not cfg:
    if sid in media.LANDING and time.monotonic()>=next_probe:
     next_probe=time.monotonic()+600
     url=media.LANDING[sid]
     try:
      details=media.inspect_public(sid)
      MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'discovery_only',**details}
      print('MEDIA discovery',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
     except Exception as e:
      MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'page_unavailable','error':type(e).__name__}
    time.sleep(60);continue
   if now()<START:
    time.sleep(min(60,max(1,(START-now()).total_seconds())));continue
   body=media.get(sid,cfg['url']);rows,bad=media.normalize(body,cfg,GROUP,stamp,number,norm)
   valid=0
   for key,value in rows.items():
    if save(sid,key,value)!='stale':valid+=1
   checked=now().isoformat()
   MEDIA_DIAG[sid]={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'rejected':bad,'provenance':cfg['provenance']}
   if valid:
    STATE[sid]={'state':'ok','message':f'本轮 {valid} 个选区有效回报','checked_at':checked,'provenance':cfg['provenance']}
    failures=0
   else:failures+=1
   print('MEDIA',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
  except Exception as e:
   failures+=1;MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'error','error':type(e).__name__,'message':str(e)[:100]}
   print('MEDIA',sid,type(e).__name__,str(e)[:100],flush=True)
   if STATE[sid]['state']!='unconfigured':STATE[sid]={**STATE[sid],'state':'degraded','message':'来源异常，保留最后有效票数'}
   if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
    time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  time.sleep(min(300,30*2**min(3,failures)) if failures else 30)
def coverage_audit(items):
 # Compare only complete candidate rosters, against official completed counting.
 expected={**GROUP,**MAYOR_TOWNS}
 labels={}
 for k,g in expected.items():
  r=g[0]
  labels[k]=(r.get('cityDisplay','')+' · '+r.get('townDisplay','')) if k in MAYOR_TOWNS else r.get('district',k)
 for k in MAYOR_TOWN_UNMATCHED:labels['unmatched:'+k]='区划未匹配 '+k
 keys={c:[k for k,g in GROUP.items() if g[0]['category']==c] for c in ('mayor','council','town')}
 keys['mayor-town']=list(MAYOR_TOWNS)+['unmatched:'+k for k in MAYOR_TOWN_UNMATCHED]
 valid={}
 for sid,k,body in items:
  if k not in expected:continue
  p=json.loads(body);rows=p.get('rows',{})
  if set(rows)=={r['id'] for r in expected[k]} and all(type(v)==int and v>=0 for v in rows.values()):valid[sid,k]=p
 def complete(p):return bool(p and type(p.get('total'))==int and p['total']>0 and p.get('sent')==p['total'])
 out={}
 for sid in SOURCES:
  if sid in ('tvbs','setn'):continue
  audit={}
  for cat,ks in keys.items():
   if cat=='mayor-town' and sid not in ('cec','kaivote','udn'):continue
   got=[k for k in ks if (sid,k) in valid]
   missing=[{'id':k,'name':labels[k]} for k in ks if (sid,k) not in valid]
   same=[];different=[];pending=0
   if sid!='cec':
    for k in got:
     official=valid.get(('cec',k))
     if not complete(official):pending+=1;continue
     own=valid[sid,k]
     if own['rows']==official['rows']:same.append(k)
     else:different.append({'id':k,'name':labels[k],'source_complete':complete(own)})
   audit[cat]={'total':len(ks),'reported':len(got),'complete':sum(complete(valid[sid,k]) for k in got),'missing':missing,'same':len(same),'different':different,'awaiting_official':pending}
  out[sid]=audit
 return out
BACKUP_STATUS={'state':'pending'}
def backup_database():
 directory=DB.parent/'backups';directory.mkdir(exist_ok=True)
 # A consistent online SQLite backup, rotating two slots on the existing volume.
 slot=int(now().timestamp()//(3600 if now()<END else 86400))%2
 dest=directory/f'warroom-{slot}.sqlite';temp=directory/f'warroom-{slot}.tmp'
 size=DB.stat().st_size
 if shutil.disk_usage(directory).free<max(32*1024*1024,size*2):raise OSError('insufficient backup disk space')
 if temp.exists():temp.unlink()
 try:
  with connect() as src:
   target=sqlite3.connect(temp)
   try:
    src.backup(target,pages=256,sleep=.05)
    if target.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('backup integrity check failed')
   finally:target.close()
  os.replace(temp,dest)
 finally:
  if temp.exists():temp.unlink()
 BACKUP_STATUS.update(state='ok',last_success=now().isoformat(),size_bytes=dest.stat().st_size)
 print('DATABASE BACKUP OK',dest.name,dest.stat().st_size,flush=True)
def backup_loop():
 while True:
  try:backup_database()
  except Exception as e:
   BACKUP_STATUS.update(state='error');print('DATABASE BACKUP ERROR',type(e).__name__,str(e)[:150],flush=True)
  time.sleep(3600 if now()<END else 86400)
def latest_uncached():
 with connect() as db:
  items=db.execute("SELECT s.source,s.district,s.payload FROM snapshots s JOIN (SELECT source,district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY source,district) a ON s.rowid=a.id").fetchall()
  checks={(s,d):(checked,stamp) for s,d,checked,stamp in db.execute('SELECT source,district,checked,stamp FROM checks')}
  partials=db.execute('SELECT source,district,payload FROM partial_tallies').fetchall()
  calls=db.execute('SELECT source,district,candidate,stamp,url FROM news_calls').fetchall()
  electorates={g:(n,v,u) for g,n,v,u in db.execute('SELECT district,electorate,valid_votes,url FROM official_electorates')}
 result={s:{**x,**STATE[s],'data':{}} for s,x in SOURCES.items()}
 for s,d,p in items:
  if s in result and d in GROUP:
   item=json.loads(p)
   if (s,d) in checks:item['checked_at'],item['source_updated_at']=checks[s,d]
   if s=='cec' and d in electorates:
    n,v,u=electorates[d]
    if item.get('sent')==item.get('total') and sum(item.get('rows',{}).values())==v:item.update(electorate=n,electorate_source=u)
   result[s]['data'][d]=item
 for sid,d,p in partials:
  if sid in result and d in GROUP:result[sid].setdefault('partial_data',{})[d]=json.loads(p)
 for sid,d,rid,ts,url in calls:
  if sid in result and d in GROUP:result[sid].setdefault('news_calls',{}).setdefault(d,{})[rid]={'as_of':ts,'url':url,'kind':'self_declared'}
 result['cec']['collection']={k:dict(v) for k,v in COLLECTION.copy().items()}
 result['cec']['preflight']=dict(PREFLIGHT)
 result['cec']['collector_failures']=dict(POLL_ERRORS)
 result['cec']['directory']=dict(DIRECTORY)
 for sid,diag in MEDIA_DIAG.copy().items():
  if sid in result:result[sid]['diagnostic']=dict(diag)
 # Persisted source rows remain selectable after restart even before the next poll.
 # Per-source persisted freshness: last successful validation vs actual source timestamp.
 # Observed timestamps are not evidence that a publisher has refreshed its vote feed.
 for sid,x in result.items():
  own=[(checked,source_stamp) for (src,d),(checked,source_stamp) in checks.items() if src==sid]
  latest_check=max((a for a,b in own),default=None)
  source_times=[p.get('source_updated_at') or p.get('as_of') for p in x['data'].values() if p.get('time_basis')!='observed']
  source_times=[t for t in source_times if t]
  with WORKER_LOCK:
   worker=dict(WORKER_STATUS.get(sid if sid in ('kaivote','pts') else 'mayor' if sid=='cec' else 'media:'+sid,{}))
  x['sync']={'last_validated_at':latest_check,'last_published_at':max(source_times,default=None),'worker':worker,'validated_regions':len(own)}
 # Expose diagnostics without treating an HTTP response as a fresh tally.
 for sid,x in result.items():
  if sid=='cec':continue
  diag=x.get('diagnostic',{})
  if diag.get('errors',{}).get('HTTP 429') and not diag.get('valid'):
   x.update(state='degraded',message='上游限流，保留最后有效票数')
 result['cec']['upstream_cooldown_seconds']=int(upstream_delay())
 for sid in ('cec',):
  result[sid]['mayor_town_coverage']={'configured':len(MAYOR_TOWNS),'unmatched':len(MAYOR_TOWN_UNMATCHED),'validated':sum(s==sid and d in MAYOR_TOWNS for s,d,_ in items)}
 result['cec']['coverage']={c:{'configured':sum(1 for g in GROUP.values() if g[0]['category']==c and g[0].get('page')),'total':sum(1 for g in GROUP.values() if g[0]['category']==c)} for c in ('mayor','council','town')}
 result['cec']['coverage']['town']['configured']=len({**TOWN_PROBE_PAGES,**TOWN_PAGES})
 result['cec']['coverage']['town']['directory_confirmed']=len(TOWN_PAGES)
 result['cec']['coverage']['town']['historical_format_probes']=len(TOWN_PROBE_PAGES)
 return {'server_time':now().isoformat(),'sources':result,'coverage_audit':coverage_audit(items),'phase':'before_count' if now()<START else 'counting' if now()<END else 'archive','backup':dict(BACKUP_STATUS)}
def latest():
 with CACHE_LOCK:
  if LATEST_CACHE['payload'] is None or time.monotonic()-LATEST_CACHE['at']>=3:
   payload=latest_uncached()
   raw=json.dumps(payload,ensure_ascii=False,separators=(',',':')).encode()
   LATEST_CACHE.update(at=time.monotonic(),payload=payload,json=raw,gzip=gzip.compress(raw,compresslevel=3))
  return LATEST_CACHE['payload']
def mayor_town_latest(county,source='cec'):
 parent='mayor:'+county
 keys=MAYOR_TOWNS if county=='all' else {k:g for k,g in MAYOR_TOWNS.items() if g[0]['parentDistrict']==parent}
 if county!='all' and parent not in MAYORS:raise ValueError('unknown county')
 pattern='mayor-town:%' if county=='all' else 'mayor-town:'+county+':%'
 with connect() as db:
  rows=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source=? AND district LIKE ? GROUP BY district) a ON s.rowid=a.id",(source,pattern)).fetchall()
  checks={d:(c,s) for d,c,s in db.execute("SELECT district,checked,stamp FROM checks WHERE source=? AND district LIKE ?",(source,pattern))}
 out={}
 for key,body in rows:
  if key not in keys:continue
  item=json.loads(body);g=keys[key][0]
  item.update(name=g['townDisplay'],map_id=g['mapId'],parent_district=g['parentDistrict'])
  if key in checks:item['checked_at'],item['source_updated_at']=checks[key]
  # No local mayor winner status: these are geographical subdivisions only.
  item.pop('marks',None);item.pop('marks_available',None)
  out[g['mapId']]=item
 return {'source':source,'category':'mayor-town','county':county,'configured':len(keys),'validated':len(out),'data':out}
class Handler(BaseHTTPRequestHandler):
 def reply(self,obj,typ='application/json; charset=utf-8',status=200,cache='no-store',precompressed=None):
  b=obj if isinstance(obj,bytes) else json.dumps(obj,ensure_ascii=False,separators=(',',':')).encode()
  encoded='gzip' in self.headers.get('Accept-Encoding','').lower() and len(b)>2048
  if encoded:b=precompressed if precompressed is not None else gzip.compress(b,compresslevel=3)
  self.send_response(status);self.send_header('Content-Type',typ);self.send_header('Content-Length',str(len(b)));self.send_header('Cache-Control',cache);self.send_header('Vary','Accept-Encoding');self.send_header('X-Content-Type-Options','nosniff')
  if encoded:self.send_header('Content-Encoding','gzip')
  self.end_headers()
  try:self.wfile.write(b)
  except (BrokenPipeError,ConnectionResetError):pass
 def do_GET(self):
  u=urlsplit(self.path);q=parse_qs(u.query)
  if u.path=='/health':
   running={k:v.is_alive() for k,v in THREADS.items()}
   collecting=now()<END
   dead=[k for k,v in running.items() if not v] if collecting else []
   with WORKER_LOCK:workers={k:dict(v) for k,v in WORKER_STATUS.items()}
   return self.reply({'ok':True,'collectors_ok':not dead,'worker_status':workers,'dead_collectors':dead,'phase':'before_count' if now()<START else 'counting' if collecting else 'archive','candidates':len(ROSTER),'collectors':running,'collection':COLLECTION.copy(),'preflight':dict(PREFLIGHT),'directory':dict(DIRECTORY)})
  if u.path=='/api/latest':
   latest()
   with CACHE_LOCK:raw,compressed=LATEST_CACHE['json'],LATEST_CACHE['gzip']
   return self.reply(raw,precompressed=compressed)
  if u.path=='/api/roster':return self.reply(ROSTER_PUBLIC,cache='public, max-age=300')
  if u.path=='/api/mayor-towns':
   county=q.get('county',[''])[0]
   if county!='all' and (not re.fullmatch(r'\d{5}',county) or 'mayor:'+county not in MAYORS):return self.reply({'error':'invalid county'},status=400)
   source=q.get('source',['cec'])[0]
   if source!='cec':return self.reply({'error':'invalid source'},status=400)
   return self.reply(mayor_town_latest(county,source))
  if u.path=='/api/history':
   s=q.get('source',[''])[0];d=q.get('district',[''])[0]
   if s not in SOURCES or d not in GROUP:return self.reply({'error':'invalid query'},status=400)
   with connect() as db: rows=db.execute('SELECT payload FROM snapshots WHERE source=? AND district=? ORDER BY stamp,rowid',(s,d)).fetchall()
   return self.reply([json.loads(r[0]) for r in rows])
  if re.fullmatch(r'/maps/\d{5}\.json',u.path):
   path=ROOT/u.path.lstrip('/')
   if path.is_file():return self.reply(path.read_bytes(),cache='public, max-age=3600')
   return self.reply({'error':'not found'},status=404)
  if u.path=='/party-emblems.js':return self.reply((ROOT/'party-emblems.js').read_bytes(),'application/javascript; charset=utf-8',cache='public, max-age=3600')
  if u.path in ('/','/index.html'):return self.reply((ROOT/'index.html').read_bytes(),'text/html; charset=utf-8')
  return self.reply({'error':'not found'},status=404)
ROSTER_PUBLIC=json.dumps([{k:v for k,v in row.items() if not k.endswith('Original')} for row in ROSTER],ensure_ascii=False,separators=(',',':')).encode()
def supervised_worker(name,target,args=()):
 failures=0
 while now()<END:
  started=time.monotonic()
  with WORKER_LOCK:WORKER_STATUS[name]={'state':'running','started_at':now().isoformat(),'restarts':failures}
  try:
   target(*args)
   if now()>=END:break
   reason='worker returned before end of collection'
  except Exception as e:
   reason=type(e).__name__+': '+str(e)[:150]
  # Long-running workers that crash once should not inherit excessive backoff.
  failures=1 if time.monotonic()-started>600 else failures+1
  delay=min(300,15*2**min(4,failures-1))
  with WORKER_LOCK:WORKER_STATUS[name]={'state':'retrying','restarts':failures,'error':reason,'retry_after_seconds':delay,'checked_at':now().isoformat()}
  print('WORKER RECOVERY',name,reason,'retry',delay,flush=True)
  time.sleep(delay)
 with WORKER_LOCK:WORKER_STATUS[name]={'state':'finished','checked_at':now().isoformat(),'restarts':failures}
def start_worker(name,target,args=()):
 th=threading.Thread(target=supervised_worker,args=(name,target,args),name=name,daemon=True)
 THREADS[name]=th;th.start()
if __name__=='__main__':
 threading.Thread(target=backup_loop,daemon=True,name='database-backup').start()
 threading.Thread(target=preflight,daemon=True).start()
 for category in ('mayor','council','mayor-town','town'):start_worker(category,poll_category,(category,))
 start_worker('official-electorates',poll_official_electorates)
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','8080'))),Handler).serve_forever()
,x):return 'electorate'
  if re.match(r'^有效票(?:數)?(?:[（(].*|[A-Z])?
 if urlsplit(url).netloc=='vote.cec.gov.tw' and upstream_delay()>0:raise urllib.error.URLError('upstream cooldown')
 req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json,text/html'})
 with urllib.request.urlopen(req,timeout=10) as r:
  if urlsplit(url).netloc=='vote.cec.gov.tw' and urlsplit(r.geturl()).netloc!='vote.cec.gov.tw':raise ValueError('官方页面重定向至非官方域名')
  b=r.read(4_000_001)
  if len(b)>4_000_000:raise ValueError('响应过大')
  return b.decode(r.headers.get_content_charset() or 'utf-8-sig')
def save(source,district,p):
 digest=hashlib.sha256(json.dumps({k:p.get(k) for k in ('sent','total','rows','marks','marks_available','media_calls','provenance','upstream','time_basis')},sort_keys=True).encode()).hexdigest()
 with LOCK,connect() as db:
  prev=db.execute('SELECT stamp,digest FROM snapshots WHERE source=? AND district=? ORDER BY stamp DESC,rowid DESC LIMIT 1',(source,district)).fetchone()
  last_check=db.execute('SELECT stamp FROM checks WHERE source=? AND district=?',(source,district)).fetchone()
  if (prev and prev[0]>p['as_of']) or (last_check and last_check[0]>p['as_of']):return 'stale'
  checked=now().isoformat()
  db.execute('INSERT INTO checks VALUES(?,?,?,?) ON CONFLICT(source,district) DO UPDATE SET checked=excluded.checked,stamp=MAX(checks.stamp,excluded.stamp)',(source,district,checked,p['as_of']))
  if prev and prev[1]==digest:return 'unchanged'
  db.execute('INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?,?)',(source,district,p['as_of'],checked,digest,json.dumps(p,ensure_ascii=False)))
  return 'saved'
# Rotate pending probes so a single late district cannot block other returns.
CURSORS={}
READY=set()
COLLECTION={}
LAST_OUTCOMES={}
POLL_ERRORS={}
def select_batch(category,items,limit):
 if not items:return []
 offset=CURSORS.get(category,0)%len(items)
 n=min(limit,len(items))
 batch=[items[(offset+i)%len(items)] for i in range(n)]
 CURSORS[category]=(offset+n)%len(items)
 return batch
CEC_SAMPLE_AT={}
TOWN_WORKING={}
TOWN_PATH_TRIES={}
def cec_sample(category,district,body,error):
 # Do not let routine no-return samples hide genuine roster mismatches.
 sample_key=(category,district,'roster') if '姓名不符' in str(error) or '名单未完整匹配' in str(error) else category
 if time.monotonic()-CEC_SAMPLE_AT.get(sample_key,-1000)<(300 if isinstance(sample_key,tuple) else 90):return
 CEC_SAMPLE_AT[sample_key]=time.monotonic()
 p=Tables();p.feed(body)
 txt=re.sub(r'\s+',' ',' '.join(p.all)).strip()
 print('CEC sample',json.dumps({'category':category,'district':district,'error':str(error),'bytes':len(body),'text':txt[:1800],'tail':txt[-700:],'headers':[tab[0] for tab in p.tables if tab][:5]},ensure_ascii=False),flush=True)
 if isinstance(sample_key,tuple):
  group=GROUP.get(district) or MAYOR_TOWNS.get(district) or []
  print('CEC roster mismatch',json.dumps({'district':district,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in group],'observed':[[row[0],row[1]] for tab in p.tables for row in tab if len(row)>=3 and re.fullmatch(r'\\d+',str(row[0]).strip())]},ensure_ascii=False)[:5000],flush=True)
def collect_category(category):
 items=list(MAYOR_TOWNS.items()) if category=='mayor-town' else [(k,g) for k,g in GROUP.items() if g[0]['category']==category and g[0].get('page')]
 if category=='town':
  # Directory discovered paths are used only with strict local title and roster validation.
  by_map={g[0]['mapId']:g[0] for g in MAYOR_TOWNS.values()}
  items=[(k,[{**r,'page':path,'townOriginal':by_map[k]['townOriginal'],'cecCityOriginal':by_map[k]['cecCityOriginal']} for r in GROUP[k]]) for k,path in {**TOWN_PROBE_PAGES,**TOWN_PAGES.copy()}.items() if k in GROUP and k in by_map]
 if not items:return 0
 def one(item):
  district,g=item
  body=None
  try:
   page=g[0]['page']
   if category=='town' and district not in TOWN_PAGES:
    original=TOWN_PROBE_PAGES.get(district,page)
    prefix='D2' if district.split(':')[1] in ('63000','65000','68000','66000','67000','64000') else 'D1'
    options=list(dict.fromkeys([original,original.replace('TD/',prefix+'/',1),original.replace('TD/',('D1' if prefix=='D2' else 'D2')+'/',1)]))
    page=TOWN_WORKING.get(district) or options[TOWN_PATH_TRIES.get(district,0)%len(options)]
    TOWN_PATH_TRIES[district]=TOWN_PATH_TRIES.get(district,0)+1
   body=fetch(SOURCES['cec']['url']+page)
   data=cec_parse(body,g)
   if category=='town':TOWN_WORKING[district]=page
   outcome=save('cec',district,data)
   return 'stale' if outcome=='stale' else 'ok'
  except urllib.error.HTTPError as e:
   if e.code in (429,503):upstream_pause(retry_delay(e.headers.get('Retry-After') if e.headers else None))
   return 'http_'+str(e.code)
  except (TimeoutError,urllib.error.URLError):return 'network'
  except ValueError as e:
   if body is not None:cec_sample(category,district,body,e)
   return 'invalid:'+str(e)[:90]
  except Exception as e:
   print('CEC collector:',category,district,type(e).__name__,str(e)[:120],flush=True)
   return 'error'
 # Small rotating probes until a valid result arrives. Then bounded batches.
 limit=(18 if category=='mayor-town' else 18 if category=='town' else 22 if category=='mayor' else 36) if category in READY else (22 if category=='mayor' else 18 if category=='council' else 12 if category=='town' else 6)
 # Preserve rotating fairness; prioritize unfinished races after the first validated cycle.
 # Resume prioritization immediately on restart when a persisted CEC snapshot exists.
 if category not in READY:
  with connect() as db:
   saved_ids={r[0] for r in db.execute("SELECT DISTINCT district FROM snapshots WHERE source='cec'")}
  if any(k in saved_ids for k,_ in items):READY.add(category)
 if category in READY:
  with connect() as db:
   recent=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY district) a ON s.rowid=a.id").fetchall()
  complete={d for d,p in recent if (lambda x:x['sent']==x['total'])(json.loads(p))}
  covered={d for d,_ in recent}
  missing=[x for x in items if x[0] not in covered]
  active=[x for x in items if x[0] in covered and x[0] not in complete]
  done=[x for x in items if x[0] in complete]
  # Prefer missing districts without starving unfinished or completed ones,
  # preserving the original bounded request budget and rotating fairness.
  if missing and (active or done):
   m=min(len(missing),max(1,limit//3))
   n=min(len(done),max(1,limit//6),limit-m) if done else 0
   a=min(len(active),limit-m-n)
   remaining=limit-m-n-a
   extra=min(len(missing)-m,remaining);m+=extra;remaining-=extra
   n+=min(len(done)-n,remaining)
   batch=select_batch(category+':missing',missing,m)+select_batch(category+':active',active,a)+select_batch(category+':done',done,n)
  elif active and done:
   n=min(len(done),max(1,limit//6))
   batch=select_batch(category+':active',active,limit-n)+select_batch(category+':done',done,n)
  else:batch=select_batch(category,items,limit)
 else:batch=select_batch(category,items,limit)
 with ThreadPoolExecutor(max_workers=1 if category in ('mayor-town','town') else 3) as ex: outcomes=list(ex.map(one,batch))
 count=outcomes.count('ok')
 if count:READY.add(category)
 observed=now().isoformat()
 for (district,_),outcome in zip(batch,outcomes):LAST_OUTCOMES[district]={'checked_at':observed,'outcome':outcome}
 with connect() as db:
  latest_rows=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY district) a ON s.rowid=a.id").fetchall()
 current={k:json.loads(v) for k,v in latest_rows}
 covered=sum(k in current for k,_ in items);completed=sum(k in current and current[k]['sent']==current[k]['total'] for k,_ in items)
 errors={x:outcomes.count(x) for x in set(outcomes)}
 COLLECTION[category]={'checked_at':observed,'districts':len(items),'checked':len(batch),'validated':count,'covered':covered,'complete':completed,'outcomes':errors}
 # Publish concise, exact gap IDs and progress to production logs for reconciliation.
 missing_ids=[k for k,_ in items if k not in current]
 incomplete=[{'district':k,'sent':current[k]['sent'],'total':current[k]['total'],'as_of':current[k]['as_of'],'last_outcome':LAST_OUTCOMES.get(k,{}).get('outcome')} for k,_ in items if k in current and current[k]['sent']!=current[k]['total']]
 COLLECTION[category]['missing_districts']=missing_ids
 COLLECTION[category]['incomplete_districts']=incomplete
 print('CEC',category,json.dumps(COLLECTION[category],ensure_ascii=False),flush=True)
 return count
def preflight():
 # Root only before polls open; never ingest pre-election votes.
 while now()<START:
  try:
   body=fetch(CEC_BASE)
   inspect_directory(body)
   PREFLIGHT.update(state='reachable',checked_at=now().isoformat(),message='计票入口可访问；正式票数尚未验证')
  except Exception as e:
   PREFLIGHT.update(state='unavailable',checked_at=now().isoformat(),message=type(e).__name__+': '+str(e)[:100])
  print('CEC preflight',json.dumps(PREFLIGHT,ensure_ascii=False),flush=True)
  delay=(START-now()).total_seconds()
  if delay<=0:break
  time.sleep(min(300,max(1,delay)))
def poll_category(category):
 start=START+datetime.timedelta(minutes=3) if category=='mayor-town' else START
 while now()<start:time.sleep(min(15,max(1,(start-now()).total_seconds())))
 failures=0;next_directory=0
 while now()<END:
  if upstream_delay()>0:
   time.sleep(min(30,max(1,upstream_delay())));continue
  if category=='town' and time.monotonic()>=next_directory:
   next_directory=time.monotonic()+300
   try:inspect_directory(fetch(CEC_BASE))
   except Exception as e:print('CEC directory unavailable',type(e).__name__,str(e)[:100],flush=True)
  if category=='town' and not (TOWN_PROBE_PAGES or TOWN_PAGES):time.sleep(300);continue
  try:
   # Give official county/council collectors priority if upstream is rate-limiting.
   if category in ('mayor-town','town') and any(k in COLLECTION.get(c,{}).get('outcomes',{}) for c in ('mayor','council') for k in ('http_429','http_503')):
    time.sleep(120);continue
   count=collect_category(category);diagnostic=COLLECTION.get(category,{})
   failures=0 if count else failures+1
   POLL_ERRORS[category]=failures
   if category=='mayor':
    STATE['cec']={'state':'ok' if count else ('degraded' if diagnostic.get('covered') else 'waiting'),'message':f'县市长本轮 {count} 个选区通过校验；累计 {diagnostic.get("covered",0)}/{diagnostic.get("districts",0)}','checked_at':now().isoformat()}
  except Exception as e:
   failures+=1;POLL_ERRORS[category]=failures
   print('CEC poll:',category,type(e).__name__,str(e)[:120],flush=True)
  diag=COLLECTION.get(category,{})
  if diag.get('districts',0)>0 and diag.get('complete')==diag['districts']:delay=300
  elif now()>=datetime.datetime(2026,11,29,12,tzinfo=TZ):delay=300
  elif failures:
   # A valid HTTP response with no ballots yet is normal during first returns.
   errors=diag.get('outcomes',{})
   waiting=bool(errors) and all(k.startswith('invalid:') for k in errors)
   delay=(30 if category in ('mayor','council') else 60) if waiting else min(300,30*2**min(3,failures-1))
  else:delay=60 if category=='mayor-town' else 45 if category=='mayor' else 20
  if category in ('mayor-town','town'):delay=max(delay,60)
  # Respect overload signals and never hammer an unavailable upstream.
  if any(k in diag.get('outcomes',{}) for k in ('http_429','http_503','http_403')):delay=max(delay,90)
  time.sleep(delay)
 if category=='mayor':STATE['cec']={'state':'finished','message':'采集时段结束，保留最后有效数据'}
MEDIA_DIAG={}
MEDIA_CONFIG=Path(os.environ.get('MEDIA_CONFIG_PATH',str(DB.parent/'media-feeds.json')))
KAIVOTE_MISMATCH_LOGGED=set()
def kaivote_parse(doc):
 # Real schema-2 envelope verified by production probe. Nested records are
 # accepted only when their geography, current timestamp and entire roster match.
 if not isinstance(doc,dict) or doc.get('schema')!=2:raise ValueError('未知开票网 schema')
 if doc.get('stage')=='prior' and not doc.get('generatedAt'):return {},{}
 if doc.get('stage') not in ('prior','count','counting','live','final','complete','completed','finished'):raise ValueError('非本届即时计票阶段')
 if doc.get('year') is not None and str(doc['year'])!='2026':raise ValueError('非2026年结果')
 if doc.get('voteDate') and str(doc['voteDate'])[:10]!='2026-11-28':raise ValueError('非本次投票日')
 generated=stamp(doc.get('generatedAt'))
 def get(obj,*keys):
  return next((obj[k] for k in keys if k in obj and obj[k] is not None),None)
 def token(v):
  return norm(v).translate(str.maketrans({'縣':'县','區':'区','鄉':'乡','鎮':'镇','東':'东','蘭':'兰','蓮':'莲','義':'义','雲':'云','門':'门','連':'连','園':'园','萬':'万','鳳':'凤','龜':'龟','龍':'龙','橋':'桥','豐':'丰'}))
 def equal(a,b):
  a,b=token(a),token(b)
  return a==b or (a.isdigit() and b.isdigit() and int(a)==int(b))
 groups={**GROUP,**MAYOR_TOWNS}
 geographic={g[0]['mapId']:g[0] for g in MAYOR_TOWNS.values()}
 def match(cat,key,g,context):
  parts=key.split(':');county=parts[1];row=g[0]
  ct=[county,row.get('cityOriginal'),row.get('cityDisplay'),row.get('cecCityOriginal')]
  if any(equal(x,key) for x in context):return True
  if cat in ('town','mayor-town') and any(equal(x,county+parts[-1][-3:]) for x in context):return True
  if not any(equal(x,v) for x in context for v in ct if v):return False
  if cat=='mayor':return True
  if cat=='council':
   n=parts[-1]
   if not n.isdigit():return False
   targets=[n,'第'+str(int(n))+'選區','第'+str(int(n))+'選舉區',row.get('district')]
  else:
   geo=row if cat=='mayor-town' else geographic.get(key,{})
   targets=[parts[-1][-3:],geo.get('townOriginal'),geo.get('townDisplay')]
  return any(equal(x,v) for x in context for v in targets if v)
 def candidate_rows(obj):
  for field in ('candidates','rows','results','candidateVotes','candidateResults','votes'):
   val=obj.get(field)
   if isinstance(val,list) and val and all(isinstance(x,dict) and get(x,'name','candidateName','cand_name','姓名') is not None for x in val):return val
   if isinstance(val,dict) and val and all(isinstance(x,dict) and get(x,'name','candidateName','cand_name','姓名') is not None for x in val.values()):return [{**x,'_key':k} for k,x in val.items()]
  return None
 def validate(obj,cands,g):
  expected={r['number']:r for r in g};votes={}
  for c in cands:
   no=number(get(c,'number','no','candNo','candidateNo','cand_no','號次','_key'));r=expected.get(no)
   name=get(c,'name','candidateName','cand_name','姓名')
   if not r or r['id'] in votes or (name is not None and not dual_name_match(g,r,name)) or (name is None and g[0]['category']!='mayor-town'):raise ValueError('候选人名单不符')
   votes[r['id']]=number(get(c,'votes','vote','voteCount','count','tks','得票數'))
  if set(votes)!={r['id'] for r in g}:raise ValueError('候选人名单不完整')
  sent=get(obj,'sent','received','reported','boxesSent','stationsReported','tbox_rcv');total=get(obj,'total','expected','boxesTotal','stationsTotal','tbox_tot')
  if isinstance(obj.get('stations'),dict):
   sent=obj['stations'].get('reported');total=obj['stations'].get('total')
  if sent is None and total is None:
   if not any(votes.values()):raise ValueError('尚无有效票数')
  elif sent is None or total is None:raise ValueError('回报进度字段不完整')
  else:
   sent,total=number(sent),number(total)
   if not 0<sent<=total:raise ValueError('尚无有效回报')
  ts=get(obj,'updatedAt','asOf','as_of','updated','record_time','timestamp')
  ts=stamp(ts) if ts is not None else generated
  if doc.get('stage')=='prior' and (ts is None or sent is None or not any(votes.values())):raise ValueError('选前状态未有实际回报')
  return {'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
 out={};bad={};seen=set()
 for field,cat in [('mayors','mayor'),('mayorTowns','mayor-town'),('council','council'),('townMayors','town')]:
  expected=[(k,g) for k,g in groups.items() if g[0]['category']==cat]
  def walk(obj,path=()):
   if isinstance(obj,list):
    for item in obj:walk(item,path)
   elif isinstance(obj,dict):
    ctx=path+tuple(str(obj[k]) for k in ('county','countyCode','city','cityCode','countyName','cityName','district','districtId','districtCode','districtNo','districtName','town','townCode','townName','township','townshipCode','area','areaCode','code','id','name') if isinstance(obj.get(k),(str,int)))
    cs=candidate_rows(obj)
    if cat=='mayor-town' and isinstance(obj.get('candidates'),list) and obj['candidates'] and all(isinstance(c,dict) and 'no' in c and 'votes' in c for c in obj['candidates']):
     cs=obj['candidates']
    if cs:
     matches=[(k,g) for k,g in expected if match(cat,k,g,ctx)]
     if len(matches)!=1:bad[field]=bad.get(field,0)+1;return
     k,g=matches[0]
     if k in seen:out.pop(k,None);bad[field]=bad.get(field,0)+1;return
     seen.add(k)
     try:
      if cat=='mayor-town':
       title=token(obj.get('title',''));geo=g[0];town=token(geo.get('townOriginal',''));city=token(geo.get('cecCityOriginal',''))
       if not town or town not in title or (city and city not in title) or '候選人得票數' not in title:raise ValueError('乡镇标题不匹配')
      out[k]=validate(obj,cs,g)
     except (ValueError,TypeError,KeyError) as e:
      bad[field]=bad.get(field,0)+1
      reason=str(e)
      if reason=='候选人名单不符' and k not in KAIVOTE_MISMATCH_LOGGED:
       KAIVOTE_MISMATCH_LOGGED.add(k)
       print('KAIVOTE roster mismatch',json.dumps({'district':k,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in g],'observed':[[get(c,'number','no','candNo','candidateNo','cand_no','號次','_key'),get(c,'name','candidateName','cand_name','姓名')] for c in cs]},ensure_ascii=False)[:5000],flush=True)
     return
    for k,v in obj.items():
     if isinstance(v,(dict,list)):walk(v,ctx+(str(k),))
  walk(doc.get(field,{}))
 return out,bad
def poll_kaivote():
 etag=None;last_full=0
 while now()<END:
  try:
   if time.monotonic()-last_full>=60:etag=None;last_full=time.monotonic()
   req=urllib.request.Request(SOURCES['kaivote']['url'],headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json','Cache-Control':'no-cache',**({'If-None-Match':etag} if etag else {})})
   with urllib.request.urlopen(req,timeout=12) as res:
    if urlsplit(res.geturl()).hostname not in ('kaivote.com','www.kaivote.com'):raise ValueError('非开票网域名')
    raw=res.read(12_000_001)
    if len(raw)>12_000_000:raise ValueError('响应过大')
    doc=json.loads(raw)
    def shape(x,depth=0):
     if depth>=9:return type(x).__name__
     if isinstance(x,dict):return {str(k):shape(v,depth+1) for k,v in list(x.items())[:8]}
     if isinstance(x,list):return [shape(x[0],depth+1)] if x else []
     return x if isinstance(x,(int,float,bool)) or x is None else str(x)[:100]
    try:rows,bad=kaivote_parse(doc)
    except (ValueError,TypeError,KeyError):
     print('KAIVOTE envelope',json.dumps({'stage':doc.get('stage'),'generatedAt':doc.get('generatedAt'),'sample':{k:shape(doc.get(k)) for k in ('mayors','mayorTowns','council','townMayors')}},ensure_ascii=False)[:14000],flush=True)
     raise
    valid=sum(save('kaivote',k,v)!='stale' for k,v in rows.items())
    diag={'checked_at':now().isoformat(),'state':'validated' if valid else 'no_valid_rows','bytes':len(raw),'keys':list(doc),'stage':doc.get('stage'),'valid':valid,'rejected':bad}
    if not valid:diag['sample']={k:shape(next(iter(doc.get(k,{}).values()),{}) if isinstance(doc.get(k),dict) else doc.get(k),0) for k in ('mayors','mayorTowns','council','townMayors')}
    MEDIA_DIAG['kaivote']=diag
    print('KAIVOTE',json.dumps(diag,ensure_ascii=False)[:12000],flush=True)
    STATE['kaivote']={'state':'ok' if valid else 'waiting','message':f'本轮 {valid} 个地区通过校验' if valid else '公开API可访问，等待有效票数','checked_at':diag['checked_at'],'provenance':'cec_republished'}
    etag=res.headers.get('ETag')
  except urllib.error.HTTPError as e:
   if e.code!=304:
    STATE['kaivote']={**STATE['kaivote'],'state':'degraded','message':'开票网接口异常，保留最后有效票数'}
    MEDIA_DIAG['kaivote']={'checked_at':now().isoformat(),'state':'error','http':e.code}
    print('KAIVOTE HTTP',e.code,flush=True)
    if e.code in (429,503):time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  except Exception as e:
   STATE['kaivote']={**STATE['kaivote'],'state':'degraded','message':'开票网接口或字段校验异常，保留最后有效票数'}
   MEDIA_DIAG['kaivote']={'checked_at':now().isoformat(),'state':'error','error':type(e).__name__,'message':str(e)[:100]}
   print('KAIVOTE error',type(e).__name__,str(e)[:100],flush=True)
  time.sleep(30 if now()>=START else min(60,max(1,(START-now()).total_seconds())))
def pts_parse(doc):
 # PTS 2026 public results feed: county code + official candidate ballot number.
 # Reject stale test snapshots and incomplete rosters; no synthetic zero filling.
 ts=stamp(doc.get('record_time'))
 counties=doc.get('counties')
 if not isinstance(counties,list):raise ValueError('县市集合无效')
 out={};seen=set();bad=0
 for c in counties:
  try:
   key='mayor:'+str(c['county'])
   if key not in MAYORS:raise ValueError('县市代码不符')
   if key in seen:out.pop(key,None);raise ValueError('重复县市')
   seen.add(key)
   group=MAYORS[key];expected={r['number']:r for r in group}
   sent,total=number(c['tbox_rcv']),number(c['tbox_tot'])
   if not 0<sent<=total:raise ValueError('尚无有效回报')
   votes={}
   for cand in c['candidates']:
    no=number(cand['cand_no']);r=expected.get(no)
    if not r or r['id'] in votes:raise ValueError('候选人号次不符')
    name=cand.get('cand_name') or cand.get('name')
    if name is not None and norm(name)!=norm(r.get('nameOriginal',r['name'])):raise ValueError('候选人姓名不符')
    votes[r['id']]=number(cand['tks'])
   if set(votes)!={r['id'] for r in group}:raise ValueError('候选人名单不完整')
   out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
  except (ValueError,TypeError,KeyError) as e:
   bad+=1
   if bad==1:print('PTS rejected sample',str(e),json.dumps(media.json_shape(c),ensure_ascii=False)[:1800],flush=True)
 return out,bad
PTS_PAGE='https://news.pts.org.tw/projects/2026-election/election/'
PTS_API='https://news.pts.org.tw/projects/2026-election/api/public/election/2026/'
def pts_get(url):
 if urlsplit(url).scheme!='https' or urlsplit(url).hostname!='news.pts.org.tw':raise ValueError('非公视域名')
 req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json,text/html,application/javascript'})
 with urllib.request.urlopen(req,timeout=12) as res:
  if urlsplit(res.geturl()).hostname!='news.pts.org.tw':raise ValueError('非公视域名')
  raw=res.read(3_000_001)
  if len(raw)>3_000_000:raise ValueError('响应过大')
 return raw.decode('utf-8-sig')
def pts_discover():
 body=pts_get(PTS_PAGE);parser=media.Assets();parser.feed(body)
 scripts=[urljoin(PTS_PAGE,u) for u in parser.urls if re.search(r'\.js(?:\?|$)',u) and urlsplit(urljoin(PTS_PAGE,u)).hostname=='news.pts.org.tw']
 candidates=set();contexts=[];queue=list(dict.fromkeys(scripts));seen=set()
 # Trace route module imports and runtime configuration, rather than guess endpoint names.
 for url,raw in [(PTS_PAGE,body)]:
  for m in re.finditer(r'(?i)(?:apiBase|baseURL|/api/public/election|runtimeConfig|electionApi)',raw):
   if len(contexts)<12:contexts.append({'url':url,'text':raw[max(0,m.start()-100):m.end()+180]})
 while queue and len(seen)<32:
  url=queue.pop(0)
  if url in seen:continue
  seen.add(url)
  try:raw=pts_get(url)
  except Exception as e:
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):raise
   continue
  for m in re.finditer(r'["\x27](\./[A-Za-z0-9_-]+\.js)["\x27]',raw):
   u=urljoin(url,m[1])
   if u not in seen and u not in queue:queue.append(u)
  for m in re.finditer(r'(?i)/api/public/election|(?:loadCouncil|fetchCouncil|councilResults|councilRoster|councilVotes|councilSummary|apiBase|mayors)[^;]{0,100}(?:fetch|json|/council|/mayors)|["\x27\x60][^"\x27\x60]{0,100}/(?:council|district|mayors|head|roster)[^"\x27\x60]{0,100}["\x27\x60]',raw):
   if len(contexts)<65:contexts.append({'url':url,'text':raw[max(0,m.start()-90):m.end()+160]})
  for m in re.finditer(r'(?i)(?:https://news\.pts\.org\.tw)?(?:/projects/2026-election)?/api/public/election/(?:2026/)?[a-z][a-z0-9_-]*',raw):
   u=m[0]
   if re.search(r'council|district',u,re.I):candidates.add(PTS_API+u.rstrip('/').split('/')[-1])
 print('PTS DISCOVERY',json.dumps({'scripts_checked':len(seen),'contexts':contexts,'candidates':sorted(candidates)},ensure_ascii=False)[:28000],flush=True)
 return candidates
def pts_council_parse(doc):
 # Same documented PTS election feed conventions; only accept explicit
 # county and district identifiers and full candidate rows.
 ts=stamp(doc.get('record_time'))
 counties=doc.get('counties')
 if not isinstance(counties,list):raise ValueError('议员县市集合无效')
 out={};seen=set();bad={}
 for c in counties:
  code=str(c.get('county',''))
  districts=c.get('districts')
  if not isinstance(districts,list):continue
  for d in districts:
   try:
    district=d.get('district') or d.get('district_no') or d.get('district_code') or d.get('elect_dist')
    if district is None:raise ValueError('缺少选区代码')
    key='council:'+code+':'+str(number(district)).zfill(2)
    g=GROUP[key]
    if key in seen:out.pop(key,None);raise ValueError('重复选区')
    seen.add(key)
    sent,total=number(d['tbox_rcv']),number(d['tbox_tot'])
    if not 0<sent<=total:raise ValueError('尚无有效回报')
    votes=media_mayor_rows(g,[{'no':x['cand_no'],'name':x.get('cand_name') or x.get('name'),'votes':x['tks']} for x in d['candidates']],'no','name','votes')
    out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
   except (ValueError,TypeError,KeyError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def poll_pts():
 council_url=None;next_discovery=0;pts_detail_cursor=0
 while now()<END:
  delay=60;counts={};bad={};checked=now().isoformat()
  try:
   doc=json.loads(pts_get(SOURCES['pts']['url']))
   rows,rejected=pts_parse(doc)
   counts['mayor']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['mayor']=rejected
   MEDIA_DIAG['pts']={'checked_at':checked,'state':'validated' if counts['mayor'] else 'no_valid_rows','valid':counts['mayor'],'rejected':rejected,'record_time':doc.get('record_time')}
   STATE['pts']={'state':'ok' if counts['mayor'] else 'waiting','message':f'本轮 {counts["mayor"]} 个县市有效回报','checked_at':checked,'provenance':'cec_republished'}
   print('PTS',json.dumps(MEDIA_DIAG['pts'],ensure_ascii=False),flush=True)
  except Exception as e:
   STATE['pts']={**STATE['pts'],'state':'degraded','message':'公视接口等待有效回报或校验异常'}
   print('PTS error',type(e).__name__,str(e)[:140],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
    time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  # Explicit public route found in PTS's CylyqOMV.js. Inspect actual schema before activating.
  if time.monotonic()>=next_discovery:
   try:
    for route in ('councils-v2/63000','mayors/63000'):
     doc=json.loads(pts_get(PTS_API+route))
     print('PTS VERIFIED ROUTE',route,json.dumps(media.json_shape(doc),ensure_ascii=False)[:15000],flush=True)
   except Exception as e:print('PTS VERIFIED ROUTE error',str(e)[:160],flush=True)
  try:
   if not council_url and time.monotonic()>=next_discovery:
    next_discovery=time.monotonic()+600
    candidates=set()
    try:candidates=pts_discover()
    except Exception as e:print('PTS DISCOVERY error',str(e)[:180],flush=True)
    # Read-only probes; only a verified full response may be activated.
    # Previous guessed endpoints returned 404; do not repeat them.
    for url in sorted(candidates)[:6]:
     try:
      doc=json.loads(pts_get(url))
      print('PTS COUNCIL PROBE',url,json.dumps(media.json_shape(doc),ensure_ascii=False)[:9000],flush=True)
      rows,rejected=pts_council_parse(doc)
      if rows:
       council_url=url
       counts['council']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['council']=rejected;break
     except Exception as e:
      print('PTS COUNCIL PROBE error',url,str(e)[:120],flush=True)
      if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
       delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));break
   elif council_url:
    doc=json.loads(pts_get(council_url));rows,rejected=pts_council_parse(doc)
    counts['council']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['council']=rejected
  except Exception as e:
   print('PTS COUNCIL error',str(e)[:160],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
  if counts.get('council'):
   MEDIA_DIAG['pts'].update(state='validated',valid=sum(counts.values()),categories=counts,council_url=council_url)
   STATE['pts'].update(state='ok',message=f'本轮县市长 {counts.get("mayor",0)}、议员 {counts["council"]} 个有效地区')
  print('PTS SYNC',json.dumps({'counts':counts,'rejected':bad,'council_url':council_url},ensure_ascii=False),flush=True)
  time.sleep(delay)
EBC_FEED='https://s3-ap-northeast-1.amazonaws.com/img.news.ebc.net.tw/vote2026/vote2026.json'
LTN_CHANNELS={'setn':'SET','tvbs':'TVBS','ltn':'CEC'}
LTN_CODES={2:'63000',3:'65000',4:'68000',5:'66000',6:'67000',7:'64000',21:'10017',22:'10018',10:'10004',11:'10005',18:'10015',17:'10002',24:'09020',25:'09007',12:'10007',13:'10008',14:'10009',23:'10020',15:'10010',16:'10013',19:'10014',20:'10016'}
def city_token(x):
 return norm(x).translate(str.maketrans({'縣':'县','園':'园','東':'东','蘭':'兰','義':'义','雲':'云','蓮':'莲','門':'门','連':'连','灣':'湾'}))
def candidate_name_token(name):
 # Only typographic equivalents; do not equate different given-name characters.
 value=norm(name).translate(str.maketrans({'黃':'黄','啓':'啟','豊':'豐','’':"'",'ʼ':"'",'‘':"'",'＇':"'"}))
 return re.sub(r'[·・‧•･．.]','',value)
def media_mayor_rows(group,cands,no_key,name_key,vote_key,allow_zero=False,name_match=None):
 expected={r['number']:r for r in group};votes={}
 if not isinstance(cands,list):raise ValueError('候选人集合无效')
 for c in cands:
  no=number(c[no_key]);r=expected.get(no)
  if not r or r['id'] in votes or not (name_match(group,r,c[name_key]) if name_match else candidate_name_token(c[name_key])==candidate_name_token(r.get('nameOriginal',r['name']))):raise ValueError('候选人号次/姓名不符')
  value=c.get(vote_key)
  if value is None or value=='':continue
  votes[r['id']]=number(value)
 if set(votes)!={r['id'] for r in group}:raise ValueError('候选人名单不完整')
 if not allow_zero and not any(votes.values()):raise ValueError('尚无实际票数')
 return votes
def ebc_parse(doc):
 ts=stamp(doc['update']);out={};bad={};seen=set()
 for area in doc['data']:
  for city in area['city']:
   try:
    name=city_token(city['city_name'])
    matches=[(k,g) for k,g in MAYORS.items() if name in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay','')))]
    if len(matches)!=1:raise ValueError('县市不匹配')
    key,g=matches[0]
    if key in seen:out.pop(key,None);raise ValueError('重复县市')
    seen.add(key)
    votes=media_mayor_rows(g,city['candidate'],'can_id','name','count')
    out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'independent'}
   except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def ltn_stamp(value):
 t=str(value or '').strip()
 if re.fullmatch(r'\d{10}',t):t='2026-'+t[:2]+'-'+t[2:4]+'T'+t[4:6]+':'+t[6:8]+':'+t[8:10]+'+08:00'
 elif re.fullmatch(r'\d{14}',t):t=t[:4]+'-'+t[4:6]+'-'+t[6:8]+'T'+t[8:10]+':'+t[10:12]+':'+t[12:14]+'+08:00'
 return stamp(t)
def ltn_partial_rows(cands,g,vote_key,observed,time_key=None):
 # Never fill missing candidates or combine partial snapshots across times.
 expected={r['number']:r for r in g};rows={};times={};seen=set()
 if not isinstance(cands,list):raise ValueError('候选人集合无效')
 for c in cands:
  no=number(c['Number']);r=expected.get(no)
  if not r or no in seen or candidate_name_token(c['Name'])!=candidate_name_token(r.get('nameOriginal',r['name'])):raise ValueError('候选人不符')
  seen.add(no)
  try:
   v=number(c.get(vote_key))
   t=ltn_stamp(c[time_key]) if time_key else stamp(observed)
  except (ValueError,KeyError,TypeError):continue
  rows[r['id']]=v;times[r['id']]=t
 if not rows or not any(rows.values()) or len(rows)==len(g):return None
 return {'as_of':max(times.values()),'rows':rows,'candidate_times':times,'expected':len(g),'partial':True,'provenance':'published_media','upstream':'LTN relay','time_basis':'source' if time_key else 'observed'}
def save_partial(source,key,p):
 if not p:return False
 with LOCK,connect() as db:
  prev=db.execute('SELECT stamp,payload FROM partial_tallies WHERE source=? AND district=?',(source,key)).fetchone()
  if prev:
   if prev[0]>p['as_of']:return False
   # An unchanged feed without publisher timestamps cannot imply new votes.
   old=json.loads(prev[1])
   if p['time_basis']=='observed' and p['rows']==old['rows']:return True
  db.execute('INSERT INTO partial_tallies VALUES(?,?,?,?) ON CONFLICT(source,district) DO UPDATE SET stamp=excluded.stamp,payload=excluded.payload',(source,key,p['as_of'],json.dumps(p,ensure_ascii=False)))
 return True
def ltn_collect_partials(doc,sid):
 n=0
 for code,cands in doc.get('data',{}).items():
  try:
   key='mayor:'+LTN_CODES[int(code)];g=MAYORS[key]
   n+=save_partial(sid,key,ltn_partial_rows(cands,g,'tvNum',now().isoformat(),'tvTime'))
  except (ValueError,KeyError,TypeError):continue
 return n
def ltn_parse(doc,sid):
 out={};bad={};data=doc['data']
 if not isinstance(data,dict):raise ValueError('县市集合无效')
 for code,cands in data.items():
  try:
   key='mayor:'+LTN_CODES[int(code)];g=MAYORS[key]
   votes=media_mayor_rows(g,cands,'Number','Name','tvNum')
   times=[ltn_stamp(c['tvTime']) for c in cands if number(c['tvNum'])>0]
   if not times:raise ValueError('缺少报票时间')
   out[key]={'as_of':max(times),'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
  except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def ltn_city_parse(doc,code):
 data=doc['data'];ts=ltn_stamp(data['CT_Time']);key='mayor:'+LTN_CODES[code];g=MAYORS[key]
 out={}
 for sid,ch in LTN_CHANNELS.items():
  try:
   cands=[{**c,'_votes':c.get('votes',{}).get(ch)} for c in data['candidates']]
   votes=media_mayor_rows(g,cands,'Number','Name','_votes')
   out[sid]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
  except (ValueError,TypeError,KeyError):continue
 return key,out
def poll_ltn_cities():
 codes=list(LTN_CODES);cursor=0
 while now()<END:
  # Shared city endpoint carries all three channels; one bounded rotation, not
  # three separate fetches. Never substitute zero for missing candidate returns.
  counts={};errors={};delay=30
  for _ in range(4):
   code=codes[cursor%len(codes)];cursor+=1
   try:
    url='https://vote2-dot-ltn-election.de.r.appspot.com/outer/mayorVote_1_'+str(code)+'.txt'
    doc=json.loads(media.get('ltn',url))
    key,rows=ltn_city_parse(doc,code)
    for sid in ('tvbs','setn'):
     if sid in rows:continue
     try:
      cands=[{**c,'_votes':c.get('votes',{}).get(LTN_CHANNELS[sid])} for c in doc['data']['candidates']]
      save_partial(sid,key,ltn_partial_rows(cands,MAYORS[key],'_votes',now().isoformat()))
     except (ValueError,KeyError,TypeError):pass
    for sid,p in rows.items():
     if save(sid,key,p)!='stale':counts[sid]=counts.get(sid,0)+1
   except Exception as e:
    name=type(e).__name__;errors[name]=errors.get(name,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
     delay=retry_delay(e.headers.get('Retry-After') if e.headers else None);break
  print('LTN CITY',json.dumps({'valid':counts,'errors':errors,'cursor':cursor},ensure_ascii=False),flush=True)
  time.sleep(delay)
def poll_published_media(sid):
 url=EBC_FEED if sid=='ebc' else 'https://vote2-dot-ltn-election.de.r.appspot.com/outer/tvVote_1_'+LTN_CHANNELS[sid]+'.txt'
 while now()<END:
  delay=30 if sid=='ebc' else 60
  try:
   raw=media.get(sid,url);doc=json.loads(raw.lstrip('\ufeff'))
   rows,bad=ebc_parse(doc) if sid=='ebc' else ltn_parse(doc,sid)
   partial_n=ltn_collect_partials(doc,sid) if sid in ('tvbs','setn') else 0
   n=sum(save(sid,k,v)!='stale' for k,v in rows.items());checked=now().isoformat()
   MEDIA_DIAG[sid]={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'rejected':bad,'url':url,'partial_valid':partial_n}
   STATE[sid]={'state':'ok' if n else 'waiting','message':f'本轮 {n} 个县市有效回报','checked_at':checked,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
   print('LIVE MEDIA',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
  except Exception as e:
   STATE[sid]={**STATE[sid],'state':'degraded','message':'公开报票接口暂时异常，保留有效数据'}
   print('LIVE MEDIA error',sid,type(e).__name__,str(e)[:160],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):delay=retry_delay(e.headers.get('Retry-After') if e.headers else None)
  time.sleep(delay)
UDN_BASE='https://udn.com/vote2026/api/'
UDN_CODES={'tpc':'63000','ntpc':'65000','tyh':'68000','tcc':'66000','tnh':'67000','khc':'64000','klc':'10017','hct':'10018','hch':'10004','mlh':'10005','hlh':'10015','ilh':'10002','kmc':'09020','lcc':'09007','chh':'10007','ntc':'10008','ylh':'10009','cic':'10020','cih':'10010','pth':'10013','tth':'10014','phc':'10016'}
def udn_parse(doc,observed):
 if not isinstance(doc,dict):raise ValueError('县市集合无效')
 out={};bad={}
 for code,c in doc.items():
  try:
   key='mayor:'+UDN_CODES[code];g=MAYORS[key]
   if city_token(c['city']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   sent,total=number(c['station']['active']),number(c['station']['total'])
   if not 0<sent<=total:raise ValueError('尚无回报')
   candidates=c['candidate']
   # UDN's public candidate.list carries separate source-specific tallies.
   # Only use a source present exactly once for EVERY candidate. Never mix
   # channels, infer absent votes, or silently label CEC data independent.
   upstream=None;provenance='published_media'
   if candidates and all(isinstance(cand.get('list'),list) for cand in candidates):
    maps=[]
    for cand in candidates:
     by_source={};duplicate=set()
     for item in cand['list']:
      label=str(item.get('source') or '').strip()
      if not label or item.get('votes') is None:continue
      if label in by_source:duplicate.add(label)
      by_source[label]=item['votes']
     for label in duplicate:by_source.pop(label,None)
     maps.append(by_source)
    shared=set.intersection(*(set(m) for m in maps))
    def source_rank(label):
     tag=label.casefold().replace(' ','')
     if tag in ('udn','聯合報','联合报','聯合新聞網','联合新闻网'):return 0
     if tag in ('cec','中選會','中选会','中央選舉委員會','中央选举委员会'):return 1
     return 2
    known=[label for label in shared if source_rank(label)<2]
    if not known:raise ValueError('未识别或不完整的同源票数')
    upstream=sorted(known,key=lambda label:(source_rank(label),label))[0]
    candidates=[{**cand,'_votes':m[upstream]} for cand,m in zip(candidates,maps)]
    provenance='cec_republished' if source_rank(upstream)==1 else 'published_media'
   else:
    candidates=[{**cand,'_votes':next((cand[k] for k in ('count','votes','voteCount','tickets') if k in cand),None)} for cand in candidates]
   votes=media_mayor_rows(g,candidates,'number','name','_votes')
   raw_time=c.get('updatedAt') or c.get('updateTime') or c.get('record_time')
   ts=stamp(raw_time) if raw_time else stamp(observed)
   out[key]={'as_of':ts,'sent':sent if provenance=='cec_republished' or upstream is None else None,'total':total if provenance=='cec_republished' or upstream is None else None,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,candidates,'number','udn'),'provenance':provenance,'upstream':upstream,'time_basis':'source' if raw_time else 'observed'}
  except (ValueError,TypeError,KeyError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def udn_city_parse(doc,code,observed):
 # Published application calls the mayor endpoint with city=.
 if isinstance(doc,dict) and isinstance(doc.get('candidate'),list):doc={code:doc}
 if not isinstance(doc,dict) or code not in doc:raise ValueError('县市详情结构不符')
 return udn_parse({code:doc[code]},observed)
def udn_town_parse(doc,code,observed):
 county=UDN_CODES[code];parent=MAYORS['mayor:'+county]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 ts=stamp(doc.get('updatedAt') or doc.get('updateTime') or observed)
 sent,total=number(doc['station']['active']),number(doc['station']['total'])
 if not 0<sent<=total:return {}
 out={};seen=set()
 for area in doc['area_list']:
  try:
   key='mayor-town:'+county+':'+str(area['district']).zfill(3);g=MAYOR_TOWNS[key]
   if key in seen:out.pop(key,None);continue
   seen.add(key)
   if city_token(area['desc']) not in (city_token(g[0]['townOriginal']),city_token(g[0]['townDisplay'])):continue
   votes=media_mayor_rows(g,area['candidates'],'number','name','votes')
   # County station totals are NOT township station totals.
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'published_media','time_basis':'source' if doc.get('updatedAt') or doc.get('updateTime') else 'observed'}
  except (ValueError,KeyError,TypeError):continue
 return out
def udn_complete_town_sum(doc,code,observed):
 # Use a single published county response, never combine cached rows across
 # times. Require every configured township and every candidate explicitly.
 county=UDN_CODES[code];key='mayor:'+county;parent=MAYORS[key]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 expected={k:g for k,g in MAYOR_TOWNS.items() if g[0]['parentDistrict']==key}
 if not expected or not isinstance(doc.get('area_list'),list) or len(doc['area_list'])!=len(expected):raise ValueError('乡镇覆盖不完整')
 totals={r['id']:0 for r in parent};seen=set()
 for area in doc['area_list']:
  k='mayor-town:'+county+':'+str(area['district']).zfill(3);g=expected.get(k)
  if not g or k in seen or city_token(area['desc']) not in (city_token(g[0]['townOriginal']),city_token(g[0]['townDisplay'])):raise ValueError('乡镇标识不符')
  seen.add(k)
  rows=media_mayor_rows(g,area['candidates'],'number','name','votes',allow_zero=True)
  for rid,v in rows.items():totals[rid]+=v
 if seen!=set(expected) or not any(totals.values()):raise ValueError('尚无完整有效县市票数')
 raw_time=doc.get('updatedAt') or doc.get('updateTime')
 return key,{'as_of':stamp(raw_time or observed),'sent':None,'total':None,'rows':totals,'marks':{},'marks_available':False,'provenance':'published_media','upstream':'UDN township subtotals','time_basis':'source' if raw_time else 'observed','aggregation':'complete_same_response_townships','townships':len(seen)}
def save_udn_town_sum(key,p):
 # Do not replace a direct county result with a computed subtotal.
 with LOCK,connect() as db:
  prev=db.execute("SELECT payload FROM snapshots WHERE source='udn' AND district=? ORDER BY stamp DESC,rowid DESC LIMIT 1",(key,)).fetchone()
  if prev and json.loads(prev[0]).get('aggregation')!='complete_same_response_townships':return 'direct_preferred'
 return save('udn',key,p)
def explicit_media_calls(group,cands,no_key,kind):
 # Only actual publisher declarations, not leading status or inferred seat allocation.
 expected={r['number']:r['id'] for r in group};out={}
 for c in cands:
  if kind=='cti':
   declared=c.get('status')=='elected' and c.get('sourceMark')=='V' and c.get('declarationSource') in ('self','cec')
  elif kind=='udn':declared=c.get('stamp_elected') is True
  else:declared=False
  if declared:out[expected[number(c[no_key])]]='◎'
 return out
def dual_name_match(group,row,observed):
 # Some publishers omit the romanized portion of a registered dual name.
 # Accept only an exact Han-name prefix, with a wholly Latin suffix in the
 # registered name, unique among candidates in the same district.
 raw=row.get('nameOriginal',row['name']);token=candidate_name_token(observed)
 if token==candidate_name_token(raw):return True
 def short_name(r):
  full=candidate_name_token(r.get('nameOriginal',r['name']))
  m=re.fullmatch(r"([\u3400-\u9fff\U00020000-\U000323af]+)([A-Za-z\u00c0-\u024f\u0300-\u036f'\-]+)",full)
  return m.group(1) if m else full
 return token==short_name(row) and sum(short_name(r)==token for r in group)==1
def udn_council_name_match(group,row,observed):
 raw=row.get('nameOriginal',row['name']);token=candidate_name_token(observed)
 # Explicit spelling variant confirmed in live UDN data.
 if row.get('number')==4 and raw=='戴瑋姗' and token=='戴瑋姍':return True
 return dual_name_match(group,row,observed)
UDN_COUNCIL_MISMATCH_LOGGED=set()
def udn_council_parse(doc,code,observed):
 county=UDN_CODES[code];parent=MAYORS['mayor:'+county]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 raw_time=doc.get('updatedAt') or doc.get('updateTime');ts=stamp(raw_time or observed)
 if not isinstance(doc.get('area_list'),list):raise ValueError('议员选区集合无效')
 out={};seen=set();bad={}
 for area in doc['area_list']:
  key=None;g=None
  try:
   match=re.fullmatch(re.escape(code)+r'(\d{1,3})',str(area['code']),re.I)
   if not match:raise ValueError('议员选区代码不符')
   key='council:'+county+':'+str(int(match[1])).zfill(2);g=GROUP[key]
   if key in seen:out.pop(key,None);raise ValueError('重复选区')
   seen.add(key)
   if g[0]['category']!='council':raise ValueError('选举类别不符')
   sent,total=number(area['station']['active']),number(area['station']['total'])
   if not 0<sent<=total:raise ValueError('尚无有效回报')
   votes=media_mayor_rows(g,area['candidates'],'number','name','votes',name_match=udn_council_name_match)
   out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,area['candidates'],'number','udn'),'provenance':'published_media','upstream':'UDN council detail','time_basis':'source' if raw_time else 'observed'}
  except (ValueError,KeyError,TypeError,AttributeError) as e:
   bad[str(e)]=bad.get(str(e),0)+1
   if str(e) in ('候选人号次/姓名不符','候选人名单不完整') and key and g and isinstance(area,dict):
    expected=[[r['number'],r.get('nameOriginal',r['name'])] for r in g]
    observed_rows=[[c.get('number'),c.get('name')] for c in area.get('candidates',[]) if isinstance(c,dict)] if isinstance(area.get('candidates'),list) else []
    marker=(key,str(e),json.dumps(observed_rows,ensure_ascii=False))
    if marker not in UDN_COUNCIL_MISMATCH_LOGGED:
     UDN_COUNCIL_MISMATCH_LOGGED.add(marker)
     print('UDN council roster mismatch',json.dumps({'district':key,'reason':str(e),'expected':expected,'observed':observed_rows},ensure_ascii=False)[:5000],flush=True)
 return out,bad
def udn_batch_codes(codes,cursor,limit=8):
 if not codes:return [],cursor
 batch=[codes[(cursor+i)%len(codes)] for i in range(min(limit,len(codes)))]
 return batch,cursor+len(batch)
def poll_udn():
 cursor=0;council_cursor=0;round_no=0;codes=list(UDN_CODES)
 while now()<END:
  delay=45;n=0;town_n=0;sum_n=0;council_n=0;council_errors={};sum_errors={};bad={};detail_errors={};county_valid=[];rate_limited=False
  # Summary endpoint is frequently leader-only. Failure must not block the
  # independently working township detail feed.
  try:
   doc=json.loads(media.get('udn',UDN_BASE+'votecounting'))
   rows,bad=udn_parse(doc,now().isoformat())
   n=sum(save('udn',k,p)!='stale' for k,p in rows.items())
  except Exception as e:
   bad[str(e)[:100]]=1
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
    delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True
  # Replace four fruitless per-city summary requests with four useful detail
  # requests: eight instead of four counties, same normal request budget.
  batch,_=udn_batch_codes(codes,cursor)
  if not rate_limited:
   for code in batch:
    cursor+=1
    try:
     payload=json.loads(media.get('udn',UDN_BASE+'votecounting_mayor?city='+code))
     observed=now().isoformat()
     town_n+=sum(save('udn',k,p)!='stale' for k,p in udn_town_parse(payload,code,observed).items())
     try:
      key,p=udn_complete_town_sum(payload,code,observed)
      if save_udn_town_sum(key,p) in ('saved','unchanged'):
       sum_n+=1;county_valid.append(UDN_CODES[code])
     except (ValueError,KeyError,TypeError) as e:sum_errors[str(e)]=sum_errors.get(str(e),0)+1
    except Exception as e:
     reason=('HTTP '+str(e.code)) if isinstance(e,urllib.error.HTTPError) else str(e)[:100]
     detail_errors[reason]=detail_errors.get(reason,0)+1
     if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
      delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True;break
   # Verified public council endpoint, bounded to eleven counties per round; two rounds cover every county.
   if not rate_limited:
    council_batch,_=udn_batch_codes(codes,council_cursor,11)
    for code in council_batch:
     council_cursor+=1
     try:
      payload=json.loads(media.get('udn',UDN_BASE+'votecounting_member?city='+code))
      rows,rejected=udn_council_parse(payload,code,now().isoformat())
      council_n+=sum(save('udn',k,p)!='stale' for k,p in rows.items())
      for reason,num in rejected.items():council_errors[reason]=council_errors.get(reason,0)+num
     except Exception as e:
      reason=str(e)[:120];council_errors[reason]=council_errors.get(reason,0)+1
      if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
       delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True;break
  checked=now().isoformat()
  with connect() as db:
   covered=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'mayor:%'").fetchone()[0]
   towns=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'mayor-town:%'").fetchone()[0]
   councils=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'council:%'").fetchone()[0]
  with connect() as db:
   council_reported={r[0] for r in db.execute("SELECT DISTINCT district FROM snapshots WHERE source='udn' AND district LIKE 'council:%'")}
  missing_council=sorted(k for k,g in GROUP.items() if k.startswith('council:') and k not in council_reported)
  valid=n+sum_n+town_n+council_n
  MEDIA_DIAG['udn']={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'direct_valid':n,'town_valid':town_n,'complete_town_sum_valid':sum_n,'complete_town_sum_rejected':sum_errors,'rejected':bad,'detail_errors':detail_errors,'county_codes':county_valid,'covered_mayors':covered,'covered_towns':towns,'council_valid':council_n,'council_rejected':council_errors,'covered_councils':councils,'missing_council_districts':missing_council,'rate_limited':rate_limited,'url':UDN_BASE+'votecounting_mayor'}
  STATE['udn']={'state':'ok' if valid and not rate_limited else 'degraded','message':f'累计 {covered}/22 县市、{towns}/368 乡镇细分、{councils}/221 议员选区；本轮县市汇总 {sum_n}、乡镇 {town_n}、议员 {council_n}' + ('；上游限流，退避重试' if rate_limited else ''),'checked_at':checked,'provenance':'published_media'}
  print('UDN SYNC',json.dumps(MEDIA_DIAG['udn'],ensure_ascii=False),flush=True)
  round_no+=1
  time.sleep(delay)
VOCO_BASE='https://news.vocofm.com/voco-election-data.php?p='
VOCO_MISMATCH_LOGGED=set()
def voco_parse(doc,part):
 if doc.get('part')!=part or doc.get('stage') not in ('live','count','final','complete','completed') or doc.get('stale') is not False:raise ValueError('非有效开票数据')
 ts=stamp(doc['updatedAt']);out={};bad={}
 def store(key,g,cands,race,upstream):
  votes=media_mayor_rows(g,cands,'no','name','votes')
  sent=number(race['s']['reported']);total=number(race['s']['total'])
  if total and not 0<=sent<=total:raise ValueError('回报进度不符')
  if upstream=='CEC' and not 0<sent<=total and part=='council':raise ValueError('尚无有效回报')
  if not total:sent=total=None
  out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'mixed' if part=='mayors' else 'cec_republished','upstream':upstream}
 for county,entry in doc['counties'].items():
  if part=='mayors':
   try:
    key='mayor:'+county;g=MAYORS[key];names=doc['names'][county];src=doc['src'][county]
    if src not in ('CEC','TVBS','SET','EBC'):raise ValueError('未识别票数来源')
    cands=[{'no':k,'name':names[k],'votes':val} for k,val in entry['c'].items()]
    store(key,g,cands,entry,src)
   except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
  else:
   for district,race in entry.items():
    try:
     matches=[(k,g) for k,g in GROUP.items() if g[0]['category']=='council' and k.split(':')[1]==county and k.split(':')[-1].isdigit() and int(k.split(':')[-1])==int(district)]
     if len(matches)!=1:raise ValueError('选区不匹配')
     key,g=matches[0]
     cands=[{'no':c[0],'name':c[1],'votes':c[3]} for c in race['c']]
     # CEC's official bulletin names #9 洪建興; this publisher prints 洪健興.
     # Scope this documented spelling correction to the one race and ballot.
     if key=='council:10007:08':
      for c in cands:
       if str(c['no'])=='9' and c['name']=='洪健興':c['name']='洪建興'
     store(key,g,cands,race,'CEC')
    except (ValueError,KeyError,TypeError,IndexError) as e:
     bad[str(e)]=bad.get(str(e),0)+1
     marker=(county,str(district))
     if '号次/姓名不符' in str(e) and marker not in VOCO_MISMATCH_LOGGED and len(matches)==1:
      VOCO_MISMATCH_LOGGED.add(marker)
      print('VOCO roster mismatch',json.dumps({'district':key,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in g],'observed':[[c[0],c[1]] for c in race['c'] if isinstance(c,list) and len(c)>=2]},ensure_ascii=False)[:3500],flush=True)
 return out,bad
def poll_voco():
 while now()<END:
  delay=60;counts={};bad={};urls=[]
  for part in ('mayors','council'):
   try:
    url=VOCO_BASE+part;doc=json.loads(media.get('voco',url))
    rows,reject=voco_parse(doc,part)
    counts[part]=sum(save('voco',k,v)!='stale' for k,v in rows.items());bad[part]=reject;urls.append(url)
   except Exception as e:
    bad[part]={'error':str(e)[:120]}
    if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
     delay=retry_delay(e.headers.get('Retry-After') if e.headers else None);break
  n=sum(counts.values());checked=now().isoformat()
  MEDIA_DIAG['voco']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'categories':counts,'rejected':bad,'url':VOCO_BASE+'mayors','urls':urls}
  STATE['voco']={'state':'ok' if n else 'waiting','message':f'县市长 {counts.get("mayors",0)} · 议员 {counts.get("council",0)} 个有效地区','checked_at':checked,'provenance':'mixed'}
  print('VOCO LIVE',json.dumps(MEDIA_DIAG['voco'],ensure_ascii=False),flush=True)
  time.sleep(delay)
# CNA's own published sheets-api.js specifies this public, election-specific
# Google Visualization endpoint and the A-D candidate fields. No credentials.
CNA_SHEET='1ojqORzDl--J7KK0PeJGede-g2yz026D0BrzixKozJ4o'
CNA_GIDS=dict(zip(('63000','65000','68000','66000','67000','64000','10017','10004','10018','10005','10007','10008','10009','10010','10020','10013','10002','10015','10014','10016','09020','09007'),(0,1312828917,6432247,1267105506,1360744506,672681357,1022968606,1503087550,1315092678,106650817,1907566750,430737134,1294513341,1986244949,576517213,1902162957,1641044648,565167687,1121064582,660561465,352931208,1282096937)))
def cna_parse(raw,county,observed):
 # GViz is a JSONP envelope; parse JSON only, never execute JavaScript.
 match=re.search(r'google\.visualization\.Query\.setResponse\s*\((.*)\)\s*;?\s*$',raw,re.S)
 if not match:raise ValueError('CNA 非有效 GViz 响应')
 doc=json.loads(match.group(1))
 if doc.get('status')!='ok':raise ValueError('CNA 试算表未回传资料')
 table=doc['table'];cols=[str(c.get('label') or '').strip() for c in table['cols']]
 if len(cols)<4 or not all(re.search(pattern,label) for pattern,label in zip((r'號次|号次',r'姓名',r'政黨|政党',r'得票|票數|票数'),cols[:4])):raise ValueError('CNA 表头不符')
 key='mayor:'+county;group=MAYORS[key];cands=[]
 for row in table['rows']:
  cells=row.get('c') or []
  def val(i):return cells[i].get('v') if i<len(cells) and isinstance(cells[i],dict) else None
  def whole(v):return int(v) if type(v)==float and v>=0 and v.is_integer() and v<=2**53-1 else v
  if val(0) is None or not val(1):continue
  if str(val(1)).strip() in ('合計','總計','合计','总计'):continue
  cands.append({'number':whole(val(0)),'name':val(1),'votes':whole(val(3))})
 votes=media_mayor_rows(group,cands,'number','name','votes')
 return key,{'as_of':stamp(observed),'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'published_media','time_basis':'observed'}
CNA_CALL_URL='https://www.cna.com.tw/news/aipl/202611285005.aspx'
class CNACallSections(HTMLParser):
 def __init__(self):
  super().__init__(convert_charrefs=True);self.heading=None;self.sections=[];self.current=None
 def handle_starttag(self,tag,attrs):
  if tag=='h2':self.heading=[]
  if tag in ('script','style'):self.hidden=getattr(self,'hidden',0)+1
 def handle_endtag(self,tag):
  if tag=='h2' and self.heading is not None:
   self.current=[''.join(self.heading).strip(),[]];self.sections.append(self.current);self.heading=None
  if tag in ('script','style'):self.hidden=max(0,getattr(self,'hidden',0)-1)
 def handle_data(self,data):
  if getattr(self,'hidden',0):return
  if self.heading is not None:self.heading.append(data)
  elif self.current is not None and data.strip():self.current[1].append(data.strip())
def cna_call_parse(body):
 if '2026/11/28' not in body or '九合一' not in body:raise ValueError('中央社文章日期/类别不符')
 p=CNACallSections();p.feed(body)
 by_city={}
 for key,g in MAYORS.items():
  for name in (g[0].get('cityOriginal',''),g[0].get('cityDisplay','')):
   if name:by_city[city_token(name)]=key
 seen=set();out={}
 for heading,chunks in p.sections:
  key=by_city.get(city_token(heading))
  if not key:continue
  if key in seen:raise ValueError('中央社县市标题重复')
  seen.add(key)
  # Only the explicit self-declaration label, not biographies, leads or headline mentions.
  flags=[i for i,t in enumerate(chunks) if re.fullmatch(r'自行宣布當選(?:[（(][^）)]{1,30}[）)])?',t)]
  if not flags:continue
  if len(flags)!=1:raise ValueError('中央社当选标签重复')
  before={candidate_name_token(t) for t in chunks[:flags[0]]}
  matches=[r for r in MAYORS[key] if candidate_name_token(r.get('nameOriginal',r['name'])) in before]
  if len(matches)!=1:raise ValueError('中央社宣布当选姓名不唯一 '+key)
  out[key]=matches[0]['id']
 if seen!=set(MAYORS):raise ValueError('中央社县市名单不完整 '+str(len(seen)))
 return out
def save_cna_calls(calls,observed):
 # Independent of vote totals: even a county with no numeric snapshot may have a reported declaration.
 with LOCK,connect() as db:
  db.execute("DELETE FROM news_calls WHERE source='cna'")
  db.executemany('INSERT INTO news_calls VALUES(?,?,?,?,?)',[('cna',key,rid,observed,CNA_CALL_URL) for key,rid in calls.items()])
def poll_cna_calls():
 # Seed only the four declarations verified in CNA's 18:20 article, without inventing vote counts.
 seed={'mayor:10017':'謝國樑','mayor:10005':'鍾東錦','mayor:09020':'陳玉珍','mayor:09007':'王忠銘'}
 with LOCK,connect() as db:
  if not db.execute("SELECT 1 FROM news_calls WHERE source='cna' LIMIT 1").fetchone():
   for key,name in seed.items():
    matches=[r for r in MAYORS[key] if candidate_name_token(r.get('nameOriginal',r['name']))==candidate_name_token(name)]
    if len(matches)==1:db.execute('INSERT OR IGNORE INTO news_calls VALUES(?,?,?,?,?)',('cna',key,matches[0]['id'],'2026-11-28T18:20:00+08:00',CNA_CALL_URL))
 while now()<END:
  delay=60
  try:
   calls=cna_call_parse(media.get('cna',CNA_CALL_URL))
   # A valid complete page can retract earlier declarations; avoid replacing
   # a populated page with a wholly empty cached pre-count response.
   if calls:save_cna_calls(calls,now().isoformat())
   print('CNA CALLS',json.dumps({'valid':len(calls),'districts':list(calls),'url':CNA_CALL_URL},ensure_ascii=False),flush=True)
  except Exception as e:
   print('CNA CALLS error',type(e).__name__,str(e)[:180],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
  time.sleep(delay)
def poll_cna():
 cursor=0;failures=0;counties=list(CNA_GIDS)
 while now()<END:
  if now()<START:time.sleep(30);continue
  valid=0;errors={};delay=45;checked=now().isoformat()
  for _ in range(6):
   county=counties[cursor%len(counties)];cursor+=1
   try:
    from urllib.parse import urlencode
    url='https://docs.google.com/spreadsheets/d/'+CNA_SHEET+'/gviz/tq?'+urlencode({'gid':CNA_GIDS[county],'headers':1,'tq':'select *','tqx':'out:json'})
    req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/javascript, application/json'})
    with urllib.request.urlopen(req,timeout=9) as res:
     if urlsplit(res.geturl()).hostname!='docs.google.com':raise ValueError('CNA 非公开试算表地址')
     raw=res.read(750001)
     if len(raw)>750000:raise ValueError('CNA 响应过大')
    key,p=cna_parse(raw.decode('utf-8-sig'),county,now().isoformat())
    valid+=save('cna',key,p)!='stale'
    failures=0
   except Exception as e:
    error=('HTTP '+str(e.code)) if isinstance(e,urllib.error.HTTPError) else str(e)[:100]
    errors[error]=errors.get(error,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (401,403,429,503):
     failures+=1;delay=max(retry_delay(e.headers.get('Retry-After') if e.headers else None),min(600,45*2**min(4,failures)));break
   time.sleep(1)
  MEDIA_DIAG['cna']={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'errors':errors,'cursor':cursor,'time_basis':'observed'}
  STATE['cna']={**STATE['cna'],'state':'ok' if valid else 'waiting','message':f'本轮 {valid} 个县市有效回报；时间为采集时间','checked_at':checked,'provenance':'published_media'}
  print('CNA LIVE',json.dumps(MEDIA_DIAG['cna'],ensure_ascii=False),flush=True)
  time.sleep(delay)
NEWTALK_FEED='https://backendapi.newtalk.tw/api/v1/elections/2026-local/mayors/results/all'
def newtalk_parse(doc):
 if doc.get('status') is not True:raise ValueError('媒体接口未成功')
 result=doc['result'];meta=result['meta']
 if meta.get('eventCode')!='2026-local' or meta.get('eventStatus') not in ('running','final'):raise ValueError('非正式开票状态')
 cities=result['cities']
 if not isinstance(cities,list) or len(cities)>22:raise ValueError('县市集合无效')
 out={};bad={};seen=set()
 for c in cities:
  try:
   code=str(c['areaCode']);key='mayor:'+code;g=MAYORS[key]
   if c['contestCode']!='mayor-'+code or city_token(c['areaName']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   if key in seen:out.pop(key,None);raise ValueError('重复县市')
   seen.add(key)
   snapshot=c.get('snapshotId')
   if c.get('isStale') is not False or c.get('health')!='healthy' or c.get('contestStatus') not in ('running','final') or snapshot is None or snapshot=='':raise ValueError('尚无有效快照')
   ts=stamp(c['sourceUpdatedAt'])
   opts=c['options']
   if not isinstance(opts,list) or c['summary']['candidateCount']!=len(opts) or any(o.get('optionType')!='candidate' for o in opts):raise ValueError('名单结构不符')
   votes=media_mayor_rows(g,opts,'ballotNumber','candidateName','votes')
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished','upstream':'CEC','time_basis':'source'}
  except (ValueError,TypeError,KeyError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def poll_newtalk():
 while now()<END:
  delay=60;checked=now().isoformat()
  try:
   doc=json.loads(media.get('newtalk',NEWTALK_FEED))
   rows,bad=newtalk_parse(doc)
   n=sum(save('newtalk',k,v)!='stale' for k,v in rows.items())
   hint=doc['result']['meta'].get('recommendedPollSeconds')
   if type(hint)==int and hint>0:delay=max(60,hint)
   # A publisher-marked stale snapshot must not refresh our last-good data.
   # Report a degraded state even when the underlying HTTP request succeeds.
   health_counts={}
   for c in doc['result']['cities']:
    tag=str(c.get('contestStatus'))+' / '+str(c.get('health'))+' / stale='+str(c.get('isStale'))
    health_counts[tag]=health_counts.get(tag,0)+1
   MEDIA_DIAG['newtalk']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'rejected':bad,'publisher_health':health_counts,'url':NEWTALK_FEED}
   STATE['newtalk']={'state':'ok' if n else 'degraded','message':f'本轮 {n} 个县市有效回报' if n else '上游暂无有效新快照，保留最后通过校验的票数','checked_at':checked,'provenance':'cec_republished'}
  except Exception as e:
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
   MEDIA_DIAG['newtalk']={'checked_at':checked,'state':'error','error':str(e)[:150],'url':NEWTALK_FEED}
   STATE['newtalk']={**STATE['newtalk'],'state':'degraded','message':'接口异常，保留最后有效票数','checked_at':checked}
  print('NEWTALK LIVE',json.dumps(MEDIA_DIAG['newtalk'],ensure_ascii=False),flush=True)
  time.sleep(delay)
CTI_BASE='https://ctinews.com/election/live'
def cti_state(body):
 # Nuxt serializes its public state as a devalue reference table. Decode only
 # the known election state, never execute scripts or decode the static roster.
 m=re.search(r'<script\b[^>]*\bid=["\x27]__NUXT_DATA__["\x27][^>]*>(.*?)</script>',body,re.S|re.I)
 if not m:raise ValueError('中天页面缺少实时状态')
 a=json.loads(m.group(1))
 if not isinstance(a,list) or not 2<=len(a)<=100000:raise ValueError('中天状态结构无效')
 memo={};active=set()
 def decode(i,depth=0):
  if type(i)!=int or not 0<=i<len(a) or depth>80:raise ValueError('中天状态引用无效')
  if i in memo:return memo[i]
  if i in active:raise ValueError('中天状态循环引用')
  active.add(i);v=a[i]
  if isinstance(v,dict):out={k:decode(j,depth+1) for k,j in v.items()}
  elif isinstance(v,list):
   if v and isinstance(v[0],str):
    if v[0] in ('Reactive','ShallowReactive','Ref','ShallowRef') and len(v)==2:out=decode(v[1],depth+1)
    else:raise ValueError('中天实时状态含未知类型')
   else:out=[decode(j,depth+1) for j in v]
  else:out=v
  active.remove(i);memo[i]=out;return out
 # Only follow the state pointer, not the whole app (which includes unrelated sets).
 root=a[1]
 if not isinstance(root,dict) or 'state' not in root:raise ValueError('中天页面根结构不符')
 state=decode(root['state'])
 live=state.get('$slive')
 if not isinstance(live,dict):raise ValueError('中天尚无实时数据')
 # The publisher displays its actual tally update time in Taipei local time.
 # Use this same SSR response's explicit time rather than the settings clock.
 displayed=re.search(r'更新時間\s*[:：]\s*<time\b[^>]*>\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s*</time>',body)
 if displayed:live={**live,'_display_time':displayed[1]}
 return live
def cti_parse_state(live,category,county=None):
 # Locate explicit settings and reported race objects in the live state alone.
 def walk(x):
  if isinstance(x,dict):
   yield x
   for v in x.values():yield from walk(v)
  elif isinstance(x,list):
   for v in x:yield from walk(v)
 objects=list(walk(live))
 settings=[x for x in objects if all(k in x for k in ('mode','phase','updatedAt'))]
 if len(settings)!=1:raise ValueError('中天缺少唯一实时设置')
 cfg=settings[0];mode=str(cfg['mode']).lower();phase=str(cfg['phase']).lower()
 # Accept only explicitly live/real operating modes, never demo, replay or test.
 if mode not in ('live','real','production','official','manual','normal','counting','actual') or any(x in mode+' '+phase for x in ('demo','mock','test','simulat','replay','preview','practice')):raise ValueError('中天非已验证正式报票模式: '+mode+' / '+phase)
 try:ts=stamp(live.get('_display_time') or cfg['updatedAt'])
 except ValueError as e:raise ValueError(str(e)+'; 中天时间='+str(cfg['updatedAt'])[:80]+'; 页面时间='+str(live.get('_display_time'))[:80])
 out={};bad={};seen={}
 for x in objects:
  if not all(k in x for k in ('raceId','reported','candidates','county','progress')):continue
  try:
   rid=x['raceId'];m=re.fullmatch(r'mayor-(\d{5})' if category=='mayor' else r'councilor-(\d{5})-(\d{1,3})',rid)
   if not m:continue
   code=m[1]
   if county and code!=county:continue
   key='mayor:'+code if category=='mayor' else 'council:'+code+':'+m[2].zfill(2)
   g=GROUP[key]
   if str(x['county']['code'])!=code or city_token(x['county']['name']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   if x['reported'] is not True:raise ValueError('尚无有效回报')
   c=x['candidates']
   if not isinstance(c,list) or any(type(y.get('votes'))!=int or y['votes']<0 for y in c):raise ValueError('候选人票数不完整')
   votes=media_mayor_rows(g,c,'no','name','votes')
   # The published progress.counted is total candidate votes, not precincts.
   if number(x['progress']['counted'])!=sum(votes.values()):raise ValueError('候选人合计与发布总票不符')
   if key in seen:
    if seen[key]!=votes:out.pop(key,None);raise ValueError('同页重复选区票数冲突')
    continue
   seen[key]=votes
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,c,'no','cti'),'provenance':'published_media','upstream':'CTI live page','time_basis':'source'}
  except (ValueError,KeyError,TypeError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad,{'mode':mode,'phase':phase,'updated_at':ts,'settings_time':str(cfg['updatedAt'])[:80],'time_basis':'displayed' if live.get('_display_time') else 'settings'}
def poll_cti():
 codes=[k.split(':')[1] for k in MAYORS];cursor=0
 while now()<END:
  delay=60;counts={};bad={};metadata={}
  jobs=[('mayor',None,CTI_BASE+'?region=%E5%85%AD%E9%83%BD&tab=mayor')]
  # Four county pages per round, reusing the source's own route convention.
  for _ in range(4):
   code=codes[cursor%len(codes)];cursor+=1
   jobs.append(('council',code,CTI_BASE+'/map/councilor/'+code))
  for category,code,url in jobs:
   try:
    live=cti_state(media.get('cti',url))
    rows,reject,meta=cti_parse_state(live,category,code)
    metadata[category]=meta
    counts[category]=counts.get(category,0)+sum(save('cti',k,p)!='stale' for k,p in rows.items())
    for k,v in reject.items():bad[k]=bad.get(k,0)+v
   except Exception as e:
    error=str(e)[:180];bad[error]=bad.get(error,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
     delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));break
   time.sleep(1)
  n=sum(counts.values());checked=now().isoformat()
  MEDIA_DIAG['cti']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'categories':counts,'rejected':bad,'metadata':metadata,'url':CTI_BASE}
  STATE['cti']={'state':'ok' if n else 'degraded','message':f'本轮县市长 {counts.get("mayor",0)}、议员 {counts.get("council",0)} 个有效地区' if n else '中天暂未返回通过校验的实时票数','checked_at':checked,'provenance':'published_media'}
  print('CTI LIVE',json.dumps(MEDIA_DIAG['cti'],ensure_ascii=False),flush=True)
  time.sleep(delay)
def poll_media(sid):
 if sid=='cti':return poll_cti()
 if sid=='newtalk':return poll_newtalk()
 if sid=='cna':return poll_cna()
 if sid=='voco':return poll_voco()
 if sid=='udn':return poll_udn()
 if sid in ('ebc','setn','tvbs','ltn'):
  return poll_published_media(sid)
 # Separate per-source worker: a failed media connection never blocks CEC.
 next_probe=0;failures=0
 while now()<END:
  try:
   cfg=media.read_config(MEDIA_CONFIG,sid)
   if not cfg:
    if sid in media.LANDING and time.monotonic()>=next_probe:
     next_probe=time.monotonic()+600
     url=media.LANDING[sid]
     try:
      details=media.inspect_public(sid)
      MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'discovery_only',**details}
      print('MEDIA discovery',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
     except Exception as e:
      MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'page_unavailable','error':type(e).__name__}
    time.sleep(60);continue
   if now()<START:
    time.sleep(min(60,max(1,(START-now()).total_seconds())));continue
   body=media.get(sid,cfg['url']);rows,bad=media.normalize(body,cfg,GROUP,stamp,number,norm)
   valid=0
   for key,value in rows.items():
    if save(sid,key,value)!='stale':valid+=1
   checked=now().isoformat()
   MEDIA_DIAG[sid]={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'rejected':bad,'provenance':cfg['provenance']}
   if valid:
    STATE[sid]={'state':'ok','message':f'本轮 {valid} 个选区有效回报','checked_at':checked,'provenance':cfg['provenance']}
    failures=0
   else:failures+=1
   print('MEDIA',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
  except Exception as e:
   failures+=1;MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'error','error':type(e).__name__,'message':str(e)[:100]}
   print('MEDIA',sid,type(e).__name__,str(e)[:100],flush=True)
   if STATE[sid]['state']!='unconfigured':STATE[sid]={**STATE[sid],'state':'degraded','message':'来源异常，保留最后有效票数'}
   if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
    time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  time.sleep(min(300,30*2**min(3,failures)) if failures else 30)
def coverage_audit(items):
 # Compare only complete candidate rosters, against official completed counting.
 expected={**GROUP,**MAYOR_TOWNS}
 labels={}
 for k,g in expected.items():
  r=g[0]
  labels[k]=(r.get('cityDisplay','')+' · '+r.get('townDisplay','')) if k in MAYOR_TOWNS else r.get('district',k)
 for k in MAYOR_TOWN_UNMATCHED:labels['unmatched:'+k]='区划未匹配 '+k
 keys={c:[k for k,g in GROUP.items() if g[0]['category']==c] for c in ('mayor','council','town')}
 keys['mayor-town']=list(MAYOR_TOWNS)+['unmatched:'+k for k in MAYOR_TOWN_UNMATCHED]
 valid={}
 for sid,k,body in items:
  if k not in expected:continue
  p=json.loads(body);rows=p.get('rows',{})
  if set(rows)=={r['id'] for r in expected[k]} and all(type(v)==int and v>=0 for v in rows.values()):valid[sid,k]=p
 def complete(p):return bool(p and type(p.get('total'))==int and p['total']>0 and p.get('sent')==p['total'])
 out={}
 for sid in SOURCES:
  if sid in ('tvbs','setn'):continue
  audit={}
  for cat,ks in keys.items():
   if cat=='mayor-town' and sid not in ('cec','kaivote','udn'):continue
   got=[k for k in ks if (sid,k) in valid]
   missing=[{'id':k,'name':labels[k]} for k in ks if (sid,k) not in valid]
   same=[];different=[];pending=0
   if sid!='cec':
    for k in got:
     official=valid.get(('cec',k))
     if not complete(official):pending+=1;continue
     own=valid[sid,k]
     if own['rows']==official['rows']:same.append(k)
     else:different.append({'id':k,'name':labels[k],'source_complete':complete(own)})
   audit[cat]={'total':len(ks),'reported':len(got),'complete':sum(complete(valid[sid,k]) for k in got),'missing':missing,'same':len(same),'different':different,'awaiting_official':pending}
  out[sid]=audit
 return out
BACKUP_STATUS={'state':'pending'}
def backup_database():
 directory=DB.parent/'backups';directory.mkdir(exist_ok=True)
 # A consistent online SQLite backup, rotating two slots on the existing volume.
 slot=int(now().timestamp()//(3600 if now()<END else 86400))%2
 dest=directory/f'warroom-{slot}.sqlite';temp=directory/f'warroom-{slot}.tmp'
 size=DB.stat().st_size
 if shutil.disk_usage(directory).free<max(32*1024*1024,size*2):raise OSError('insufficient backup disk space')
 if temp.exists():temp.unlink()
 try:
  with connect() as src:
   target=sqlite3.connect(temp)
   try:
    src.backup(target,pages=256,sleep=.05)
    if target.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('backup integrity check failed')
   finally:target.close()
  os.replace(temp,dest)
 finally:
  if temp.exists():temp.unlink()
 BACKUP_STATUS.update(state='ok',last_success=now().isoformat(),size_bytes=dest.stat().st_size)
 print('DATABASE BACKUP OK',dest.name,dest.stat().st_size,flush=True)
def backup_loop():
 while True:
  try:backup_database()
  except Exception as e:
   BACKUP_STATUS.update(state='error');print('DATABASE BACKUP ERROR',type(e).__name__,str(e)[:150],flush=True)
  time.sleep(3600 if now()<END else 86400)
def latest_uncached():
 with connect() as db:
  items=db.execute("SELECT s.source,s.district,s.payload FROM snapshots s JOIN (SELECT source,district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY source,district) a ON s.rowid=a.id").fetchall()
  checks={(s,d):(checked,stamp) for s,d,checked,stamp in db.execute('SELECT source,district,checked,stamp FROM checks')}
  partials=db.execute('SELECT source,district,payload FROM partial_tallies').fetchall()
  calls=db.execute('SELECT source,district,candidate,stamp,url FROM news_calls').fetchall()
 result={s:{**x,**STATE[s],'data':{}} for s,x in SOURCES.items()}
 for s,d,p in items:
  if s in result and d in GROUP:
   item=json.loads(p)
   if (s,d) in checks:item['checked_at'],item['source_updated_at']=checks[s,d]
   result[s]['data'][d]=item
 for sid,d,p in partials:
  if sid in result and d in GROUP:result[sid].setdefault('partial_data',{})[d]=json.loads(p)
 for sid,d,rid,ts,url in calls:
  if sid in result and d in GROUP:result[sid].setdefault('news_calls',{}).setdefault(d,{})[rid]={'as_of':ts,'url':url,'kind':'self_declared'}
 result['cec']['collection']={k:dict(v) for k,v in COLLECTION.copy().items()}
 result['cec']['preflight']=dict(PREFLIGHT)
 result['cec']['collector_failures']=dict(POLL_ERRORS)
 result['cec']['directory']=dict(DIRECTORY)
 for sid,diag in MEDIA_DIAG.copy().items():
  if sid in result:result[sid]['diagnostic']=dict(diag)
 # Persisted source rows remain selectable after restart even before the next poll.
 # Per-source persisted freshness: last successful validation vs actual source timestamp.
 # Observed timestamps are not evidence that a publisher has refreshed its vote feed.
 for sid,x in result.items():
  own=[(checked,source_stamp) for (src,d),(checked,source_stamp) in checks.items() if src==sid]
  latest_check=max((a for a,b in own),default=None)
  source_times=[p.get('source_updated_at') or p.get('as_of') for p in x['data'].values() if p.get('time_basis')!='observed']
  source_times=[t for t in source_times if t]
  with WORKER_LOCK:
   worker=dict(WORKER_STATUS.get(sid if sid in ('kaivote','pts') else 'mayor' if sid=='cec' else 'media:'+sid,{}))
  x['sync']={'last_validated_at':latest_check,'last_published_at':max(source_times,default=None),'worker':worker,'validated_regions':len(own)}
 # Expose diagnostics without treating an HTTP response as a fresh tally.
 for sid,x in result.items():
  if sid=='cec':continue
  diag=x.get('diagnostic',{})
  if diag.get('errors',{}).get('HTTP 429') and not diag.get('valid'):
   x.update(state='degraded',message='上游限流，保留最后有效票数')
 result['cec']['upstream_cooldown_seconds']=int(upstream_delay())
 for sid in ('cec',):
  result[sid]['mayor_town_coverage']={'configured':len(MAYOR_TOWNS),'unmatched':len(MAYOR_TOWN_UNMATCHED),'validated':sum(s==sid and d in MAYOR_TOWNS for s,d,_ in items)}
 result['cec']['coverage']={c:{'configured':sum(1 for g in GROUP.values() if g[0]['category']==c and g[0].get('page')),'total':sum(1 for g in GROUP.values() if g[0]['category']==c)} for c in ('mayor','council','town')}
 result['cec']['coverage']['town']['configured']=len({**TOWN_PROBE_PAGES,**TOWN_PAGES})
 result['cec']['coverage']['town']['directory_confirmed']=len(TOWN_PAGES)
 result['cec']['coverage']['town']['historical_format_probes']=len(TOWN_PROBE_PAGES)
 return {'server_time':now().isoformat(),'sources':result,'coverage_audit':coverage_audit(items),'phase':'before_count' if now()<START else 'counting' if now()<END else 'archive','backup':dict(BACKUP_STATUS)}
def latest():
 with CACHE_LOCK:
  if LATEST_CACHE['payload'] is None or time.monotonic()-LATEST_CACHE['at']>=3:
   payload=latest_uncached()
   raw=json.dumps(payload,ensure_ascii=False,separators=(',',':')).encode()
   LATEST_CACHE.update(at=time.monotonic(),payload=payload,json=raw,gzip=gzip.compress(raw,compresslevel=3))
  return LATEST_CACHE['payload']
def mayor_town_latest(county,source='cec'):
 parent='mayor:'+county
 keys=MAYOR_TOWNS if county=='all' else {k:g for k,g in MAYOR_TOWNS.items() if g[0]['parentDistrict']==parent}
 if county!='all' and parent not in MAYORS:raise ValueError('unknown county')
 pattern='mayor-town:%' if county=='all' else 'mayor-town:'+county+':%'
 with connect() as db:
  rows=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source=? AND district LIKE ? GROUP BY district) a ON s.rowid=a.id",(source,pattern)).fetchall()
  checks={d:(c,s) for d,c,s in db.execute("SELECT district,checked,stamp FROM checks WHERE source=? AND district LIKE ?",(source,pattern))}
 out={}
 for key,body in rows:
  if key not in keys:continue
  item=json.loads(body);g=keys[key][0]
  item.update(name=g['townDisplay'],map_id=g['mapId'],parent_district=g['parentDistrict'])
  if key in checks:item['checked_at'],item['source_updated_at']=checks[key]
  # No local mayor winner status: these are geographical subdivisions only.
  item.pop('marks',None);item.pop('marks_available',None)
  out[g['mapId']]=item
 return {'source':source,'category':'mayor-town','county':county,'configured':len(keys),'validated':len(out),'data':out}
class Handler(BaseHTTPRequestHandler):
 def reply(self,obj,typ='application/json; charset=utf-8',status=200,cache='no-store',precompressed=None):
  b=obj if isinstance(obj,bytes) else json.dumps(obj,ensure_ascii=False,separators=(',',':')).encode()
  encoded='gzip' in self.headers.get('Accept-Encoding','').lower() and len(b)>2048
  if encoded:b=precompressed if precompressed is not None else gzip.compress(b,compresslevel=3)
  self.send_response(status);self.send_header('Content-Type',typ);self.send_header('Content-Length',str(len(b)));self.send_header('Cache-Control',cache);self.send_header('Vary','Accept-Encoding');self.send_header('X-Content-Type-Options','nosniff')
  if encoded:self.send_header('Content-Encoding','gzip')
  self.end_headers()
  try:self.wfile.write(b)
  except (BrokenPipeError,ConnectionResetError):pass
 def do_GET(self):
  u=urlsplit(self.path);q=parse_qs(u.query)
  if u.path=='/health':
   running={k:v.is_alive() for k,v in THREADS.items()}
   collecting=now()<END
   dead=[k for k,v in running.items() if not v] if collecting else []
   with WORKER_LOCK:workers={k:dict(v) for k,v in WORKER_STATUS.items()}
   return self.reply({'ok':True,'collectors_ok':not dead,'worker_status':workers,'dead_collectors':dead,'phase':'before_count' if now()<START else 'counting' if collecting else 'archive','candidates':len(ROSTER),'collectors':running,'collection':COLLECTION.copy(),'preflight':dict(PREFLIGHT),'directory':dict(DIRECTORY)})
  if u.path=='/api/latest':
   latest()
   with CACHE_LOCK:raw,compressed=LATEST_CACHE['json'],LATEST_CACHE['gzip']
   return self.reply(raw,precompressed=compressed)
  if u.path=='/api/roster':return self.reply(ROSTER_PUBLIC,cache='public, max-age=300')
  if u.path=='/api/mayor-towns':
   county=q.get('county',[''])[0]
   if county!='all' and (not re.fullmatch(r'\d{5}',county) or 'mayor:'+county not in MAYORS):return self.reply({'error':'invalid county'},status=400)
   source=q.get('source',['cec'])[0]
   if source!='cec':return self.reply({'error':'invalid source'},status=400)
   return self.reply(mayor_town_latest(county,source))
  if u.path=='/api/history':
   s=q.get('source',[''])[0];d=q.get('district',[''])[0]
   if s not in SOURCES or d not in GROUP:return self.reply({'error':'invalid query'},status=400)
   with connect() as db: rows=db.execute('SELECT payload FROM snapshots WHERE source=? AND district=? ORDER BY stamp,rowid',(s,d)).fetchall()
   return self.reply([json.loads(r[0]) for r in rows])
  if re.fullmatch(r'/maps/\d{5}\.json',u.path):
   path=ROOT/u.path.lstrip('/')
   if path.is_file():return self.reply(path.read_bytes(),cache='public, max-age=3600')
   return self.reply({'error':'not found'},status=404)
  if u.path=='/party-emblems.js':return self.reply((ROOT/'party-emblems.js').read_bytes(),'application/javascript; charset=utf-8',cache='public, max-age=3600')
  if u.path in ('/','/index.html'):return self.reply((ROOT/'index.html').read_bytes(),'text/html; charset=utf-8')
  return self.reply({'error':'not found'},status=404)
ROSTER_PUBLIC=json.dumps([{k:v for k,v in row.items() if not k.endswith('Original')} for row in ROSTER],ensure_ascii=False,separators=(',',':')).encode()
def supervised_worker(name,target,args=()):
 failures=0
 while now()<END:
  started=time.monotonic()
  with WORKER_LOCK:WORKER_STATUS[name]={'state':'running','started_at':now().isoformat(),'restarts':failures}
  try:
   target(*args)
   if now()>=END:break
   reason='worker returned before end of collection'
  except Exception as e:
   reason=type(e).__name__+': '+str(e)[:150]
  # Long-running workers that crash once should not inherit excessive backoff.
  failures=1 if time.monotonic()-started>600 else failures+1
  delay=min(300,15*2**min(4,failures-1))
  with WORKER_LOCK:WORKER_STATUS[name]={'state':'retrying','restarts':failures,'error':reason,'retry_after_seconds':delay,'checked_at':now().isoformat()}
  print('WORKER RECOVERY',name,reason,'retry',delay,flush=True)
  time.sleep(delay)
 with WORKER_LOCK:WORKER_STATUS[name]={'state':'finished','checked_at':now().isoformat(),'restarts':failures}
def start_worker(name,target,args=()):
 th=threading.Thread(target=supervised_worker,args=(name,target,args),name=name,daemon=True)
 THREADS[name]=th;th.start()
if __name__=='__main__':
 threading.Thread(target=backup_loop,daemon=True,name='database-backup').start()
 threading.Thread(target=preflight,daemon=True).start()
 for category in ('mayor','council','mayor-town','town'):start_worker(category,poll_category,(category,))
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','8080'))),Handler).serve_forever()
,x):return 'valid'
  return ''
 pairs=set()
 for table in p.tables:
  for i,row in enumerate(table):
   labels=[label(x) for x in row]
   if 'electorate' in labels and 'valid' in labels and i+1<len(table):
    values=table[i+1]
    if len(values)==len(row):
     try:pairs.add((number(values[labels.index('electorate')]),number(values[labels.index('valid')])))
     except ValueError:pass
  fields={}
  for row in table:
   for i in range(len(row)-1):
    k=label(row[i])
    if k:
     try:fields.setdefault(k,set()).add(number(row[i+1]))
     except ValueError:pass
  if len(fields.get('electorate',[]))==len(fields.get('valid',[]))==1:pairs.add((next(iter(fields['electorate'])),next(iter(fields['valid']))))
 # Some official pages express each field as a separate table or label.
 if not pairs:
  a=re.findall(r'選舉人(?:人)?(?:總)?數\s*[:：]\s*([\d,]+)', ' '.join(p.all))
  b=re.findall(r'有效票數\s*[:：]\s*([\d,]+)', ' '.join(p.all))
  if len(set(a))==len(set(b))==1:pairs.add((number(a[0]),number(b[0])))
 pairs={x for x in pairs if x[1]==expected and x[0]>=x[1] and x[0]>0}
 if len(pairs)!=1:raise ValueError('statistics totals do not reconcile')
 return next(iter(pairs))[0]

def poll_official_electorates():
 # Only equal/under-subscribed races need an electorate for Article 70.
 while now()<END:
  if now()<START:time.sleep(30);continue
  with connect() as db:
   entries=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY district) a ON s.rowid=a.id").fetchall()
   known={g:(n,v) for g,n,v in db.execute('SELECT district,electorate,valid_votes FROM official_electorates')}
  latest={g:json.loads(p) for g,p in entries}
  by_map={g[0]['mapId']:g[0] for g in MAYOR_TOWNS.values()}
  missing=[];checked=0;found=0
  for district,group in GROUP.items():
   first=group[0];cat=first['category']
   if cat not in ('council','town') or len(group)>int(first.get('seats') or 1):continue
   tally=latest.get(district)
   if not tally or tally.get('sent')!=tally.get('total') or not tally.get('total'):continue
   valid=sum(tally['rows'].values())
   if district in known and known[district][1]==valid:continue
   if cat=='town':
    town=by_map.get(district)
    if not town:continue
    group=[{**x,'townOriginal':town['townOriginal']} for x in group]
    page=TOWN_WORKING.get(district) or TOWN_PROBE_PAGES.get(district)
   else:page=first.get('page')
   if not page:continue
   # Candidate pages use T*; official election-overview pages use S*.
   path='S'+page[1:]
   url=CEC_BASE+path
   checked+=1;body=None
   try:
    body=fetch(url)
    n=cec_stat_electorate(body,group,tally)
    with LOCK,connect() as db:db.execute('INSERT OR REPLACE INTO official_electorates VALUES(?,?,?,?)',(district,n,valid,url))
    found+=1
    print('CEC ELECTORATE VERIFIED',json.dumps({'district':district,'electorate':n,'valid_votes':valid,'url':url},ensure_ascii=False),flush=True)
   except Exception as e:
    missing.append(district)
    if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):upstream_pause(retry_delay(e.headers.get('Retry-After') if e.headers else None))
    if body is not None and len(missing)<=2:
     p=Tables();p.feed(body)
     print('CEC ELECTORATE SAMPLE',json.dumps({'district':district,'url':url,'error':str(e),'text':' '.join(p.all)[:1500],'tables':[x[:3] for x in p.tables[:3]]},ensure_ascii=False),flush=True)
   time.sleep(.25)
   if upstream_delay()>0:break
  print('CEC ELECTORATE AUDIT',json.dumps({'checked':checked,'new':found,'missing':missing},ensure_ascii=False),flush=True)
  time.sleep(300)

def fetch(url):
 if urlsplit(url).netloc=='vote.cec.gov.tw' and upstream_delay()>0:raise urllib.error.URLError('upstream cooldown')
 req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json,text/html'})
 with urllib.request.urlopen(req,timeout=10) as r:
  if urlsplit(url).netloc=='vote.cec.gov.tw' and urlsplit(r.geturl()).netloc!='vote.cec.gov.tw':raise ValueError('官方页面重定向至非官方域名')
  b=r.read(4_000_001)
  if len(b)>4_000_000:raise ValueError('响应过大')
  return b.decode(r.headers.get_content_charset() or 'utf-8-sig')
def save(source,district,p):
 digest=hashlib.sha256(json.dumps({k:p.get(k) for k in ('sent','total','rows','marks','marks_available','media_calls','provenance','upstream','time_basis')},sort_keys=True).encode()).hexdigest()
 with LOCK,connect() as db:
  prev=db.execute('SELECT stamp,digest FROM snapshots WHERE source=? AND district=? ORDER BY stamp DESC,rowid DESC LIMIT 1',(source,district)).fetchone()
  last_check=db.execute('SELECT stamp FROM checks WHERE source=? AND district=?',(source,district)).fetchone()
  if (prev and prev[0]>p['as_of']) or (last_check and last_check[0]>p['as_of']):return 'stale'
  checked=now().isoformat()
  db.execute('INSERT INTO checks VALUES(?,?,?,?) ON CONFLICT(source,district) DO UPDATE SET checked=excluded.checked,stamp=MAX(checks.stamp,excluded.stamp)',(source,district,checked,p['as_of']))
  if prev and prev[1]==digest:return 'unchanged'
  db.execute('INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?,?)',(source,district,p['as_of'],checked,digest,json.dumps(p,ensure_ascii=False)))
  return 'saved'
# Rotate pending probes so a single late district cannot block other returns.
CURSORS={}
READY=set()
COLLECTION={}
LAST_OUTCOMES={}
POLL_ERRORS={}
def select_batch(category,items,limit):
 if not items:return []
 offset=CURSORS.get(category,0)%len(items)
 n=min(limit,len(items))
 batch=[items[(offset+i)%len(items)] for i in range(n)]
 CURSORS[category]=(offset+n)%len(items)
 return batch
CEC_SAMPLE_AT={}
TOWN_WORKING={}
TOWN_PATH_TRIES={}
def cec_sample(category,district,body,error):
 # Do not let routine no-return samples hide genuine roster mismatches.
 sample_key=(category,district,'roster') if '姓名不符' in str(error) or '名单未完整匹配' in str(error) else category
 if time.monotonic()-CEC_SAMPLE_AT.get(sample_key,-1000)<(300 if isinstance(sample_key,tuple) else 90):return
 CEC_SAMPLE_AT[sample_key]=time.monotonic()
 p=Tables();p.feed(body)
 txt=re.sub(r'\s+',' ',' '.join(p.all)).strip()
 print('CEC sample',json.dumps({'category':category,'district':district,'error':str(error),'bytes':len(body),'text':txt[:1800],'tail':txt[-700:],'headers':[tab[0] for tab in p.tables if tab][:5]},ensure_ascii=False),flush=True)
 if isinstance(sample_key,tuple):
  group=GROUP.get(district) or MAYOR_TOWNS.get(district) or []
  print('CEC roster mismatch',json.dumps({'district':district,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in group],'observed':[[row[0],row[1]] for tab in p.tables for row in tab if len(row)>=3 and re.fullmatch(r'\\d+',str(row[0]).strip())]},ensure_ascii=False)[:5000],flush=True)
def collect_category(category):
 items=list(MAYOR_TOWNS.items()) if category=='mayor-town' else [(k,g) for k,g in GROUP.items() if g[0]['category']==category and g[0].get('page')]
 if category=='town':
  # Directory discovered paths are used only with strict local title and roster validation.
  by_map={g[0]['mapId']:g[0] for g in MAYOR_TOWNS.values()}
  items=[(k,[{**r,'page':path,'townOriginal':by_map[k]['townOriginal'],'cecCityOriginal':by_map[k]['cecCityOriginal']} for r in GROUP[k]]) for k,path in {**TOWN_PROBE_PAGES,**TOWN_PAGES.copy()}.items() if k in GROUP and k in by_map]
 if not items:return 0
 def one(item):
  district,g=item
  body=None
  try:
   page=g[0]['page']
   if category=='town' and district not in TOWN_PAGES:
    original=TOWN_PROBE_PAGES.get(district,page)
    prefix='D2' if district.split(':')[1] in ('63000','65000','68000','66000','67000','64000') else 'D1'
    options=list(dict.fromkeys([original,original.replace('TD/',prefix+'/',1),original.replace('TD/',('D1' if prefix=='D2' else 'D2')+'/',1)]))
    page=TOWN_WORKING.get(district) or options[TOWN_PATH_TRIES.get(district,0)%len(options)]
    TOWN_PATH_TRIES[district]=TOWN_PATH_TRIES.get(district,0)+1
   body=fetch(SOURCES['cec']['url']+page)
   data=cec_parse(body,g)
   if category=='town':TOWN_WORKING[district]=page
   outcome=save('cec',district,data)
   return 'stale' if outcome=='stale' else 'ok'
  except urllib.error.HTTPError as e:
   if e.code in (429,503):upstream_pause(retry_delay(e.headers.get('Retry-After') if e.headers else None))
   return 'http_'+str(e.code)
  except (TimeoutError,urllib.error.URLError):return 'network'
  except ValueError as e:
   if body is not None:cec_sample(category,district,body,e)
   return 'invalid:'+str(e)[:90]
  except Exception as e:
   print('CEC collector:',category,district,type(e).__name__,str(e)[:120],flush=True)
   return 'error'
 # Small rotating probes until a valid result arrives. Then bounded batches.
 limit=(18 if category=='mayor-town' else 18 if category=='town' else 22 if category=='mayor' else 36) if category in READY else (22 if category=='mayor' else 18 if category=='council' else 12 if category=='town' else 6)
 # Preserve rotating fairness; prioritize unfinished races after the first validated cycle.
 # Resume prioritization immediately on restart when a persisted CEC snapshot exists.
 if category not in READY:
  with connect() as db:
   saved_ids={r[0] for r in db.execute("SELECT DISTINCT district FROM snapshots WHERE source='cec'")}
  if any(k in saved_ids for k,_ in items):READY.add(category)
 if category in READY:
  with connect() as db:
   recent=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY district) a ON s.rowid=a.id").fetchall()
  complete={d for d,p in recent if (lambda x:x['sent']==x['total'])(json.loads(p))}
  covered={d for d,_ in recent}
  missing=[x for x in items if x[0] not in covered]
  active=[x for x in items if x[0] in covered and x[0] not in complete]
  done=[x for x in items if x[0] in complete]
  # Prefer missing districts without starving unfinished or completed ones,
  # preserving the original bounded request budget and rotating fairness.
  if missing and (active or done):
   m=min(len(missing),max(1,limit//3))
   n=min(len(done),max(1,limit//6),limit-m) if done else 0
   a=min(len(active),limit-m-n)
   remaining=limit-m-n-a
   extra=min(len(missing)-m,remaining);m+=extra;remaining-=extra
   n+=min(len(done)-n,remaining)
   batch=select_batch(category+':missing',missing,m)+select_batch(category+':active',active,a)+select_batch(category+':done',done,n)
  elif active and done:
   n=min(len(done),max(1,limit//6))
   batch=select_batch(category+':active',active,limit-n)+select_batch(category+':done',done,n)
  else:batch=select_batch(category,items,limit)
 else:batch=select_batch(category,items,limit)
 with ThreadPoolExecutor(max_workers=1 if category in ('mayor-town','town') else 3) as ex: outcomes=list(ex.map(one,batch))
 count=outcomes.count('ok')
 if count:READY.add(category)
 observed=now().isoformat()
 for (district,_),outcome in zip(batch,outcomes):LAST_OUTCOMES[district]={'checked_at':observed,'outcome':outcome}
 with connect() as db:
  latest_rows=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY district) a ON s.rowid=a.id").fetchall()
 current={k:json.loads(v) for k,v in latest_rows}
 covered=sum(k in current for k,_ in items);completed=sum(k in current and current[k]['sent']==current[k]['total'] for k,_ in items)
 errors={x:outcomes.count(x) for x in set(outcomes)}
 COLLECTION[category]={'checked_at':observed,'districts':len(items),'checked':len(batch),'validated':count,'covered':covered,'complete':completed,'outcomes':errors}
 # Publish concise, exact gap IDs and progress to production logs for reconciliation.
 missing_ids=[k for k,_ in items if k not in current]
 incomplete=[{'district':k,'sent':current[k]['sent'],'total':current[k]['total'],'as_of':current[k]['as_of'],'last_outcome':LAST_OUTCOMES.get(k,{}).get('outcome')} for k,_ in items if k in current and current[k]['sent']!=current[k]['total']]
 COLLECTION[category]['missing_districts']=missing_ids
 COLLECTION[category]['incomplete_districts']=incomplete
 print('CEC',category,json.dumps(COLLECTION[category],ensure_ascii=False),flush=True)
 return count
def preflight():
 # Root only before polls open; never ingest pre-election votes.
 while now()<START:
  try:
   body=fetch(CEC_BASE)
   inspect_directory(body)
   PREFLIGHT.update(state='reachable',checked_at=now().isoformat(),message='计票入口可访问；正式票数尚未验证')
  except Exception as e:
   PREFLIGHT.update(state='unavailable',checked_at=now().isoformat(),message=type(e).__name__+': '+str(e)[:100])
  print('CEC preflight',json.dumps(PREFLIGHT,ensure_ascii=False),flush=True)
  delay=(START-now()).total_seconds()
  if delay<=0:break
  time.sleep(min(300,max(1,delay)))
def poll_category(category):
 start=START+datetime.timedelta(minutes=3) if category=='mayor-town' else START
 while now()<start:time.sleep(min(15,max(1,(start-now()).total_seconds())))
 failures=0;next_directory=0
 while now()<END:
  if upstream_delay()>0:
   time.sleep(min(30,max(1,upstream_delay())));continue
  if category=='town' and time.monotonic()>=next_directory:
   next_directory=time.monotonic()+300
   try:inspect_directory(fetch(CEC_BASE))
   except Exception as e:print('CEC directory unavailable',type(e).__name__,str(e)[:100],flush=True)
  if category=='town' and not (TOWN_PROBE_PAGES or TOWN_PAGES):time.sleep(300);continue
  try:
   # Give official county/council collectors priority if upstream is rate-limiting.
   if category in ('mayor-town','town') and any(k in COLLECTION.get(c,{}).get('outcomes',{}) for c in ('mayor','council') for k in ('http_429','http_503')):
    time.sleep(120);continue
   count=collect_category(category);diagnostic=COLLECTION.get(category,{})
   failures=0 if count else failures+1
   POLL_ERRORS[category]=failures
   if category=='mayor':
    STATE['cec']={'state':'ok' if count else ('degraded' if diagnostic.get('covered') else 'waiting'),'message':f'县市长本轮 {count} 个选区通过校验；累计 {diagnostic.get("covered",0)}/{diagnostic.get("districts",0)}','checked_at':now().isoformat()}
  except Exception as e:
   failures+=1;POLL_ERRORS[category]=failures
   print('CEC poll:',category,type(e).__name__,str(e)[:120],flush=True)
  diag=COLLECTION.get(category,{})
  if diag.get('districts',0)>0 and diag.get('complete')==diag['districts']:delay=300
  elif now()>=datetime.datetime(2026,11,29,12,tzinfo=TZ):delay=300
  elif failures:
   # A valid HTTP response with no ballots yet is normal during first returns.
   errors=diag.get('outcomes',{})
   waiting=bool(errors) and all(k.startswith('invalid:') for k in errors)
   delay=(30 if category in ('mayor','council') else 60) if waiting else min(300,30*2**min(3,failures-1))
  else:delay=60 if category=='mayor-town' else 45 if category=='mayor' else 20
  if category in ('mayor-town','town'):delay=max(delay,60)
  # Respect overload signals and never hammer an unavailable upstream.
  if any(k in diag.get('outcomes',{}) for k in ('http_429','http_503','http_403')):delay=max(delay,90)
  time.sleep(delay)
 if category=='mayor':STATE['cec']={'state':'finished','message':'采集时段结束，保留最后有效数据'}
MEDIA_DIAG={}
MEDIA_CONFIG=Path(os.environ.get('MEDIA_CONFIG_PATH',str(DB.parent/'media-feeds.json')))
KAIVOTE_MISMATCH_LOGGED=set()
def kaivote_parse(doc):
 # Real schema-2 envelope verified by production probe. Nested records are
 # accepted only when their geography, current timestamp and entire roster match.
 if not isinstance(doc,dict) or doc.get('schema')!=2:raise ValueError('未知开票网 schema')
 if doc.get('stage')=='prior' and not doc.get('generatedAt'):return {},{}
 if doc.get('stage') not in ('prior','count','counting','live','final','complete','completed','finished'):raise ValueError('非本届即时计票阶段')
 if doc.get('year') is not None and str(doc['year'])!='2026':raise ValueError('非2026年结果')
 if doc.get('voteDate') and str(doc['voteDate'])[:10]!='2026-11-28':raise ValueError('非本次投票日')
 generated=stamp(doc.get('generatedAt'))
 def get(obj,*keys):
  return next((obj[k] for k in keys if k in obj and obj[k] is not None),None)
 def token(v):
  return norm(v).translate(str.maketrans({'縣':'县','區':'区','鄉':'乡','鎮':'镇','東':'东','蘭':'兰','蓮':'莲','義':'义','雲':'云','門':'门','連':'连','園':'园','萬':'万','鳳':'凤','龜':'龟','龍':'龙','橋':'桥','豐':'丰'}))
 def equal(a,b):
  a,b=token(a),token(b)
  return a==b or (a.isdigit() and b.isdigit() and int(a)==int(b))
 groups={**GROUP,**MAYOR_TOWNS}
 geographic={g[0]['mapId']:g[0] for g in MAYOR_TOWNS.values()}
 def match(cat,key,g,context):
  parts=key.split(':');county=parts[1];row=g[0]
  ct=[county,row.get('cityOriginal'),row.get('cityDisplay'),row.get('cecCityOriginal')]
  if any(equal(x,key) for x in context):return True
  if cat in ('town','mayor-town') and any(equal(x,county+parts[-1][-3:]) for x in context):return True
  if not any(equal(x,v) for x in context for v in ct if v):return False
  if cat=='mayor':return True
  if cat=='council':
   n=parts[-1]
   if not n.isdigit():return False
   targets=[n,'第'+str(int(n))+'選區','第'+str(int(n))+'選舉區',row.get('district')]
  else:
   geo=row if cat=='mayor-town' else geographic.get(key,{})
   targets=[parts[-1][-3:],geo.get('townOriginal'),geo.get('townDisplay')]
  return any(equal(x,v) for x in context for v in targets if v)
 def candidate_rows(obj):
  for field in ('candidates','rows','results','candidateVotes','candidateResults','votes'):
   val=obj.get(field)
   if isinstance(val,list) and val and all(isinstance(x,dict) and get(x,'name','candidateName','cand_name','姓名') is not None for x in val):return val
   if isinstance(val,dict) and val and all(isinstance(x,dict) and get(x,'name','candidateName','cand_name','姓名') is not None for x in val.values()):return [{**x,'_key':k} for k,x in val.items()]
  return None
 def validate(obj,cands,g):
  expected={r['number']:r for r in g};votes={}
  for c in cands:
   no=number(get(c,'number','no','candNo','candidateNo','cand_no','號次','_key'));r=expected.get(no)
   name=get(c,'name','candidateName','cand_name','姓名')
   if not r or r['id'] in votes or (name is not None and not dual_name_match(g,r,name)) or (name is None and g[0]['category']!='mayor-town'):raise ValueError('候选人名单不符')
   votes[r['id']]=number(get(c,'votes','vote','voteCount','count','tks','得票數'))
  if set(votes)!={r['id'] for r in g}:raise ValueError('候选人名单不完整')
  sent=get(obj,'sent','received','reported','boxesSent','stationsReported','tbox_rcv');total=get(obj,'total','expected','boxesTotal','stationsTotal','tbox_tot')
  if isinstance(obj.get('stations'),dict):
   sent=obj['stations'].get('reported');total=obj['stations'].get('total')
  if sent is None and total is None:
   if not any(votes.values()):raise ValueError('尚无有效票数')
  elif sent is None or total is None:raise ValueError('回报进度字段不完整')
  else:
   sent,total=number(sent),number(total)
   if not 0<sent<=total:raise ValueError('尚无有效回报')
  ts=get(obj,'updatedAt','asOf','as_of','updated','record_time','timestamp')
  ts=stamp(ts) if ts is not None else generated
  if doc.get('stage')=='prior' and (ts is None or sent is None or not any(votes.values())):raise ValueError('选前状态未有实际回报')
  return {'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
 out={};bad={};seen=set()
 for field,cat in [('mayors','mayor'),('mayorTowns','mayor-town'),('council','council'),('townMayors','town')]:
  expected=[(k,g) for k,g in groups.items() if g[0]['category']==cat]
  def walk(obj,path=()):
   if isinstance(obj,list):
    for item in obj:walk(item,path)
   elif isinstance(obj,dict):
    ctx=path+tuple(str(obj[k]) for k in ('county','countyCode','city','cityCode','countyName','cityName','district','districtId','districtCode','districtNo','districtName','town','townCode','townName','township','townshipCode','area','areaCode','code','id','name') if isinstance(obj.get(k),(str,int)))
    cs=candidate_rows(obj)
    if cat=='mayor-town' and isinstance(obj.get('candidates'),list) and obj['candidates'] and all(isinstance(c,dict) and 'no' in c and 'votes' in c for c in obj['candidates']):
     cs=obj['candidates']
    if cs:
     matches=[(k,g) for k,g in expected if match(cat,k,g,ctx)]
     if len(matches)!=1:bad[field]=bad.get(field,0)+1;return
     k,g=matches[0]
     if k in seen:out.pop(k,None);bad[field]=bad.get(field,0)+1;return
     seen.add(k)
     try:
      if cat=='mayor-town':
       title=token(obj.get('title',''));geo=g[0];town=token(geo.get('townOriginal',''));city=token(geo.get('cecCityOriginal',''))
       if not town or town not in title or (city and city not in title) or '候選人得票數' not in title:raise ValueError('乡镇标题不匹配')
      out[k]=validate(obj,cs,g)
     except (ValueError,TypeError,KeyError) as e:
      bad[field]=bad.get(field,0)+1
      reason=str(e)
      if reason=='候选人名单不符' and k not in KAIVOTE_MISMATCH_LOGGED:
       KAIVOTE_MISMATCH_LOGGED.add(k)
       print('KAIVOTE roster mismatch',json.dumps({'district':k,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in g],'observed':[[get(c,'number','no','candNo','candidateNo','cand_no','號次','_key'),get(c,'name','candidateName','cand_name','姓名')] for c in cs]},ensure_ascii=False)[:5000],flush=True)
     return
    for k,v in obj.items():
     if isinstance(v,(dict,list)):walk(v,ctx+(str(k),))
  walk(doc.get(field,{}))
 return out,bad
def poll_kaivote():
 etag=None;last_full=0
 while now()<END:
  try:
   if time.monotonic()-last_full>=60:etag=None;last_full=time.monotonic()
   req=urllib.request.Request(SOURCES['kaivote']['url'],headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json','Cache-Control':'no-cache',**({'If-None-Match':etag} if etag else {})})
   with urllib.request.urlopen(req,timeout=12) as res:
    if urlsplit(res.geturl()).hostname not in ('kaivote.com','www.kaivote.com'):raise ValueError('非开票网域名')
    raw=res.read(12_000_001)
    if len(raw)>12_000_000:raise ValueError('响应过大')
    doc=json.loads(raw)
    def shape(x,depth=0):
     if depth>=9:return type(x).__name__
     if isinstance(x,dict):return {str(k):shape(v,depth+1) for k,v in list(x.items())[:8]}
     if isinstance(x,list):return [shape(x[0],depth+1)] if x else []
     return x if isinstance(x,(int,float,bool)) or x is None else str(x)[:100]
    try:rows,bad=kaivote_parse(doc)
    except (ValueError,TypeError,KeyError):
     print('KAIVOTE envelope',json.dumps({'stage':doc.get('stage'),'generatedAt':doc.get('generatedAt'),'sample':{k:shape(doc.get(k)) for k in ('mayors','mayorTowns','council','townMayors')}},ensure_ascii=False)[:14000],flush=True)
     raise
    valid=sum(save('kaivote',k,v)!='stale' for k,v in rows.items())
    diag={'checked_at':now().isoformat(),'state':'validated' if valid else 'no_valid_rows','bytes':len(raw),'keys':list(doc),'stage':doc.get('stage'),'valid':valid,'rejected':bad}
    if not valid:diag['sample']={k:shape(next(iter(doc.get(k,{}).values()),{}) if isinstance(doc.get(k),dict) else doc.get(k),0) for k in ('mayors','mayorTowns','council','townMayors')}
    MEDIA_DIAG['kaivote']=diag
    print('KAIVOTE',json.dumps(diag,ensure_ascii=False)[:12000],flush=True)
    STATE['kaivote']={'state':'ok' if valid else 'waiting','message':f'本轮 {valid} 个地区通过校验' if valid else '公开API可访问，等待有效票数','checked_at':diag['checked_at'],'provenance':'cec_republished'}
    etag=res.headers.get('ETag')
  except urllib.error.HTTPError as e:
   if e.code!=304:
    STATE['kaivote']={**STATE['kaivote'],'state':'degraded','message':'开票网接口异常，保留最后有效票数'}
    MEDIA_DIAG['kaivote']={'checked_at':now().isoformat(),'state':'error','http':e.code}
    print('KAIVOTE HTTP',e.code,flush=True)
    if e.code in (429,503):time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  except Exception as e:
   STATE['kaivote']={**STATE['kaivote'],'state':'degraded','message':'开票网接口或字段校验异常，保留最后有效票数'}
   MEDIA_DIAG['kaivote']={'checked_at':now().isoformat(),'state':'error','error':type(e).__name__,'message':str(e)[:100]}
   print('KAIVOTE error',type(e).__name__,str(e)[:100],flush=True)
  time.sleep(30 if now()>=START else min(60,max(1,(START-now()).total_seconds())))
def pts_parse(doc):
 # PTS 2026 public results feed: county code + official candidate ballot number.
 # Reject stale test snapshots and incomplete rosters; no synthetic zero filling.
 ts=stamp(doc.get('record_time'))
 counties=doc.get('counties')
 if not isinstance(counties,list):raise ValueError('县市集合无效')
 out={};seen=set();bad=0
 for c in counties:
  try:
   key='mayor:'+str(c['county'])
   if key not in MAYORS:raise ValueError('县市代码不符')
   if key in seen:out.pop(key,None);raise ValueError('重复县市')
   seen.add(key)
   group=MAYORS[key];expected={r['number']:r for r in group}
   sent,total=number(c['tbox_rcv']),number(c['tbox_tot'])
   if not 0<sent<=total:raise ValueError('尚无有效回报')
   votes={}
   for cand in c['candidates']:
    no=number(cand['cand_no']);r=expected.get(no)
    if not r or r['id'] in votes:raise ValueError('候选人号次不符')
    name=cand.get('cand_name') or cand.get('name')
    if name is not None and norm(name)!=norm(r.get('nameOriginal',r['name'])):raise ValueError('候选人姓名不符')
    votes[r['id']]=number(cand['tks'])
   if set(votes)!={r['id'] for r in group}:raise ValueError('候选人名单不完整')
   out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
  except (ValueError,TypeError,KeyError) as e:
   bad+=1
   if bad==1:print('PTS rejected sample',str(e),json.dumps(media.json_shape(c),ensure_ascii=False)[:1800],flush=True)
 return out,bad
PTS_PAGE='https://news.pts.org.tw/projects/2026-election/election/'
PTS_API='https://news.pts.org.tw/projects/2026-election/api/public/election/2026/'
def pts_get(url):
 if urlsplit(url).scheme!='https' or urlsplit(url).hostname!='news.pts.org.tw':raise ValueError('非公视域名')
 req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json,text/html,application/javascript'})
 with urllib.request.urlopen(req,timeout=12) as res:
  if urlsplit(res.geturl()).hostname!='news.pts.org.tw':raise ValueError('非公视域名')
  raw=res.read(3_000_001)
  if len(raw)>3_000_000:raise ValueError('响应过大')
 return raw.decode('utf-8-sig')
def pts_discover():
 body=pts_get(PTS_PAGE);parser=media.Assets();parser.feed(body)
 scripts=[urljoin(PTS_PAGE,u) for u in parser.urls if re.search(r'\.js(?:\?|$)',u) and urlsplit(urljoin(PTS_PAGE,u)).hostname=='news.pts.org.tw']
 candidates=set();contexts=[];queue=list(dict.fromkeys(scripts));seen=set()
 # Trace route module imports and runtime configuration, rather than guess endpoint names.
 for url,raw in [(PTS_PAGE,body)]:
  for m in re.finditer(r'(?i)(?:apiBase|baseURL|/api/public/election|runtimeConfig|electionApi)',raw):
   if len(contexts)<12:contexts.append({'url':url,'text':raw[max(0,m.start()-100):m.end()+180]})
 while queue and len(seen)<32:
  url=queue.pop(0)
  if url in seen:continue
  seen.add(url)
  try:raw=pts_get(url)
  except Exception as e:
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):raise
   continue
  for m in re.finditer(r'["\x27](\./[A-Za-z0-9_-]+\.js)["\x27]',raw):
   u=urljoin(url,m[1])
   if u not in seen and u not in queue:queue.append(u)
  for m in re.finditer(r'(?i)/api/public/election|(?:loadCouncil|fetchCouncil|councilResults|councilRoster|councilVotes|councilSummary|apiBase|mayors)[^;]{0,100}(?:fetch|json|/council|/mayors)|["\x27\x60][^"\x27\x60]{0,100}/(?:council|district|mayors|head|roster)[^"\x27\x60]{0,100}["\x27\x60]',raw):
   if len(contexts)<65:contexts.append({'url':url,'text':raw[max(0,m.start()-90):m.end()+160]})
  for m in re.finditer(r'(?i)(?:https://news\.pts\.org\.tw)?(?:/projects/2026-election)?/api/public/election/(?:2026/)?[a-z][a-z0-9_-]*',raw):
   u=m[0]
   if re.search(r'council|district',u,re.I):candidates.add(PTS_API+u.rstrip('/').split('/')[-1])
 print('PTS DISCOVERY',json.dumps({'scripts_checked':len(seen),'contexts':contexts,'candidates':sorted(candidates)},ensure_ascii=False)[:28000],flush=True)
 return candidates
def pts_council_parse(doc):
 # Same documented PTS election feed conventions; only accept explicit
 # county and district identifiers and full candidate rows.
 ts=stamp(doc.get('record_time'))
 counties=doc.get('counties')
 if not isinstance(counties,list):raise ValueError('议员县市集合无效')
 out={};seen=set();bad={}
 for c in counties:
  code=str(c.get('county',''))
  districts=c.get('districts')
  if not isinstance(districts,list):continue
  for d in districts:
   try:
    district=d.get('district') or d.get('district_no') or d.get('district_code') or d.get('elect_dist')
    if district is None:raise ValueError('缺少选区代码')
    key='council:'+code+':'+str(number(district)).zfill(2)
    g=GROUP[key]
    if key in seen:out.pop(key,None);raise ValueError('重复选区')
    seen.add(key)
    sent,total=number(d['tbox_rcv']),number(d['tbox_tot'])
    if not 0<sent<=total:raise ValueError('尚无有效回报')
    votes=media_mayor_rows(g,[{'no':x['cand_no'],'name':x.get('cand_name') or x.get('name'),'votes':x['tks']} for x in d['candidates']],'no','name','votes')
    out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished'}
   except (ValueError,TypeError,KeyError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def poll_pts():
 council_url=None;next_discovery=0;pts_detail_cursor=0
 while now()<END:
  delay=60;counts={};bad={};checked=now().isoformat()
  try:
   doc=json.loads(pts_get(SOURCES['pts']['url']))
   rows,rejected=pts_parse(doc)
   counts['mayor']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['mayor']=rejected
   MEDIA_DIAG['pts']={'checked_at':checked,'state':'validated' if counts['mayor'] else 'no_valid_rows','valid':counts['mayor'],'rejected':rejected,'record_time':doc.get('record_time')}
   STATE['pts']={'state':'ok' if counts['mayor'] else 'waiting','message':f'本轮 {counts["mayor"]} 个县市有效回报','checked_at':checked,'provenance':'cec_republished'}
   print('PTS',json.dumps(MEDIA_DIAG['pts'],ensure_ascii=False),flush=True)
  except Exception as e:
   STATE['pts']={**STATE['pts'],'state':'degraded','message':'公视接口等待有效回报或校验异常'}
   print('PTS error',type(e).__name__,str(e)[:140],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
    time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  # Explicit public route found in PTS's CylyqOMV.js. Inspect actual schema before activating.
  if time.monotonic()>=next_discovery:
   try:
    for route in ('councils-v2/63000','mayors/63000'):
     doc=json.loads(pts_get(PTS_API+route))
     print('PTS VERIFIED ROUTE',route,json.dumps(media.json_shape(doc),ensure_ascii=False)[:15000],flush=True)
   except Exception as e:print('PTS VERIFIED ROUTE error',str(e)[:160],flush=True)
  try:
   if not council_url and time.monotonic()>=next_discovery:
    next_discovery=time.monotonic()+600
    candidates=set()
    try:candidates=pts_discover()
    except Exception as e:print('PTS DISCOVERY error',str(e)[:180],flush=True)
    # Read-only probes; only a verified full response may be activated.
    # Previous guessed endpoints returned 404; do not repeat them.
    for url in sorted(candidates)[:6]:
     try:
      doc=json.loads(pts_get(url))
      print('PTS COUNCIL PROBE',url,json.dumps(media.json_shape(doc),ensure_ascii=False)[:9000],flush=True)
      rows,rejected=pts_council_parse(doc)
      if rows:
       council_url=url
       counts['council']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['council']=rejected;break
     except Exception as e:
      print('PTS COUNCIL PROBE error',url,str(e)[:120],flush=True)
      if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
       delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));break
   elif council_url:
    doc=json.loads(pts_get(council_url));rows,rejected=pts_council_parse(doc)
    counts['council']=sum(save('pts',k,v)!='stale' for k,v in rows.items());bad['council']=rejected
  except Exception as e:
   print('PTS COUNCIL error',str(e)[:160],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
  if counts.get('council'):
   MEDIA_DIAG['pts'].update(state='validated',valid=sum(counts.values()),categories=counts,council_url=council_url)
   STATE['pts'].update(state='ok',message=f'本轮县市长 {counts.get("mayor",0)}、议员 {counts["council"]} 个有效地区')
  print('PTS SYNC',json.dumps({'counts':counts,'rejected':bad,'council_url':council_url},ensure_ascii=False),flush=True)
  time.sleep(delay)
EBC_FEED='https://s3-ap-northeast-1.amazonaws.com/img.news.ebc.net.tw/vote2026/vote2026.json'
LTN_CHANNELS={'setn':'SET','tvbs':'TVBS','ltn':'CEC'}
LTN_CODES={2:'63000',3:'65000',4:'68000',5:'66000',6:'67000',7:'64000',21:'10017',22:'10018',10:'10004',11:'10005',18:'10015',17:'10002',24:'09020',25:'09007',12:'10007',13:'10008',14:'10009',23:'10020',15:'10010',16:'10013',19:'10014',20:'10016'}
def city_token(x):
 return norm(x).translate(str.maketrans({'縣':'县','園':'园','東':'东','蘭':'兰','義':'义','雲':'云','蓮':'莲','門':'门','連':'连','灣':'湾'}))
def candidate_name_token(name):
 # Only typographic equivalents; do not equate different given-name characters.
 value=norm(name).translate(str.maketrans({'黃':'黄','啓':'啟','豊':'豐','’':"'",'ʼ':"'",'‘':"'",'＇':"'"}))
 return re.sub(r'[·・‧•･．.]','',value)
def media_mayor_rows(group,cands,no_key,name_key,vote_key,allow_zero=False,name_match=None):
 expected={r['number']:r for r in group};votes={}
 if not isinstance(cands,list):raise ValueError('候选人集合无效')
 for c in cands:
  no=number(c[no_key]);r=expected.get(no)
  if not r or r['id'] in votes or not (name_match(group,r,c[name_key]) if name_match else candidate_name_token(c[name_key])==candidate_name_token(r.get('nameOriginal',r['name']))):raise ValueError('候选人号次/姓名不符')
  value=c.get(vote_key)
  if value is None or value=='':continue
  votes[r['id']]=number(value)
 if set(votes)!={r['id'] for r in group}:raise ValueError('候选人名单不完整')
 if not allow_zero and not any(votes.values()):raise ValueError('尚无实际票数')
 return votes
def ebc_parse(doc):
 ts=stamp(doc['update']);out={};bad={};seen=set()
 for area in doc['data']:
  for city in area['city']:
   try:
    name=city_token(city['city_name'])
    matches=[(k,g) for k,g in MAYORS.items() if name in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay','')))]
    if len(matches)!=1:raise ValueError('县市不匹配')
    key,g=matches[0]
    if key in seen:out.pop(key,None);raise ValueError('重复县市')
    seen.add(key)
    votes=media_mayor_rows(g,city['candidate'],'can_id','name','count')
    out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'independent'}
   except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def ltn_stamp(value):
 t=str(value or '').strip()
 if re.fullmatch(r'\d{10}',t):t='2026-'+t[:2]+'-'+t[2:4]+'T'+t[4:6]+':'+t[6:8]+':'+t[8:10]+'+08:00'
 elif re.fullmatch(r'\d{14}',t):t=t[:4]+'-'+t[4:6]+'-'+t[6:8]+'T'+t[8:10]+':'+t[10:12]+':'+t[12:14]+'+08:00'
 return stamp(t)
def ltn_partial_rows(cands,g,vote_key,observed,time_key=None):
 # Never fill missing candidates or combine partial snapshots across times.
 expected={r['number']:r for r in g};rows={};times={};seen=set()
 if not isinstance(cands,list):raise ValueError('候选人集合无效')
 for c in cands:
  no=number(c['Number']);r=expected.get(no)
  if not r or no in seen or candidate_name_token(c['Name'])!=candidate_name_token(r.get('nameOriginal',r['name'])):raise ValueError('候选人不符')
  seen.add(no)
  try:
   v=number(c.get(vote_key))
   t=ltn_stamp(c[time_key]) if time_key else stamp(observed)
  except (ValueError,KeyError,TypeError):continue
  rows[r['id']]=v;times[r['id']]=t
 if not rows or not any(rows.values()) or len(rows)==len(g):return None
 return {'as_of':max(times.values()),'rows':rows,'candidate_times':times,'expected':len(g),'partial':True,'provenance':'published_media','upstream':'LTN relay','time_basis':'source' if time_key else 'observed'}
def save_partial(source,key,p):
 if not p:return False
 with LOCK,connect() as db:
  prev=db.execute('SELECT stamp,payload FROM partial_tallies WHERE source=? AND district=?',(source,key)).fetchone()
  if prev:
   if prev[0]>p['as_of']:return False
   # An unchanged feed without publisher timestamps cannot imply new votes.
   old=json.loads(prev[1])
   if p['time_basis']=='observed' and p['rows']==old['rows']:return True
  db.execute('INSERT INTO partial_tallies VALUES(?,?,?,?) ON CONFLICT(source,district) DO UPDATE SET stamp=excluded.stamp,payload=excluded.payload',(source,key,p['as_of'],json.dumps(p,ensure_ascii=False)))
 return True
def ltn_collect_partials(doc,sid):
 n=0
 for code,cands in doc.get('data',{}).items():
  try:
   key='mayor:'+LTN_CODES[int(code)];g=MAYORS[key]
   n+=save_partial(sid,key,ltn_partial_rows(cands,g,'tvNum',now().isoformat(),'tvTime'))
  except (ValueError,KeyError,TypeError):continue
 return n
def ltn_parse(doc,sid):
 out={};bad={};data=doc['data']
 if not isinstance(data,dict):raise ValueError('县市集合无效')
 for code,cands in data.items():
  try:
   key='mayor:'+LTN_CODES[int(code)];g=MAYORS[key]
   votes=media_mayor_rows(g,cands,'Number','Name','tvNum')
   times=[ltn_stamp(c['tvTime']) for c in cands if number(c['tvNum'])>0]
   if not times:raise ValueError('缺少报票时间')
   out[key]={'as_of':max(times),'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
  except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def ltn_city_parse(doc,code):
 data=doc['data'];ts=ltn_stamp(data['CT_Time']);key='mayor:'+LTN_CODES[code];g=MAYORS[key]
 out={}
 for sid,ch in LTN_CHANNELS.items():
  try:
   cands=[{**c,'_votes':c.get('votes',{}).get(ch)} for c in data['candidates']]
   votes=media_mayor_rows(g,cands,'Number','Name','_votes')
   out[sid]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
  except (ValueError,TypeError,KeyError):continue
 return key,out
def poll_ltn_cities():
 codes=list(LTN_CODES);cursor=0
 while now()<END:
  # Shared city endpoint carries all three channels; one bounded rotation, not
  # three separate fetches. Never substitute zero for missing candidate returns.
  counts={};errors={};delay=30
  for _ in range(4):
   code=codes[cursor%len(codes)];cursor+=1
   try:
    url='https://vote2-dot-ltn-election.de.r.appspot.com/outer/mayorVote_1_'+str(code)+'.txt'
    doc=json.loads(media.get('ltn',url))
    key,rows=ltn_city_parse(doc,code)
    for sid in ('tvbs','setn'):
     if sid in rows:continue
     try:
      cands=[{**c,'_votes':c.get('votes',{}).get(LTN_CHANNELS[sid])} for c in doc['data']['candidates']]
      save_partial(sid,key,ltn_partial_rows(cands,MAYORS[key],'_votes',now().isoformat()))
     except (ValueError,KeyError,TypeError):pass
    for sid,p in rows.items():
     if save(sid,key,p)!='stale':counts[sid]=counts.get(sid,0)+1
   except Exception as e:
    name=type(e).__name__;errors[name]=errors.get(name,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
     delay=retry_delay(e.headers.get('Retry-After') if e.headers else None);break
  print('LTN CITY',json.dumps({'valid':counts,'errors':errors,'cursor':cursor},ensure_ascii=False),flush=True)
  time.sleep(delay)
def poll_published_media(sid):
 url=EBC_FEED if sid=='ebc' else 'https://vote2-dot-ltn-election.de.r.appspot.com/outer/tvVote_1_'+LTN_CHANNELS[sid]+'.txt'
 while now()<END:
  delay=30 if sid=='ebc' else 60
  try:
   raw=media.get(sid,url);doc=json.loads(raw.lstrip('\ufeff'))
   rows,bad=ebc_parse(doc) if sid=='ebc' else ltn_parse(doc,sid)
   partial_n=ltn_collect_partials(doc,sid) if sid in ('tvbs','setn') else 0
   n=sum(save(sid,k,v)!='stale' for k,v in rows.items());checked=now().isoformat()
   MEDIA_DIAG[sid]={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'rejected':bad,'url':url,'partial_valid':partial_n}
   STATE[sid]={'state':'ok' if n else 'waiting','message':f'本轮 {n} 个县市有效回报','checked_at':checked,'provenance':'cec_republished' if sid=='ltn' else 'independent'}
   print('LIVE MEDIA',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
  except Exception as e:
   STATE[sid]={**STATE[sid],'state':'degraded','message':'公开报票接口暂时异常，保留有效数据'}
   print('LIVE MEDIA error',sid,type(e).__name__,str(e)[:160],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):delay=retry_delay(e.headers.get('Retry-After') if e.headers else None)
  time.sleep(delay)
UDN_BASE='https://udn.com/vote2026/api/'
UDN_CODES={'tpc':'63000','ntpc':'65000','tyh':'68000','tcc':'66000','tnh':'67000','khc':'64000','klc':'10017','hct':'10018','hch':'10004','mlh':'10005','hlh':'10015','ilh':'10002','kmc':'09020','lcc':'09007','chh':'10007','ntc':'10008','ylh':'10009','cic':'10020','cih':'10010','pth':'10013','tth':'10014','phc':'10016'}
def udn_parse(doc,observed):
 if not isinstance(doc,dict):raise ValueError('县市集合无效')
 out={};bad={}
 for code,c in doc.items():
  try:
   key='mayor:'+UDN_CODES[code];g=MAYORS[key]
   if city_token(c['city']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   sent,total=number(c['station']['active']),number(c['station']['total'])
   if not 0<sent<=total:raise ValueError('尚无回报')
   candidates=c['candidate']
   # UDN's public candidate.list carries separate source-specific tallies.
   # Only use a source present exactly once for EVERY candidate. Never mix
   # channels, infer absent votes, or silently label CEC data independent.
   upstream=None;provenance='published_media'
   if candidates and all(isinstance(cand.get('list'),list) for cand in candidates):
    maps=[]
    for cand in candidates:
     by_source={};duplicate=set()
     for item in cand['list']:
      label=str(item.get('source') or '').strip()
      if not label or item.get('votes') is None:continue
      if label in by_source:duplicate.add(label)
      by_source[label]=item['votes']
     for label in duplicate:by_source.pop(label,None)
     maps.append(by_source)
    shared=set.intersection(*(set(m) for m in maps))
    def source_rank(label):
     tag=label.casefold().replace(' ','')
     if tag in ('udn','聯合報','联合报','聯合新聞網','联合新闻网'):return 0
     if tag in ('cec','中選會','中选会','中央選舉委員會','中央选举委员会'):return 1
     return 2
    known=[label for label in shared if source_rank(label)<2]
    if not known:raise ValueError('未识别或不完整的同源票数')
    upstream=sorted(known,key=lambda label:(source_rank(label),label))[0]
    candidates=[{**cand,'_votes':m[upstream]} for cand,m in zip(candidates,maps)]
    provenance='cec_republished' if source_rank(upstream)==1 else 'published_media'
   else:
    candidates=[{**cand,'_votes':next((cand[k] for k in ('count','votes','voteCount','tickets') if k in cand),None)} for cand in candidates]
   votes=media_mayor_rows(g,candidates,'number','name','_votes')
   raw_time=c.get('updatedAt') or c.get('updateTime') or c.get('record_time')
   ts=stamp(raw_time) if raw_time else stamp(observed)
   out[key]={'as_of':ts,'sent':sent if provenance=='cec_republished' or upstream is None else None,'total':total if provenance=='cec_republished' or upstream is None else None,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,candidates,'number','udn'),'provenance':provenance,'upstream':upstream,'time_basis':'source' if raw_time else 'observed'}
  except (ValueError,TypeError,KeyError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def udn_city_parse(doc,code,observed):
 # Published application calls the mayor endpoint with city=.
 if isinstance(doc,dict) and isinstance(doc.get('candidate'),list):doc={code:doc}
 if not isinstance(doc,dict) or code not in doc:raise ValueError('县市详情结构不符')
 return udn_parse({code:doc[code]},observed)
def udn_town_parse(doc,code,observed):
 county=UDN_CODES[code];parent=MAYORS['mayor:'+county]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 ts=stamp(doc.get('updatedAt') or doc.get('updateTime') or observed)
 sent,total=number(doc['station']['active']),number(doc['station']['total'])
 if not 0<sent<=total:return {}
 out={};seen=set()
 for area in doc['area_list']:
  try:
   key='mayor-town:'+county+':'+str(area['district']).zfill(3);g=MAYOR_TOWNS[key]
   if key in seen:out.pop(key,None);continue
   seen.add(key)
   if city_token(area['desc']) not in (city_token(g[0]['townOriginal']),city_token(g[0]['townDisplay'])):continue
   votes=media_mayor_rows(g,area['candidates'],'number','name','votes')
   # County station totals are NOT township station totals.
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'published_media','time_basis':'source' if doc.get('updatedAt') or doc.get('updateTime') else 'observed'}
  except (ValueError,KeyError,TypeError):continue
 return out
def udn_complete_town_sum(doc,code,observed):
 # Use a single published county response, never combine cached rows across
 # times. Require every configured township and every candidate explicitly.
 county=UDN_CODES[code];key='mayor:'+county;parent=MAYORS[key]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 expected={k:g for k,g in MAYOR_TOWNS.items() if g[0]['parentDistrict']==key}
 if not expected or not isinstance(doc.get('area_list'),list) or len(doc['area_list'])!=len(expected):raise ValueError('乡镇覆盖不完整')
 totals={r['id']:0 for r in parent};seen=set()
 for area in doc['area_list']:
  k='mayor-town:'+county+':'+str(area['district']).zfill(3);g=expected.get(k)
  if not g or k in seen or city_token(area['desc']) not in (city_token(g[0]['townOriginal']),city_token(g[0]['townDisplay'])):raise ValueError('乡镇标识不符')
  seen.add(k)
  rows=media_mayor_rows(g,area['candidates'],'number','name','votes',allow_zero=True)
  for rid,v in rows.items():totals[rid]+=v
 if seen!=set(expected) or not any(totals.values()):raise ValueError('尚无完整有效县市票数')
 raw_time=doc.get('updatedAt') or doc.get('updateTime')
 return key,{'as_of':stamp(raw_time or observed),'sent':None,'total':None,'rows':totals,'marks':{},'marks_available':False,'provenance':'published_media','upstream':'UDN township subtotals','time_basis':'source' if raw_time else 'observed','aggregation':'complete_same_response_townships','townships':len(seen)}
def save_udn_town_sum(key,p):
 # Do not replace a direct county result with a computed subtotal.
 with LOCK,connect() as db:
  prev=db.execute("SELECT payload FROM snapshots WHERE source='udn' AND district=? ORDER BY stamp DESC,rowid DESC LIMIT 1",(key,)).fetchone()
  if prev and json.loads(prev[0]).get('aggregation')!='complete_same_response_townships':return 'direct_preferred'
 return save('udn',key,p)
def explicit_media_calls(group,cands,no_key,kind):
 # Only actual publisher declarations, not leading status or inferred seat allocation.
 expected={r['number']:r['id'] for r in group};out={}
 for c in cands:
  if kind=='cti':
   declared=c.get('status')=='elected' and c.get('sourceMark')=='V' and c.get('declarationSource') in ('self','cec')
  elif kind=='udn':declared=c.get('stamp_elected') is True
  else:declared=False
  if declared:out[expected[number(c[no_key])]]='◎'
 return out
def dual_name_match(group,row,observed):
 # Some publishers omit the romanized portion of a registered dual name.
 # Accept only an exact Han-name prefix, with a wholly Latin suffix in the
 # registered name, unique among candidates in the same district.
 raw=row.get('nameOriginal',row['name']);token=candidate_name_token(observed)
 if token==candidate_name_token(raw):return True
 def short_name(r):
  full=candidate_name_token(r.get('nameOriginal',r['name']))
  m=re.fullmatch(r"([\u3400-\u9fff\U00020000-\U000323af]+)([A-Za-z\u00c0-\u024f\u0300-\u036f'\-]+)",full)
  return m.group(1) if m else full
 return token==short_name(row) and sum(short_name(r)==token for r in group)==1
def udn_council_name_match(group,row,observed):
 raw=row.get('nameOriginal',row['name']);token=candidate_name_token(observed)
 # Explicit spelling variant confirmed in live UDN data.
 if row.get('number')==4 and raw=='戴瑋姗' and token=='戴瑋姍':return True
 return dual_name_match(group,row,observed)
UDN_COUNCIL_MISMATCH_LOGGED=set()
def udn_council_parse(doc,code,observed):
 county=UDN_CODES[code];parent=MAYORS['mayor:'+county]
 if city_token(doc['city']) not in (city_token(parent[0].get('cityOriginal','')),city_token(parent[0].get('cityDisplay',''))):raise ValueError('县市不符')
 raw_time=doc.get('updatedAt') or doc.get('updateTime');ts=stamp(raw_time or observed)
 if not isinstance(doc.get('area_list'),list):raise ValueError('议员选区集合无效')
 out={};seen=set();bad={}
 for area in doc['area_list']:
  key=None;g=None
  try:
   match=re.fullmatch(re.escape(code)+r'(\d{1,3})',str(area['code']),re.I)
   if not match:raise ValueError('议员选区代码不符')
   key='council:'+county+':'+str(int(match[1])).zfill(2);g=GROUP[key]
   if key in seen:out.pop(key,None);raise ValueError('重复选区')
   seen.add(key)
   if g[0]['category']!='council':raise ValueError('选举类别不符')
   sent,total=number(area['station']['active']),number(area['station']['total'])
   if not 0<sent<=total:raise ValueError('尚无有效回报')
   votes=media_mayor_rows(g,area['candidates'],'number','name','votes',name_match=udn_council_name_match)
   out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,area['candidates'],'number','udn'),'provenance':'published_media','upstream':'UDN council detail','time_basis':'source' if raw_time else 'observed'}
  except (ValueError,KeyError,TypeError,AttributeError) as e:
   bad[str(e)]=bad.get(str(e),0)+1
   if str(e) in ('候选人号次/姓名不符','候选人名单不完整') and key and g and isinstance(area,dict):
    expected=[[r['number'],r.get('nameOriginal',r['name'])] for r in g]
    observed_rows=[[c.get('number'),c.get('name')] for c in area.get('candidates',[]) if isinstance(c,dict)] if isinstance(area.get('candidates'),list) else []
    marker=(key,str(e),json.dumps(observed_rows,ensure_ascii=False))
    if marker not in UDN_COUNCIL_MISMATCH_LOGGED:
     UDN_COUNCIL_MISMATCH_LOGGED.add(marker)
     print('UDN council roster mismatch',json.dumps({'district':key,'reason':str(e),'expected':expected,'observed':observed_rows},ensure_ascii=False)[:5000],flush=True)
 return out,bad
def udn_batch_codes(codes,cursor,limit=8):
 if not codes:return [],cursor
 batch=[codes[(cursor+i)%len(codes)] for i in range(min(limit,len(codes)))]
 return batch,cursor+len(batch)
def poll_udn():
 cursor=0;council_cursor=0;round_no=0;codes=list(UDN_CODES)
 while now()<END:
  delay=45;n=0;town_n=0;sum_n=0;council_n=0;council_errors={};sum_errors={};bad={};detail_errors={};county_valid=[];rate_limited=False
  # Summary endpoint is frequently leader-only. Failure must not block the
  # independently working township detail feed.
  try:
   doc=json.loads(media.get('udn',UDN_BASE+'votecounting'))
   rows,bad=udn_parse(doc,now().isoformat())
   n=sum(save('udn',k,p)!='stale' for k,p in rows.items())
  except Exception as e:
   bad[str(e)[:100]]=1
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
    delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True
  # Replace four fruitless per-city summary requests with four useful detail
  # requests: eight instead of four counties, same normal request budget.
  batch,_=udn_batch_codes(codes,cursor)
  if not rate_limited:
   for code in batch:
    cursor+=1
    try:
     payload=json.loads(media.get('udn',UDN_BASE+'votecounting_mayor?city='+code))
     observed=now().isoformat()
     town_n+=sum(save('udn',k,p)!='stale' for k,p in udn_town_parse(payload,code,observed).items())
     try:
      key,p=udn_complete_town_sum(payload,code,observed)
      if save_udn_town_sum(key,p) in ('saved','unchanged'):
       sum_n+=1;county_valid.append(UDN_CODES[code])
     except (ValueError,KeyError,TypeError) as e:sum_errors[str(e)]=sum_errors.get(str(e),0)+1
    except Exception as e:
     reason=('HTTP '+str(e.code)) if isinstance(e,urllib.error.HTTPError) else str(e)[:100]
     detail_errors[reason]=detail_errors.get(reason,0)+1
     if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
      delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True;break
   # Verified public council endpoint, bounded to eleven counties per round; two rounds cover every county.
   if not rate_limited:
    council_batch,_=udn_batch_codes(codes,council_cursor,11)
    for code in council_batch:
     council_cursor+=1
     try:
      payload=json.loads(media.get('udn',UDN_BASE+'votecounting_member?city='+code))
      rows,rejected=udn_council_parse(payload,code,now().isoformat())
      council_n+=sum(save('udn',k,p)!='stale' for k,p in rows.items())
      for reason,num in rejected.items():council_errors[reason]=council_errors.get(reason,0)+num
     except Exception as e:
      reason=str(e)[:120];council_errors[reason]=council_errors.get(reason,0)+1
      if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
       delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));rate_limited=True;break
  checked=now().isoformat()
  with connect() as db:
   covered=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'mayor:%'").fetchone()[0]
   towns=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'mayor-town:%'").fetchone()[0]
   councils=db.execute("SELECT COUNT(DISTINCT district) FROM snapshots WHERE source='udn' AND district LIKE 'council:%'").fetchone()[0]
  with connect() as db:
   council_reported={r[0] for r in db.execute("SELECT DISTINCT district FROM snapshots WHERE source='udn' AND district LIKE 'council:%'")}
  missing_council=sorted(k for k,g in GROUP.items() if k.startswith('council:') and k not in council_reported)
  valid=n+sum_n+town_n+council_n
  MEDIA_DIAG['udn']={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'direct_valid':n,'town_valid':town_n,'complete_town_sum_valid':sum_n,'complete_town_sum_rejected':sum_errors,'rejected':bad,'detail_errors':detail_errors,'county_codes':county_valid,'covered_mayors':covered,'covered_towns':towns,'council_valid':council_n,'council_rejected':council_errors,'covered_councils':councils,'missing_council_districts':missing_council,'rate_limited':rate_limited,'url':UDN_BASE+'votecounting_mayor'}
  STATE['udn']={'state':'ok' if valid and not rate_limited else 'degraded','message':f'累计 {covered}/22 县市、{towns}/368 乡镇细分、{councils}/221 议员选区；本轮县市汇总 {sum_n}、乡镇 {town_n}、议员 {council_n}' + ('；上游限流，退避重试' if rate_limited else ''),'checked_at':checked,'provenance':'published_media'}
  print('UDN SYNC',json.dumps(MEDIA_DIAG['udn'],ensure_ascii=False),flush=True)
  round_no+=1
  time.sleep(delay)
VOCO_BASE='https://news.vocofm.com/voco-election-data.php?p='
VOCO_MISMATCH_LOGGED=set()
def voco_parse(doc,part):
 if doc.get('part')!=part or doc.get('stage') not in ('live','count','final','complete','completed') or doc.get('stale') is not False:raise ValueError('非有效开票数据')
 ts=stamp(doc['updatedAt']);out={};bad={}
 def store(key,g,cands,race,upstream):
  votes=media_mayor_rows(g,cands,'no','name','votes')
  sent=number(race['s']['reported']);total=number(race['s']['total'])
  if total and not 0<=sent<=total:raise ValueError('回报进度不符')
  if upstream=='CEC' and not 0<sent<=total and part=='council':raise ValueError('尚无有效回报')
  if not total:sent=total=None
  out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':'mixed' if part=='mayors' else 'cec_republished','upstream':upstream}
 for county,entry in doc['counties'].items():
  if part=='mayors':
   try:
    key='mayor:'+county;g=MAYORS[key];names=doc['names'][county];src=doc['src'][county]
    if src not in ('CEC','TVBS','SET','EBC'):raise ValueError('未识别票数来源')
    cands=[{'no':k,'name':names[k],'votes':val} for k,val in entry['c'].items()]
    store(key,g,cands,entry,src)
   except (ValueError,KeyError,TypeError) as e:bad[str(e)]=bad.get(str(e),0)+1
  else:
   for district,race in entry.items():
    try:
     matches=[(k,g) for k,g in GROUP.items() if g[0]['category']=='council' and k.split(':')[1]==county and k.split(':')[-1].isdigit() and int(k.split(':')[-1])==int(district)]
     if len(matches)!=1:raise ValueError('选区不匹配')
     key,g=matches[0]
     cands=[{'no':c[0],'name':c[1],'votes':c[3]} for c in race['c']]
     # CEC's official bulletin names #9 洪建興; this publisher prints 洪健興.
     # Scope this documented spelling correction to the one race and ballot.
     if key=='council:10007:08':
      for c in cands:
       if str(c['no'])=='9' and c['name']=='洪健興':c['name']='洪建興'
     store(key,g,cands,race,'CEC')
    except (ValueError,KeyError,TypeError,IndexError) as e:
     bad[str(e)]=bad.get(str(e),0)+1
     marker=(county,str(district))
     if '号次/姓名不符' in str(e) and marker not in VOCO_MISMATCH_LOGGED and len(matches)==1:
      VOCO_MISMATCH_LOGGED.add(marker)
      print('VOCO roster mismatch',json.dumps({'district':key,'expected':[[r['number'],r.get('nameOriginal',r['name'])] for r in g],'observed':[[c[0],c[1]] for c in race['c'] if isinstance(c,list) and len(c)>=2]},ensure_ascii=False)[:3500],flush=True)
 return out,bad
def poll_voco():
 while now()<END:
  delay=60;counts={};bad={};urls=[]
  for part in ('mayors','council'):
   try:
    url=VOCO_BASE+part;doc=json.loads(media.get('voco',url))
    rows,reject=voco_parse(doc,part)
    counts[part]=sum(save('voco',k,v)!='stale' for k,v in rows.items());bad[part]=reject;urls.append(url)
   except Exception as e:
    bad[part]={'error':str(e)[:120]}
    if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
     delay=retry_delay(e.headers.get('Retry-After') if e.headers else None);break
  n=sum(counts.values());checked=now().isoformat()
  MEDIA_DIAG['voco']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'categories':counts,'rejected':bad,'url':VOCO_BASE+'mayors','urls':urls}
  STATE['voco']={'state':'ok' if n else 'waiting','message':f'县市长 {counts.get("mayors",0)} · 议员 {counts.get("council",0)} 个有效地区','checked_at':checked,'provenance':'mixed'}
  print('VOCO LIVE',json.dumps(MEDIA_DIAG['voco'],ensure_ascii=False),flush=True)
  time.sleep(delay)
# CNA's own published sheets-api.js specifies this public, election-specific
# Google Visualization endpoint and the A-D candidate fields. No credentials.
CNA_SHEET='1ojqORzDl--J7KK0PeJGede-g2yz026D0BrzixKozJ4o'
CNA_GIDS=dict(zip(('63000','65000','68000','66000','67000','64000','10017','10004','10018','10005','10007','10008','10009','10010','10020','10013','10002','10015','10014','10016','09020','09007'),(0,1312828917,6432247,1267105506,1360744506,672681357,1022968606,1503087550,1315092678,106650817,1907566750,430737134,1294513341,1986244949,576517213,1902162957,1641044648,565167687,1121064582,660561465,352931208,1282096937)))
def cna_parse(raw,county,observed):
 # GViz is a JSONP envelope; parse JSON only, never execute JavaScript.
 match=re.search(r'google\.visualization\.Query\.setResponse\s*\((.*)\)\s*;?\s*$',raw,re.S)
 if not match:raise ValueError('CNA 非有效 GViz 响应')
 doc=json.loads(match.group(1))
 if doc.get('status')!='ok':raise ValueError('CNA 试算表未回传资料')
 table=doc['table'];cols=[str(c.get('label') or '').strip() for c in table['cols']]
 if len(cols)<4 or not all(re.search(pattern,label) for pattern,label in zip((r'號次|号次',r'姓名',r'政黨|政党',r'得票|票數|票数'),cols[:4])):raise ValueError('CNA 表头不符')
 key='mayor:'+county;group=MAYORS[key];cands=[]
 for row in table['rows']:
  cells=row.get('c') or []
  def val(i):return cells[i].get('v') if i<len(cells) and isinstance(cells[i],dict) else None
  def whole(v):return int(v) if type(v)==float and v>=0 and v.is_integer() and v<=2**53-1 else v
  if val(0) is None or not val(1):continue
  if str(val(1)).strip() in ('合計','總計','合计','总计'):continue
  cands.append({'number':whole(val(0)),'name':val(1),'votes':whole(val(3))})
 votes=media_mayor_rows(group,cands,'number','name','votes')
 return key,{'as_of':stamp(observed),'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'published_media','time_basis':'observed'}
CNA_CALL_URL='https://www.cna.com.tw/news/aipl/202611285005.aspx'
class CNACallSections(HTMLParser):
 def __init__(self):
  super().__init__(convert_charrefs=True);self.heading=None;self.sections=[];self.current=None
 def handle_starttag(self,tag,attrs):
  if tag=='h2':self.heading=[]
  if tag in ('script','style'):self.hidden=getattr(self,'hidden',0)+1
 def handle_endtag(self,tag):
  if tag=='h2' and self.heading is not None:
   self.current=[''.join(self.heading).strip(),[]];self.sections.append(self.current);self.heading=None
  if tag in ('script','style'):self.hidden=max(0,getattr(self,'hidden',0)-1)
 def handle_data(self,data):
  if getattr(self,'hidden',0):return
  if self.heading is not None:self.heading.append(data)
  elif self.current is not None and data.strip():self.current[1].append(data.strip())
def cna_call_parse(body):
 if '2026/11/28' not in body or '九合一' not in body:raise ValueError('中央社文章日期/类别不符')
 p=CNACallSections();p.feed(body)
 by_city={}
 for key,g in MAYORS.items():
  for name in (g[0].get('cityOriginal',''),g[0].get('cityDisplay','')):
   if name:by_city[city_token(name)]=key
 seen=set();out={}
 for heading,chunks in p.sections:
  key=by_city.get(city_token(heading))
  if not key:continue
  if key in seen:raise ValueError('中央社县市标题重复')
  seen.add(key)
  # Only the explicit self-declaration label, not biographies, leads or headline mentions.
  flags=[i for i,t in enumerate(chunks) if re.fullmatch(r'自行宣布當選(?:[（(][^）)]{1,30}[）)])?',t)]
  if not flags:continue
  if len(flags)!=1:raise ValueError('中央社当选标签重复')
  before={candidate_name_token(t) for t in chunks[:flags[0]]}
  matches=[r for r in MAYORS[key] if candidate_name_token(r.get('nameOriginal',r['name'])) in before]
  if len(matches)!=1:raise ValueError('中央社宣布当选姓名不唯一 '+key)
  out[key]=matches[0]['id']
 if seen!=set(MAYORS):raise ValueError('中央社县市名单不完整 '+str(len(seen)))
 return out
def save_cna_calls(calls,observed):
 # Independent of vote totals: even a county with no numeric snapshot may have a reported declaration.
 with LOCK,connect() as db:
  db.execute("DELETE FROM news_calls WHERE source='cna'")
  db.executemany('INSERT INTO news_calls VALUES(?,?,?,?,?)',[('cna',key,rid,observed,CNA_CALL_URL) for key,rid in calls.items()])
def poll_cna_calls():
 # Seed only the four declarations verified in CNA's 18:20 article, without inventing vote counts.
 seed={'mayor:10017':'謝國樑','mayor:10005':'鍾東錦','mayor:09020':'陳玉珍','mayor:09007':'王忠銘'}
 with LOCK,connect() as db:
  if not db.execute("SELECT 1 FROM news_calls WHERE source='cna' LIMIT 1").fetchone():
   for key,name in seed.items():
    matches=[r for r in MAYORS[key] if candidate_name_token(r.get('nameOriginal',r['name']))==candidate_name_token(name)]
    if len(matches)==1:db.execute('INSERT OR IGNORE INTO news_calls VALUES(?,?,?,?,?)',('cna',key,matches[0]['id'],'2026-11-28T18:20:00+08:00',CNA_CALL_URL))
 while now()<END:
  delay=60
  try:
   calls=cna_call_parse(media.get('cna',CNA_CALL_URL))
   # A valid complete page can retract earlier declarations; avoid replacing
   # a populated page with a wholly empty cached pre-count response.
   if calls:save_cna_calls(calls,now().isoformat())
   print('CNA CALLS',json.dumps({'valid':len(calls),'districts':list(calls),'url':CNA_CALL_URL},ensure_ascii=False),flush=True)
  except Exception as e:
   print('CNA CALLS error',type(e).__name__,str(e)[:180],flush=True)
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
  time.sleep(delay)
def poll_cna():
 cursor=0;failures=0;counties=list(CNA_GIDS)
 while now()<END:
  if now()<START:time.sleep(30);continue
  valid=0;errors={};delay=45;checked=now().isoformat()
  for _ in range(6):
   county=counties[cursor%len(counties)];cursor+=1
   try:
    from urllib.parse import urlencode
    url='https://docs.google.com/spreadsheets/d/'+CNA_SHEET+'/gviz/tq?'+urlencode({'gid':CNA_GIDS[county],'headers':1,'tq':'select *','tqx':'out:json'})
    req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/javascript, application/json'})
    with urllib.request.urlopen(req,timeout=9) as res:
     if urlsplit(res.geturl()).hostname!='docs.google.com':raise ValueError('CNA 非公开试算表地址')
     raw=res.read(750001)
     if len(raw)>750000:raise ValueError('CNA 响应过大')
    key,p=cna_parse(raw.decode('utf-8-sig'),county,now().isoformat())
    valid+=save('cna',key,p)!='stale'
    failures=0
   except Exception as e:
    error=('HTTP '+str(e.code)) if isinstance(e,urllib.error.HTTPError) else str(e)[:100]
    errors[error]=errors.get(error,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (401,403,429,503):
     failures+=1;delay=max(retry_delay(e.headers.get('Retry-After') if e.headers else None),min(600,45*2**min(4,failures)));break
   time.sleep(1)
  MEDIA_DIAG['cna']={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'errors':errors,'cursor':cursor,'time_basis':'observed'}
  STATE['cna']={**STATE['cna'],'state':'ok' if valid else 'waiting','message':f'本轮 {valid} 个县市有效回报；时间为采集时间','checked_at':checked,'provenance':'published_media'}
  print('CNA LIVE',json.dumps(MEDIA_DIAG['cna'],ensure_ascii=False),flush=True)
  time.sleep(delay)
NEWTALK_FEED='https://backendapi.newtalk.tw/api/v1/elections/2026-local/mayors/results/all'
def newtalk_parse(doc):
 if doc.get('status') is not True:raise ValueError('媒体接口未成功')
 result=doc['result'];meta=result['meta']
 if meta.get('eventCode')!='2026-local' or meta.get('eventStatus') not in ('running','final'):raise ValueError('非正式开票状态')
 cities=result['cities']
 if not isinstance(cities,list) or len(cities)>22:raise ValueError('县市集合无效')
 out={};bad={};seen=set()
 for c in cities:
  try:
   code=str(c['areaCode']);key='mayor:'+code;g=MAYORS[key]
   if c['contestCode']!='mayor-'+code or city_token(c['areaName']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   if key in seen:out.pop(key,None);raise ValueError('重复县市')
   seen.add(key)
   snapshot=c.get('snapshotId')
   if c.get('isStale') is not False or c.get('health')!='healthy' or c.get('contestStatus') not in ('running','final') or snapshot is None or snapshot=='':raise ValueError('尚无有效快照')
   ts=stamp(c['sourceUpdatedAt'])
   opts=c['options']
   if not isinstance(opts,list) or c['summary']['candidateCount']!=len(opts) or any(o.get('optionType')!='candidate' for o in opts):raise ValueError('名单结构不符')
   votes=media_mayor_rows(g,opts,'ballotNumber','candidateName','votes')
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'provenance':'cec_republished','upstream':'CEC','time_basis':'source'}
  except (ValueError,TypeError,KeyError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad
def poll_newtalk():
 while now()<END:
  delay=60;checked=now().isoformat()
  try:
   doc=json.loads(media.get('newtalk',NEWTALK_FEED))
   rows,bad=newtalk_parse(doc)
   n=sum(save('newtalk',k,v)!='stale' for k,v in rows.items())
   hint=doc['result']['meta'].get('recommendedPollSeconds')
   if type(hint)==int and hint>0:delay=max(60,hint)
   # A publisher-marked stale snapshot must not refresh our last-good data.
   # Report a degraded state even when the underlying HTTP request succeeds.
   health_counts={}
   for c in doc['result']['cities']:
    tag=str(c.get('contestStatus'))+' / '+str(c.get('health'))+' / stale='+str(c.get('isStale'))
    health_counts[tag]=health_counts.get(tag,0)+1
   MEDIA_DIAG['newtalk']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'rejected':bad,'publisher_health':health_counts,'url':NEWTALK_FEED}
   STATE['newtalk']={'state':'ok' if n else 'degraded','message':f'本轮 {n} 个县市有效回报' if n else '上游暂无有效新快照，保留最后通过校验的票数','checked_at':checked,'provenance':'cec_republished'}
  except Exception as e:
   if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None))
   MEDIA_DIAG['newtalk']={'checked_at':checked,'state':'error','error':str(e)[:150],'url':NEWTALK_FEED}
   STATE['newtalk']={**STATE['newtalk'],'state':'degraded','message':'接口异常，保留最后有效票数','checked_at':checked}
  print('NEWTALK LIVE',json.dumps(MEDIA_DIAG['newtalk'],ensure_ascii=False),flush=True)
  time.sleep(delay)
CTI_BASE='https://ctinews.com/election/live'
def cti_state(body):
 # Nuxt serializes its public state as a devalue reference table. Decode only
 # the known election state, never execute scripts or decode the static roster.
 m=re.search(r'<script\b[^>]*\bid=["\x27]__NUXT_DATA__["\x27][^>]*>(.*?)</script>',body,re.S|re.I)
 if not m:raise ValueError('中天页面缺少实时状态')
 a=json.loads(m.group(1))
 if not isinstance(a,list) or not 2<=len(a)<=100000:raise ValueError('中天状态结构无效')
 memo={};active=set()
 def decode(i,depth=0):
  if type(i)!=int or not 0<=i<len(a) or depth>80:raise ValueError('中天状态引用无效')
  if i in memo:return memo[i]
  if i in active:raise ValueError('中天状态循环引用')
  active.add(i);v=a[i]
  if isinstance(v,dict):out={k:decode(j,depth+1) for k,j in v.items()}
  elif isinstance(v,list):
   if v and isinstance(v[0],str):
    if v[0] in ('Reactive','ShallowReactive','Ref','ShallowRef') and len(v)==2:out=decode(v[1],depth+1)
    else:raise ValueError('中天实时状态含未知类型')
   else:out=[decode(j,depth+1) for j in v]
  else:out=v
  active.remove(i);memo[i]=out;return out
 # Only follow the state pointer, not the whole app (which includes unrelated sets).
 root=a[1]
 if not isinstance(root,dict) or 'state' not in root:raise ValueError('中天页面根结构不符')
 state=decode(root['state'])
 live=state.get('$slive')
 if not isinstance(live,dict):raise ValueError('中天尚无实时数据')
 # The publisher displays its actual tally update time in Taipei local time.
 # Use this same SSR response's explicit time rather than the settings clock.
 displayed=re.search(r'更新時間\s*[:：]\s*<time\b[^>]*>\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s*</time>',body)
 if displayed:live={**live,'_display_time':displayed[1]}
 return live
def cti_parse_state(live,category,county=None):
 # Locate explicit settings and reported race objects in the live state alone.
 def walk(x):
  if isinstance(x,dict):
   yield x
   for v in x.values():yield from walk(v)
  elif isinstance(x,list):
   for v in x:yield from walk(v)
 objects=list(walk(live))
 settings=[x for x in objects if all(k in x for k in ('mode','phase','updatedAt'))]
 if len(settings)!=1:raise ValueError('中天缺少唯一实时设置')
 cfg=settings[0];mode=str(cfg['mode']).lower();phase=str(cfg['phase']).lower()
 # Accept only explicitly live/real operating modes, never demo, replay or test.
 if mode not in ('live','real','production','official','manual','normal','counting','actual') or any(x in mode+' '+phase for x in ('demo','mock','test','simulat','replay','preview','practice')):raise ValueError('中天非已验证正式报票模式: '+mode+' / '+phase)
 try:ts=stamp(live.get('_display_time') or cfg['updatedAt'])
 except ValueError as e:raise ValueError(str(e)+'; 中天时间='+str(cfg['updatedAt'])[:80]+'; 页面时间='+str(live.get('_display_time'))[:80])
 out={};bad={};seen={}
 for x in objects:
  if not all(k in x for k in ('raceId','reported','candidates','county','progress')):continue
  try:
   rid=x['raceId'];m=re.fullmatch(r'mayor-(\d{5})' if category=='mayor' else r'councilor-(\d{5})-(\d{1,3})',rid)
   if not m:continue
   code=m[1]
   if county and code!=county:continue
   key='mayor:'+code if category=='mayor' else 'council:'+code+':'+m[2].zfill(2)
   g=GROUP[key]
   if str(x['county']['code'])!=code or city_token(x['county']['name']) not in (city_token(g[0].get('cityOriginal','')),city_token(g[0].get('cityDisplay',''))):raise ValueError('县市不符')
   if x['reported'] is not True:raise ValueError('尚无有效回报')
   c=x['candidates']
   if not isinstance(c,list) or any(type(y.get('votes'))!=int or y['votes']<0 for y in c):raise ValueError('候选人票数不完整')
   votes=media_mayor_rows(g,c,'no','name','votes')
   # The published progress.counted is total candidate votes, not precincts.
   if number(x['progress']['counted'])!=sum(votes.values()):raise ValueError('候选人合计与发布总票不符')
   if key in seen:
    if seen[key]!=votes:out.pop(key,None);raise ValueError('同页重复选区票数冲突')
    continue
   seen[key]=votes
   out[key]={'as_of':ts,'sent':None,'total':None,'rows':votes,'marks':{},'marks_available':False,'media_calls':explicit_media_calls(g,c,'no','cti'),'provenance':'published_media','upstream':'CTI live page','time_basis':'source'}
  except (ValueError,KeyError,TypeError,AttributeError) as e:bad[str(e)]=bad.get(str(e),0)+1
 return out,bad,{'mode':mode,'phase':phase,'updated_at':ts,'settings_time':str(cfg['updatedAt'])[:80],'time_basis':'displayed' if live.get('_display_time') else 'settings'}
def poll_cti():
 codes=[k.split(':')[1] for k in MAYORS];cursor=0
 while now()<END:
  delay=60;counts={};bad={};metadata={}
  jobs=[('mayor',None,CTI_BASE+'?region=%E5%85%AD%E9%83%BD&tab=mayor')]
  # Four county pages per round, reusing the source's own route convention.
  for _ in range(4):
   code=codes[cursor%len(codes)];cursor+=1
   jobs.append(('council',code,CTI_BASE+'/map/councilor/'+code))
  for category,code,url in jobs:
   try:
    live=cti_state(media.get('cti',url))
    rows,reject,meta=cti_parse_state(live,category,code)
    metadata[category]=meta
    counts[category]=counts.get(category,0)+sum(save('cti',k,p)!='stale' for k,p in rows.items())
    for k,v in reject.items():bad[k]=bad.get(k,0)+v
   except Exception as e:
    error=str(e)[:180];bad[error]=bad.get(error,0)+1
    if isinstance(e,urllib.error.HTTPError) and e.code in (403,429,503):
     delay=max(delay,retry_delay(e.headers.get('Retry-After') if e.headers else None));break
   time.sleep(1)
  n=sum(counts.values());checked=now().isoformat()
  MEDIA_DIAG['cti']={'checked_at':checked,'state':'validated' if n else 'no_valid_rows','valid':n,'categories':counts,'rejected':bad,'metadata':metadata,'url':CTI_BASE}
  STATE['cti']={'state':'ok' if n else 'degraded','message':f'本轮县市长 {counts.get("mayor",0)}、议员 {counts.get("council",0)} 个有效地区' if n else '中天暂未返回通过校验的实时票数','checked_at':checked,'provenance':'published_media'}
  print('CTI LIVE',json.dumps(MEDIA_DIAG['cti'],ensure_ascii=False),flush=True)
  time.sleep(delay)
def poll_media(sid):
 if sid=='cti':return poll_cti()
 if sid=='newtalk':return poll_newtalk()
 if sid=='cna':return poll_cna()
 if sid=='voco':return poll_voco()
 if sid=='udn':return poll_udn()
 if sid in ('ebc','setn','tvbs','ltn'):
  return poll_published_media(sid)
 # Separate per-source worker: a failed media connection never blocks CEC.
 next_probe=0;failures=0
 while now()<END:
  try:
   cfg=media.read_config(MEDIA_CONFIG,sid)
   if not cfg:
    if sid in media.LANDING and time.monotonic()>=next_probe:
     next_probe=time.monotonic()+600
     url=media.LANDING[sid]
     try:
      details=media.inspect_public(sid)
      MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'discovery_only',**details}
      print('MEDIA discovery',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
     except Exception as e:
      MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'page_unavailable','error':type(e).__name__}
    time.sleep(60);continue
   if now()<START:
    time.sleep(min(60,max(1,(START-now()).total_seconds())));continue
   body=media.get(sid,cfg['url']);rows,bad=media.normalize(body,cfg,GROUP,stamp,number,norm)
   valid=0
   for key,value in rows.items():
    if save(sid,key,value)!='stale':valid+=1
   checked=now().isoformat()
   MEDIA_DIAG[sid]={'checked_at':checked,'state':'validated' if valid else 'no_valid_rows','valid':valid,'rejected':bad,'provenance':cfg['provenance']}
   if valid:
    STATE[sid]={'state':'ok','message':f'本轮 {valid} 个选区有效回报','checked_at':checked,'provenance':cfg['provenance']}
    failures=0
   else:failures+=1
   print('MEDIA',sid,json.dumps(MEDIA_DIAG[sid],ensure_ascii=False),flush=True)
  except Exception as e:
   failures+=1;MEDIA_DIAG[sid]={'checked_at':now().isoformat(),'state':'error','error':type(e).__name__,'message':str(e)[:100]}
   print('MEDIA',sid,type(e).__name__,str(e)[:100],flush=True)
   if STATE[sid]['state']!='unconfigured':STATE[sid]={**STATE[sid],'state':'degraded','message':'来源异常，保留最后有效票数'}
   if isinstance(e,urllib.error.HTTPError) and e.code in (429,503):
    time.sleep(retry_delay(e.headers.get('Retry-After') if e.headers else None));continue
  time.sleep(min(300,30*2**min(3,failures)) if failures else 30)
def coverage_audit(items):
 # Compare only complete candidate rosters, against official completed counting.
 expected={**GROUP,**MAYOR_TOWNS}
 labels={}
 for k,g in expected.items():
  r=g[0]
  labels[k]=(r.get('cityDisplay','')+' · '+r.get('townDisplay','')) if k in MAYOR_TOWNS else r.get('district',k)
 for k in MAYOR_TOWN_UNMATCHED:labels['unmatched:'+k]='区划未匹配 '+k
 keys={c:[k for k,g in GROUP.items() if g[0]['category']==c] for c in ('mayor','council','town')}
 keys['mayor-town']=list(MAYOR_TOWNS)+['unmatched:'+k for k in MAYOR_TOWN_UNMATCHED]
 valid={}
 for sid,k,body in items:
  if k not in expected:continue
  p=json.loads(body);rows=p.get('rows',{})
  if set(rows)=={r['id'] for r in expected[k]} and all(type(v)==int and v>=0 for v in rows.values()):valid[sid,k]=p
 def complete(p):return bool(p and type(p.get('total'))==int and p['total']>0 and p.get('sent')==p['total'])
 out={}
 for sid in SOURCES:
  if sid in ('tvbs','setn'):continue
  audit={}
  for cat,ks in keys.items():
   if cat=='mayor-town' and sid not in ('cec','kaivote','udn'):continue
   got=[k for k in ks if (sid,k) in valid]
   missing=[{'id':k,'name':labels[k]} for k in ks if (sid,k) not in valid]
   same=[];different=[];pending=0
   if sid!='cec':
    for k in got:
     official=valid.get(('cec',k))
     if not complete(official):pending+=1;continue
     own=valid[sid,k]
     if own['rows']==official['rows']:same.append(k)
     else:different.append({'id':k,'name':labels[k],'source_complete':complete(own)})
   audit[cat]={'total':len(ks),'reported':len(got),'complete':sum(complete(valid[sid,k]) for k in got),'missing':missing,'same':len(same),'different':different,'awaiting_official':pending}
  out[sid]=audit
 return out
BACKUP_STATUS={'state':'pending'}
def backup_database():
 directory=DB.parent/'backups';directory.mkdir(exist_ok=True)
 # A consistent online SQLite backup, rotating two slots on the existing volume.
 slot=int(now().timestamp()//(3600 if now()<END else 86400))%2
 dest=directory/f'warroom-{slot}.sqlite';temp=directory/f'warroom-{slot}.tmp'
 size=DB.stat().st_size
 if shutil.disk_usage(directory).free<max(32*1024*1024,size*2):raise OSError('insufficient backup disk space')
 if temp.exists():temp.unlink()
 try:
  with connect() as src:
   target=sqlite3.connect(temp)
   try:
    src.backup(target,pages=256,sleep=.05)
    if target.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('backup integrity check failed')
   finally:target.close()
  os.replace(temp,dest)
 finally:
  if temp.exists():temp.unlink()
 BACKUP_STATUS.update(state='ok',last_success=now().isoformat(),size_bytes=dest.stat().st_size)
 print('DATABASE BACKUP OK',dest.name,dest.stat().st_size,flush=True)
def backup_loop():
 while True:
  try:backup_database()
  except Exception as e:
   BACKUP_STATUS.update(state='error');print('DATABASE BACKUP ERROR',type(e).__name__,str(e)[:150],flush=True)
  time.sleep(3600 if now()<END else 86400)
def latest_uncached():
 with connect() as db:
  items=db.execute("SELECT s.source,s.district,s.payload FROM snapshots s JOIN (SELECT source,district,MAX(rowid) id FROM snapshots WHERE source='cec' GROUP BY source,district) a ON s.rowid=a.id").fetchall()
  checks={(s,d):(checked,stamp) for s,d,checked,stamp in db.execute('SELECT source,district,checked,stamp FROM checks')}
  partials=db.execute('SELECT source,district,payload FROM partial_tallies').fetchall()
  calls=db.execute('SELECT source,district,candidate,stamp,url FROM news_calls').fetchall()
 result={s:{**x,**STATE[s],'data':{}} for s,x in SOURCES.items()}
 for s,d,p in items:
  if s in result and d in GROUP:
   item=json.loads(p)
   if (s,d) in checks:item['checked_at'],item['source_updated_at']=checks[s,d]
   result[s]['data'][d]=item
 for sid,d,p in partials:
  if sid in result and d in GROUP:result[sid].setdefault('partial_data',{})[d]=json.loads(p)
 for sid,d,rid,ts,url in calls:
  if sid in result and d in GROUP:result[sid].setdefault('news_calls',{}).setdefault(d,{})[rid]={'as_of':ts,'url':url,'kind':'self_declared'}
 result['cec']['collection']={k:dict(v) for k,v in COLLECTION.copy().items()}
 result['cec']['preflight']=dict(PREFLIGHT)
 result['cec']['collector_failures']=dict(POLL_ERRORS)
 result['cec']['directory']=dict(DIRECTORY)
 for sid,diag in MEDIA_DIAG.copy().items():
  if sid in result:result[sid]['diagnostic']=dict(diag)
 # Persisted source rows remain selectable after restart even before the next poll.
 # Per-source persisted freshness: last successful validation vs actual source timestamp.
 # Observed timestamps are not evidence that a publisher has refreshed its vote feed.
 for sid,x in result.items():
  own=[(checked,source_stamp) for (src,d),(checked,source_stamp) in checks.items() if src==sid]
  latest_check=max((a for a,b in own),default=None)
  source_times=[p.get('source_updated_at') or p.get('as_of') for p in x['data'].values() if p.get('time_basis')!='observed']
  source_times=[t for t in source_times if t]
  with WORKER_LOCK:
   worker=dict(WORKER_STATUS.get(sid if sid in ('kaivote','pts') else 'mayor' if sid=='cec' else 'media:'+sid,{}))
  x['sync']={'last_validated_at':latest_check,'last_published_at':max(source_times,default=None),'worker':worker,'validated_regions':len(own)}
 # Expose diagnostics without treating an HTTP response as a fresh tally.
 for sid,x in result.items():
  if sid=='cec':continue
  diag=x.get('diagnostic',{})
  if diag.get('errors',{}).get('HTTP 429') and not diag.get('valid'):
   x.update(state='degraded',message='上游限流，保留最后有效票数')
 result['cec']['upstream_cooldown_seconds']=int(upstream_delay())
 for sid in ('cec',):
  result[sid]['mayor_town_coverage']={'configured':len(MAYOR_TOWNS),'unmatched':len(MAYOR_TOWN_UNMATCHED),'validated':sum(s==sid and d in MAYOR_TOWNS for s,d,_ in items)}
 result['cec']['coverage']={c:{'configured':sum(1 for g in GROUP.values() if g[0]['category']==c and g[0].get('page')),'total':sum(1 for g in GROUP.values() if g[0]['category']==c)} for c in ('mayor','council','town')}
 result['cec']['coverage']['town']['configured']=len({**TOWN_PROBE_PAGES,**TOWN_PAGES})
 result['cec']['coverage']['town']['directory_confirmed']=len(TOWN_PAGES)
 result['cec']['coverage']['town']['historical_format_probes']=len(TOWN_PROBE_PAGES)
 return {'server_time':now().isoformat(),'sources':result,'coverage_audit':coverage_audit(items),'phase':'before_count' if now()<START else 'counting' if now()<END else 'archive','backup':dict(BACKUP_STATUS)}
def latest():
 with CACHE_LOCK:
  if LATEST_CACHE['payload'] is None or time.monotonic()-LATEST_CACHE['at']>=3:
   payload=latest_uncached()
   raw=json.dumps(payload,ensure_ascii=False,separators=(',',':')).encode()
   LATEST_CACHE.update(at=time.monotonic(),payload=payload,json=raw,gzip=gzip.compress(raw,compresslevel=3))
  return LATEST_CACHE['payload']
def mayor_town_latest(county,source='cec'):
 parent='mayor:'+county
 keys=MAYOR_TOWNS if county=='all' else {k:g for k,g in MAYOR_TOWNS.items() if g[0]['parentDistrict']==parent}
 if county!='all' and parent not in MAYORS:raise ValueError('unknown county')
 pattern='mayor-town:%' if county=='all' else 'mayor-town:'+county+':%'
 with connect() as db:
  rows=db.execute("SELECT s.district,s.payload FROM snapshots s JOIN (SELECT district,MAX(rowid) id FROM snapshots WHERE source=? AND district LIKE ? GROUP BY district) a ON s.rowid=a.id",(source,pattern)).fetchall()
  checks={d:(c,s) for d,c,s in db.execute("SELECT district,checked,stamp FROM checks WHERE source=? AND district LIKE ?",(source,pattern))}
 out={}
 for key,body in rows:
  if key not in keys:continue
  item=json.loads(body);g=keys[key][0]
  item.update(name=g['townDisplay'],map_id=g['mapId'],parent_district=g['parentDistrict'])
  if key in checks:item['checked_at'],item['source_updated_at']=checks[key]
  # No local mayor winner status: these are geographical subdivisions only.
  item.pop('marks',None);item.pop('marks_available',None)
  out[g['mapId']]=item
 return {'source':source,'category':'mayor-town','county':county,'configured':len(keys),'validated':len(out),'data':out}
class Handler(BaseHTTPRequestHandler):
 def reply(self,obj,typ='application/json; charset=utf-8',status=200,cache='no-store',precompressed=None):
  b=obj if isinstance(obj,bytes) else json.dumps(obj,ensure_ascii=False,separators=(',',':')).encode()
  encoded='gzip' in self.headers.get('Accept-Encoding','').lower() and len(b)>2048
  if encoded:b=precompressed if precompressed is not None else gzip.compress(b,compresslevel=3)
  self.send_response(status);self.send_header('Content-Type',typ);self.send_header('Content-Length',str(len(b)));self.send_header('Cache-Control',cache);self.send_header('Vary','Accept-Encoding');self.send_header('X-Content-Type-Options','nosniff')
  if encoded:self.send_header('Content-Encoding','gzip')
  self.end_headers()
  try:self.wfile.write(b)
  except (BrokenPipeError,ConnectionResetError):pass
 def do_GET(self):
  u=urlsplit(self.path);q=parse_qs(u.query)
  if u.path=='/health':
   running={k:v.is_alive() for k,v in THREADS.items()}
   collecting=now()<END
   dead=[k for k,v in running.items() if not v] if collecting else []
   with WORKER_LOCK:workers={k:dict(v) for k,v in WORKER_STATUS.items()}
   return self.reply({'ok':True,'collectors_ok':not dead,'worker_status':workers,'dead_collectors':dead,'phase':'before_count' if now()<START else 'counting' if collecting else 'archive','candidates':len(ROSTER),'collectors':running,'collection':COLLECTION.copy(),'preflight':dict(PREFLIGHT),'directory':dict(DIRECTORY)})
  if u.path=='/api/latest':
   latest()
   with CACHE_LOCK:raw,compressed=LATEST_CACHE['json'],LATEST_CACHE['gzip']
   return self.reply(raw,precompressed=compressed)
  if u.path=='/api/roster':return self.reply(ROSTER_PUBLIC,cache='public, max-age=300')
  if u.path=='/api/mayor-towns':
   county=q.get('county',[''])[0]
   if county!='all' and (not re.fullmatch(r'\d{5}',county) or 'mayor:'+county not in MAYORS):return self.reply({'error':'invalid county'},status=400)
   source=q.get('source',['cec'])[0]
   if source!='cec':return self.reply({'error':'invalid source'},status=400)
   return self.reply(mayor_town_latest(county,source))
  if u.path=='/api/history':
   s=q.get('source',[''])[0];d=q.get('district',[''])[0]
   if s not in SOURCES or d not in GROUP:return self.reply({'error':'invalid query'},status=400)
   with connect() as db: rows=db.execute('SELECT payload FROM snapshots WHERE source=? AND district=? ORDER BY stamp,rowid',(s,d)).fetchall()
   return self.reply([json.loads(r[0]) for r in rows])
  if re.fullmatch(r'/maps/\d{5}\.json',u.path):
   path=ROOT/u.path.lstrip('/')
   if path.is_file():return self.reply(path.read_bytes(),cache='public, max-age=3600')
   return self.reply({'error':'not found'},status=404)
  if u.path=='/party-emblems.js':return self.reply((ROOT/'party-emblems.js').read_bytes(),'application/javascript; charset=utf-8',cache='public, max-age=3600')
  if u.path in ('/','/index.html'):return self.reply((ROOT/'index.html').read_bytes(),'text/html; charset=utf-8')
  return self.reply({'error':'not found'},status=404)
ROSTER_PUBLIC=json.dumps([{k:v for k,v in row.items() if not k.endswith('Original')} for row in ROSTER],ensure_ascii=False,separators=(',',':')).encode()
def supervised_worker(name,target,args=()):
 failures=0
 while now()<END:
  started=time.monotonic()
  with WORKER_LOCK:WORKER_STATUS[name]={'state':'running','started_at':now().isoformat(),'restarts':failures}
  try:
   target(*args)
   if now()>=END:break
   reason='worker returned before end of collection'
  except Exception as e:
   reason=type(e).__name__+': '+str(e)[:150]
  # Long-running workers that crash once should not inherit excessive backoff.
  failures=1 if time.monotonic()-started>600 else failures+1
  delay=min(300,15*2**min(4,failures-1))
  with WORKER_LOCK:WORKER_STATUS[name]={'state':'retrying','restarts':failures,'error':reason,'retry_after_seconds':delay,'checked_at':now().isoformat()}
  print('WORKER RECOVERY',name,reason,'retry',delay,flush=True)
  time.sleep(delay)
 with WORKER_LOCK:WORKER_STATUS[name]={'state':'finished','checked_at':now().isoformat(),'restarts':failures}
def start_worker(name,target,args=()):
 th=threading.Thread(target=supervised_worker,args=(name,target,args),name=name,daemon=True)
 THREADS[name]=th;th.start()
if __name__=='__main__':
 threading.Thread(target=backup_loop,daemon=True,name='database-backup').start()
 threading.Thread(target=preflight,daemon=True).start()
 for category in ('mayor','council','mayor-town','town'):start_worker(category,poll_category,(category,))
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','8080'))),Handler).serve_forever()
