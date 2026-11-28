"""Read-only, source-specific media collection. No guessed feeds are activated."""
import json,re,time,datetime,urllib.request,urllib.error
from pathlib import Path
from html.parser import HTMLParser
from urllib.parse import urlsplit,urljoin

HOSTS={'yahoo':['tw.news.yahoo.com','s.yimg.com'],'newtalk':['newtalk.tw'],'voco':['vocofm.com'],'rti':['rti.org.tw'],'udn':['udn.com'],'cna':['cna.com.tw'],'ltn':['ltn.com.tw'],'ftv':['ftvnews.com.tw'],'tvbs':['tvbs.com.tw'],'setn':['setn.com'],'ebc':['ebc.net.tw'],'cti':['ctinews.com'],'cts':['cts.com.tw'],'mirror':['mnews.tw'],'knews':['knews.com.tw','kmedia.com.tw'],'gvm':['gvm.com.tw']}
LANDING={'yahoo':'https://tw.news.yahoo.com/topic/2026election/','newtalk':'https://newtalk.tw/event/vote2026','voco':'https://news.vocofm.com/2026-election/','rti':'https://election2026.rti.org.tw/results.html','gvm':'https://event.gvm.com.tw/2026_rank/vote.html','ebc':'https://2026vote.ebc.net.tw/','cti':'https://ctinews.com/election/live?region=%E5%85%AD%E9%83%BD&tab=mayor','udn':'https://udn.com/vote2026/open','cna':'https://www.cna.com.tw/topic/newstopic/5144.aspx','ltn':'https://election.ltn.com.tw/2026/','ftv':'https://topic.ftvnews.com.tw/2026election/index2/','knews':'https://event.knews.com.tw/2026election'}
def allowed(sid,url):
 u=urlsplit(url);host=u.hostname or ''
 return u.scheme=='https' and not u.username and not u.password and u.port in (None,443) and (any(host==d or host.endswith('.'+d) for d in HOSTS.get(sid,[])) or (sid=='ebc' and host=='s3-ap-northeast-1.amazonaws.com' and u.path=='/img.news.ebc.net.tw/vote2026/vote2026.json') or (sid in ('ltn','setn','tvbs') and host=='vote2-dot-ltn-election.de.r.appspot.com' and (u.path in ('/outer/tvVote_1_SET.txt','/outer/tvVote_1_TVBS.txt','/outer/tvVote_1_CEC.txt') or (sid=='ltn' and re.fullmatch(r'/outer/mayorVote_1_(?:[2-7]|1[0-9]|2[0-5])\.txt',u.path)))))
class Redirect(urllib.request.HTTPRedirectHandler):
 def __init__(self,sid):self.sid=sid
 def redirect_request(self,req,fp,code,msg,headers,newurl):
  if not allowed(self.sid,newurl):raise ValueError('非该媒体授权域名的跳转')
  return super().redirect_request(req,fp,code,msg,headers,newurl)
def get(sid,url):
 if not allowed(sid,url):raise ValueError('非该媒体域名')
 req=urllib.request.Request(url,headers={'User-Agent':'IslandDecisionDesk/1.0 (public election results; low-frequency polling)','Accept':'application/json,text/html,application/javascript'})
 with urllib.request.build_opener(Redirect(sid)).open(req,timeout=8) as r:
  if not allowed(sid,r.geturl()):raise ValueError('非该媒体域名')
  data=r.read(3_000_001)
  if len(data)>3_000_000:raise ValueError('响应过大')
  return data.decode(r.headers.get_content_charset() or 'utf-8-sig').lstrip('\ufeff')
class Assets(HTMLParser):
 def __init__(self):super().__init__(convert_charrefs=True);self.urls=[];self.script_data=[]
 def handle_starttag(self,tag,attrs):
  a=dict(attrs)
  if tag=='script' and a.get('data-url'):self.script_data.append({k:v for k,v in attrs if k=='src' or k.startswith('data-')})
  for key,v in attrs:
   if key in ('src','href','data-url','data-api','data-src','data-endpoint') and v:self.urls.append(v)
def hints(sid,base,body):
 p=Assets();p.feed(body)
 raw=p.urls+re.findall(r'''["']((?:https://|/|\./|\.\./|[\w-]+/)[^"'<> \t\r\n]{1,260})["']''',body)
 out=set()
 for v in raw:
  try:
   u=urljoin(base,v);parts=urlsplit(u)
   if not allowed(sid,u) or parts.fragment:continue
   if re.search(r'(?i)(?:\.json$|/api/|/(?:vote|election|count|result)[^/]*\.js$)',parts.path) and not re.search(r'(?i)analytics|tracking|advert|jquery',parts.path):out.add(u)
  except ValueError:continue
 return sorted(out)[:20]
# Candidate URLs are read-only probes, never activated without verification.
PROBES={'yahoo':['https://s.yimg.com/cv/apiv2/twnews/Utility_Formal_v16.3.14_embed.html'],'voco':['https://news.vocofm.com/voco-election-data.php?p=mayors','https://news.vocofm.com/voco-election-data.php?p=council'],'rti':['https://election2026.rti.org.tw/data/results.json'],'ebc':['https://2026vote.ebc.net.tw/vote','https://s3-ap-northeast-1.amazonaws.com/img.news.ebc.net.tw/vote2026/vote2026.json'],'ltn':['https://election.ltn.com.tw/2026/realtime'],'cna':['https://www.cna.com.tw/news/aipl/202611285003.aspx','https://imgcdn.cna.com.tw/embed/2026election/live-r99.html?city=0&v=171','https://imgcdn.cna.com.tw/embed/2026election/assets/sheets-api.js'],'cti':['https://ctinews.com/election/live/map/mayor/63000','https://ctinews.com/election/live/map/councilor/67000/11'],'udn':['https://udn.com/vote2026/api/votecounting','https://udn.com/vote2026/api/votecounting_member','https://udn.com/vote2026/votecounting']}
def json_shape(obj,depth=0):
 if depth>=6:return type(obj).__name__
 if isinstance(obj,dict):return {str(k):json_shape(v,depth+1) for k,v in list(obj.items())[:8]}
 if isinstance(obj,list):return [json_shape(obj[0],depth+1)] if obj else []
 return obj if obj is None or isinstance(obj,(int,float,bool)) else str(obj)[:100]
def inspect_public(sid):
 urls=[LANDING[sid]]+PROBES.get(sid,[])
 report=[];links=set();assets=set()
 for u in urls:
  try:
   b=get(sid,u)
   item={'url':u,'bytes':len(b),'status':'reachable'}
   try:
    j=json.loads(b);item['json_shape']=list(j)[:20] if isinstance(j,dict) else ('array:'+str(len(j)) if isinstance(j,list) else type(j).__name__);item['sample']=json_shape(j)
    if sid=='voco' and 'voco-election-data.php' in u:item['payload_head']=b[:11000]
   except ValueError:
    if sid=='cna' and 'sheets-api.js' in u:item['script_head']=b[:14000]
    if sid=='ebc' and 'vote2026.json' in u:item['raw_sample']=b[:4500];item['raw_tail']=b[-500:]
    parser=Assets();parser.feed(b)
    if sid in ('ltn','udn','voco','rti') and parser.script_data:item['script_data']=parser.script_data[:12]
    if sid in ('udn','voco','rti','knews','cti','gvm','cna'):
     item['data_hints']=[line.strip()[:500] for line in b.splitlines() if re.search(r'(?i)(?:data-(?:api|url|endpoint)|\.json|vote2026.*(?:api|result|data))',line)][:18]
    if sid=='yahoo' and 'Utility_Formal' in u:
     item['embed_scripts']=[urljoin(u,v) for v in parser.urls if '.js' in v][:30]
     item['embed_head']=b[:2500]
     item['feed_context']=[b[max(0,m.start()-160):m.end()+300] for m in re.finditer(r'(?i)fetch\(|axios|\.json|\.csv|google|spreadsheet|apiUrl|dataUrl|voteData|票數|中選會',b)][:60]
    if sid=='linetoday':
     item['public_embeds']=[m[0][:1000] for m in re.finditer(r'<(?:iframe|embed|object)\b[^>]+>',b,re.I)][:20]
     item['election_context']=[b[max(0,m.start()-160):m.end()+260] for m in re.finditer(r'(?i)即時開票|得票數|開票結果|Election2026|voteData|tally|resultFeed|datawrapper|flourish',b)][:24]
     item['public_asset_urls']=[v[:300] for v in parser.urls if re.search(r'(?i)election|vote|embed|api|\.js',v)][:30]
    if sid=='yahoo':
     # Inspect public embeds and structured data without following unverified domains.
     item['public_embeds']=[{'tag':m[0][:900]} for m in re.finditer(r'<(?:iframe|embed|object)\b[^>]+>',b,re.I)][:24]
     item['election_context']=[b[max(0,m.start()-180):m.end()+350] for m in re.finditer(r'22縣市長即時開票|開票結果|datawrapper|flourish|infogram|election.{0,60}(?:json|api|embed)|vote.{0,50}(?:json|api|embed)',b,re.I)][:25]
     item['external_assets']=[u for u in parser.urls if re.search(r'(?i)election|vote|datawrapper|flourish|infogram|embed',u)][:30]
    if sid=='cti':
     # Record explicitly embedded public Nuxt state and route module hints for live pages.
     item['nuxt_state']=[b[m.start():m.start()+500] for m in re.finditer(r'<script[^>]*(?:__NUXT_DATA__|__NUXT__)[^>]*>',b,re.I)][:1]
     m=re.search(r'<script[^>]*id="__NUXT_DATA__"[^>]*>(.*?)</script>',b,re.S)
     if m:
      try:
       a=json.loads(m.group(1));root=a[1]
       item['nuxt_tail']=a[-65:]
       item['nuxt_keys']=[{'index':i,'keys':list(x),'sample':str(x)[:800]} for i,x in enumerate(a) if isinstance(x,dict) and any(re.search(r'(?i)vote|tally|count|live|snapshot|updated|result|feed',k) for k in x) and i>8900][:35]
      except (ValueError,TypeError,IndexError):pass
     item['live_html']=[b[max(0,m.start()-220):m.end()+400] for m in re.finditer(r'更新時間|得票數|liveApi|liveData|apiBase|window\.__NUXT__',b)][:10]
    if sid in ('voco','rti','knews','cti','gvm','cna'):
     item['inline_requests']=[b[max(0,m.start()-220):m.end()+420] for m in re.finditer(r'(?i)\bfetch\s*\(|\bgetJSON\s*\(|(?:const|let|var)\s+(?:API|DATA_URL|API_BASE|FEED_URL|ENDPOINT)\b|data-(?:api|url|endpoint)\s*=',b)][:12]
     if sid in ('knews','gvm','cna'):
      item['page_frames']=[{'url':v} for v in parser.urls if 'election' in v.lower() or 'vote' in v.lower()][:15]
    for v in parser.urls:
     try:
      x=urljoin(u,v);a=urlsplit(x)
      if allowed(sid,x) and a.path.endswith(('.js','.mjs')) and not re.search(r'(?i)jquery|analytics|tracking|gtm|advert|bootstrap|polyfill|vendor|md5|adpushup',a.path):assets.add(x)
     except ValueError:continue
    links.update(hints(sid,u,b))
   report.append(item)
  except urllib.error.HTTPError as e:report.append({'url':u,'http':e.code})
  except Exception as e:report.append({'url':u,'error':type(e).__name__})
 # Read at most four public first-party scripts, favor application bundles.
 # Discovery only: do not follow or activate an inferred data endpoint.
 scripts=sorted(assets,key=lambda u:(not bool(re.search(r'(?i)(realtime|live|count|open|result|vote)\b',urlsplit(u).path)),bool(re.search(r'(?i)candidate|cities|seats|all_rwd|default\.js|/c\.js',urlsplit(u).path)),not bool(re.search(r'(?i)main|app|election|index',urlsplit(u).path)),u))[:6]
 if sid=='rti':
  scripts=sorted(assets,key=lambda u:(not bool(re.search(r'/results(?:-council)?\.',urlsplit(u).path)),u))[:4]
 if sid=='cti':
  # The Nuxt entry script is declared by the page; prioritize its main module.
  scripts=sorted(assets,key=lambda u:u)[:35]
 for u in scripts:
  try:
   b=get(sid,u);links.update(hints(sid,u,b))
   item={'script':u,'bytes':len(b)}
   if sid in ('ltn','ebc','udn') and (sid!='ltn' or '/realtime-' in urlsplit(u).path):
    links.update(hints(sid,LANDING[sid],b))
    candidates=[line.strip()[:450] for line in b.splitlines() if re.search(r'(?i)\bfetch\s*\(|\bajax\s*\(|getJSON|\.json\b|(?:api|url|endpoint|dataPath|baseUrl)\s*[:=]|https?://|XMLHttpRequest',line)]
    item['request_expressions']=candidates[:15]
    if sid=='udn':
     item['request_context']=[b[max(0,m.start()-180):m.end()+550] for m in re.finditer(r'VITE_API|function C\(|votecounting\.json|function z\(',b)][:14]
    if sid=='ltn' and 'realtime-tv.js' in u:item['tv_script']=b[:8500]
    if sid=='ltn' and 'realtime-mayor.js' in u:item['mayor_script']=b[:7000]
    for raw in re.findall(r'''["']([^"'<> \t\r\n]{1,200}\.json(?:\?[^"'<> \t\r\n]{0,100})?)["']''',b):
     for base in (LANDING[sid],u):
      v=urljoin(base,raw)
      if allowed(sid,v) and not urlsplit(v).fragment:links.add(v)
   if sid=='cti':
    item['live_requests']=[b[max(0,m.start()-120):m.end()+240] for m in re.finditer(r'(?i)live.{0,30}(?:json|api|snapshot|feed|results|data)|(?:snapshot|tally|vote|result)[^\"\' ]{0,60}\\.json|live[A-Z][a-z]+Url|https?://[^\"\'\\s]+(?:election|live|cdn)',b)][:12]
   if sid=='linetoday':
    item['election_requests']=[b[max(0,m.start()-140):m.end()+260] for m in re.finditer(r'(?i)Election2026|voteData|tally|resultFeed|得票數|開票結果|election.{0,50}(?:api|json|feed|result)',b)][:18]
   if sid in ('rti','cti','voco','cna'):
    item['request_context']=[b[max(0,m.start()-150):m.end()+350] for m in re.finditer(r'(?i)\bfetch\s*\(|\$fetch\s*\(|useFetch\s*\(|\.json\b|https?://[^"''\s]+(?:api|vote|result)|(?:API_BASE|DATA_URL|FEED_URL)',b)][:18]
    if sid=='rti' and re.search(r'/results(?:-council)?\.',urlsplit(u).path):
     item['script_head']=b[:6000]
     links.update(hints(sid,LANDING[sid],b))
   report.append(item)
  except urllib.error.HTTPError as e:report.append({'script':u,'http':e.code})
  except Exception as e:report.append({'script':u,'error':type(e).__name__})
 # Probe a bounded number of explicit same-origin JSON links published by the source.
 checked={x.get('url') for x in report}
 for u in sorted(links):
  if not urlsplit(u).path.endswith('.json') or u in checked:continue
  if sum('feed' in x for x in report)>=2:break
  try:
   b=get(sid,u);j=json.loads(b);report.append({'feed':u,'status':'reachable','bytes':len(b),'sample':json_shape(j)})
  except urllib.error.HTTPError as e:report.append({'feed':u,'http':e.code})
  except Exception as e:report.append({'feed':u,'error':type(e).__name__})
 return {'probes':report,'candidate_links':sorted(links)[:25],'script_count':len(assets)}
def field(obj,path):
 if not isinstance(path,str) or not path:raise ValueError('缺少字段映射')
 for part in path.split('.'):
  if not isinstance(obj,dict) or part not in obj:raise ValueError('缺失字段 '+path)
  obj=obj[part]
 return obj
def normalize(body,cfg,groups,stamp,number,norm):
 """Explicit mapping only. No inference from arbitrary names/numbers in page text."""
 doc=json.loads(body)
 if cfg.get('provenance') not in ('independent','mixed'):raise ValueError('数据来源未经核验')
 ts=stamp(field(doc,cfg['timestamp']))
 races=field(doc,cfg['races'])
 if isinstance(races,dict):races=list(races.values())
 if not isinstance(races,list):raise ValueError('选区集合无效')
 out={};seen=set();bad=0
 for race in races:
  try:
   raw=str(field(race,cfg['district']))
   key=cfg.get('district_map',{}).get(raw,raw)
   if key not in groups:continue
   if key in seen:out.pop(key,None);raise ValueError('重复选区')
   seen.add(key);g=groups[key]
   if g[0]['category'] not in cfg['categories']:continue
   expected={r['number']:r for r in g};votes={}
   candidates=field(race,cfg['candidates'])
   if not isinstance(candidates,list):raise ValueError('候选人集合无效')
   for cand in candidates:
    no=number(field(cand,cfg['number']));r=expected.get(no)
    if not r or r['id'] in votes or norm(field(cand,cfg['name']))!=norm(r.get('nameOriginal',r['name'])):raise ValueError('候选人不符')
    votes[r['id']]=number(field(cand,cfg['votes']))
   if set(votes)!={r['id'] for r in g}:raise ValueError('名单不完整')
   sent=total=None
   if cfg.get('sent') and cfg.get('total'):
    sent=number(field(race,cfg['sent']));total=number(field(race,cfg['total']))
    if not 0<sent<=total:raise ValueError('进度无效')
   if not any(votes.values()) and sent is None:raise ValueError('无实际票数及回报进度')
   out[key]={'as_of':ts,'sent':sent,'total':total,'rows':votes,'marks':{},'marks_available':False,'provenance':cfg['provenance']}
  except (ValueError,TypeError,KeyError):bad+=1
 return out,bad
def read_config(path,sid):
 try:doc=json.loads(Path(path).read_text())
 except (OSError,ValueError):return None
 cfg=doc.get(sid) if isinstance(doc,dict) else None
 if not isinstance(cfg,dict) or not cfg.get('enabled'):return None
 if not allowed(sid,cfg.get('url','')) or cfg.get('provenance') not in ('independent','mixed'):raise ValueError('未经验证的媒体配置')
 if not isinstance(cfg.get('categories'),list) or not set(cfg['categories'])<= {'mayor','council','town'} or not cfg['categories']:raise ValueError('选举类别无效')
 return cfg
