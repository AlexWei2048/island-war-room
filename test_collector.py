"""Synthetic fixtures only: never sent to the public result API."""
import os,tempfile,unittest,datetime,json
from unittest.mock import patch
TMP=tempfile.TemporaryDirectory()
os.environ['DB_PATH']=TMP.name+'/test.sqlite'
import server as s

class CollectorTests(unittest.TestCase):
 def test_island_palette_emblems_packaged(self):
  content=(s.ROOT/'party-emblems.js').read_text()
  emblems=json.loads(content.split('const PARTY_EMBLEMS=',1)[1].strip().removesuffix(';'))
  self.assertEqual({r['party'] for r in s.ROSTER}-set(emblems),{'嘉意公益党'})
  self.assertEqual(len(emblems),26)
  for image in emblems.values():
   self.assertRegex(image,r'^data:image/(png|jpeg|webp);base64,[A-Za-z0-9+/]+=*
  s.CURSORS.clear()
  a=list(range(22))
  batches=[s.select_batch('test',a,6) for _ in range(4)]
  self.assertEqual(set(sum(batches,[])),set(a))
  self.assertEqual(batches[1],[6,7,8,9,10,11])
 def test_empty(self):
  self.assertEqual(s.select_batch('none',[],6),[])
 def test_parser(self):
  group=[{'number':1,'name':'甲','id':'a'},{'number':2,'name':'乙','id':'b'}]
  html='<p>資料更新時間：11/28&nbsp; 16:05:00</p><p>已送/應送: 1/4</p><table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>甲</td><td>1,234</td></tr><tr><td>2</td><td>乙</td><td>0</td></tr></table>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(html,group)['rows'],{'a':1234,'b':0})
   for invalid in [html.replace('1/4','0/4'),html.replace('甲','丙'),html.replace('11/28','11/27'),html.replace('1,234','—')]:
    with self.assertRaises(ValueError):s.cec_parse(invalid,group)
 def test_no_first_district_gate(self):
  g={str(i):[{'category':'mayor','page':str(i)}] for i in range(12)}
  def fake(url):
   if url.endswith('/0'):raise ValueError('no returns')
   return 'body'
  s.CURSORS.clear();s.READY.clear()
  with patch.object(s,'GROUP',g),patch.object(s,'fetch',side_effect=fake),patch.object(s,'cec_parse',return_value={}),patch.object(s,'save'):
   self.assertEqual(s.collect_category('mayor'),11)
   self.assertIn('mayor',s.READY)
 def test_all_fail_rotate(self):
  g={str(i):[{'category':'council','page':str(i)}] for i in range(20)}
  s.CURSORS.clear();s.READY.clear()
  with patch.object(s,'GROUP',g),patch.object(s,'fetch',side_effect=ValueError('not open')):
   self.assertEqual(s.collect_category('council'),0)
   self.assertEqual(s.CURSORS['council'],18)
   self.assertEqual(s.collect_category('council'),0)
   self.assertEqual(s.CURSORS['council'],16)
 def test_mark_only_after_complete(self):
  g=[{'number':1,'name':'甲','id':'a'}]
  page='<p>資料更新時間：11/28 16:05:00</p><p>已送/應送: 1/4</p><table><tr><th>註記</th><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>◎</td><td>1</td><td>甲</td><td>100</td></tr></table>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(page,g)['marks'],{})
   self.assertEqual(s.cec_parse(page.replace('1/4','4/4'),g)['marks'],{'a':'◎'})
 def test_unchanged_votes_keep_last_check(self):
  payload={'as_of':'2026-11-28T16:01:00+08:00','sent':1,'total':2,'rows':{'a':100},'marks':{}}
  s.save('cec','test-check',payload)
  payload={**payload,'as_of':'2026-11-28T16:02:00+08:00'}
  s.save('cec','test-check',payload)
  with s.connect() as db:
   self.assertEqual(db.execute("SELECT COUNT(*) FROM snapshots WHERE district='test-check'").fetchone()[0],1)
   self.assertEqual(db.execute("SELECT stamp FROM checks WHERE district='test-check'").fetchone()[0],payload['as_of'])
 def test_stale_after_unchanged_observation(self):
  base={'as_of':'2026-11-28T16:01:00+08:00','sent':1,'total':3,'rows':{'a':100}}
  s.save('cec','test-stale',base)
  s.save('cec','test-stale',{**base,'as_of':'2026-11-28T16:03:00+08:00'})
  s.save('cec','test-stale',{**base,'as_of':'2026-11-28T16:02:00+08:00','rows':{'a':90}})
  with s.connect() as db:
   self.assertEqual(db.execute("SELECT COUNT(*) FROM snapshots WHERE district='test-stale'").fetchone()[0],1)
 def test_official_root(self):
  self.assertEqual(s.SOURCES['cec']['url'],s.CEC_BASE)
  self.assertEqual(s.CEC_BASE,'https://vote.cec.gov.tw/2026-local/zh-TW/')
 def test_historical_shape_title_and_reserved_mark(self):
  g=[{'number':1,'name':'甲','id':'a','category':'council','cityDisplay':'台北市'}]
  page='<table><tr><td><b>臺北市 議員選舉 第1選舉區 候選人得票數</b></td></tr></table><p>投開票所數 已送/應送: 1,234/1,234</p><table><thead><tr><th>註記</th><th>號次</th><th>姓名</th><th>性別</th><th>得票數</th></tr></thead><tbody><tr><td>●</td><td>1</td><td>甲</td><td>女</td><td>9,123</td></tr></tbody></table><p>資料更新時間: 11/28 16:05:00</p>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   result=s.cec_parse(page,g)
   self.assertEqual((result['sent'],result['total'],result['rows'],result['marks']),(1234,1234,{'a':9123},{'a':'●'}))
   for bad in (page.replace('臺北市','新北市'),page.replace('議員選舉','市長選舉')):
    with self.assertRaises(ValueError):s.cec_parse(bad,g)
 def test_mayor_town_mapping(self):
  self.assertGreater(len(s.MAYOR_TOWNS),350)
  self.assertNotIn('mayor-town:63000:010',s.GROUP)
  g=s.MAYOR_TOWNS['mayor-town:63000:010']
  self.assertEqual(g[0]['page'],'TC/63000000100000000.html')
  self.assertEqual(g[0]['mapId'],'township:63000:63000010')
  self.assertEqual({x['id'] for x in g},{x['id'] for x in s.MAYORS['mayor:63000']})
 def test_subdivision_title(self):
  g=[{'number':1,'name':'甲','id':'a','category':'mayor-town','cityDisplay':'屏东县','townOriginal':'屏東市'}]
  html='<b>屏東縣 縣長選舉 候選人在 屏東市得票數</b><p>資料更新時間: 11/28 16:05:00</p><p>已送/應送: 1/2</p><table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>甲</td><td>99</td></tr></table>'
  # Original city name is needed: simplified 東 must match source 東.
  g[0]['cityDisplay']='屏東县'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(html,g)['rows'],{'a':99})
   with self.assertRaises(ValueError):s.cec_parse(html.replace('屏東市得票數','潮州鎮得票數'),g)
   with self.assertRaises(ValueError):s.cec_parse(html,[{**g[0],'category':'mayor'}])
 def test_subdivision_isolation(self):
  key='mayor-town:63000:010'
  s.save('cec',key,{'as_of':'2026-11-28T16:05:00+08:00','sent':1,'total':2,'rows':{'a':99},'marks':{'a':'◎'}})
  self.assertNotIn(key,s.latest_uncached()['sources']['cec']['data'])
  r=s.mayor_town_latest('63000')['data']['township:63000:63000010']
  self.assertEqual(r['rows'],{'a':99})
  self.assertNotIn('marks',r)
 def test_coverage_audit_complete_and_missing(self):
  g='mayor:63000';rows={r['id']:100 for r in s.GROUP[g]}
  valid={'rows':rows,'sent':2,'total':2}
  different={**valid,'rows':{**rows,next(iter(rows)):101}}
  result=s.coverage_audit([('cec',g,json.dumps(valid)),('udn',g,json.dumps(different)),('kaivote',g,json.dumps({'rows':{},'sent':2,'total':2}))])
  self.assertEqual(result['cec']['mayor']['reported'],1)
  self.assertEqual(result['cec']['mayor']['complete'],1)
  self.assertEqual(result['udn']['mayor']['different'][0]['id'],g)
  self.assertEqual(result['kaivote']['mayor']['reported'],0)
  self.assertEqual(result['cec']['mayor-town']['total'],368)
  self.assertEqual(result['cec']['council']['total'],221)
  self.assertEqual(result['cec']['town']['total'],204)
  result=s.coverage_audit([('cec',g,json.dumps({**valid,'sent':1})),('udn',g,json.dumps(valid))])
  self.assertEqual(result['udn']['mayor']['same'],0)
  self.assertEqual(result['udn']['mayor']['awaiting_official'],1)
 def test_online_backup_integrity(self):
  from pathlib import Path
  import sqlite3
  with tempfile.TemporaryDirectory() as path:
   db=Path(path)/'test.sqlite'
   with sqlite3.connect(db) as conn:
    conn.execute('CREATE TABLE votes(n INTEGER)')
    conn.execute('INSERT INTO votes VALUES(123)')
   with patch.object(s,'DB',db),patch.object(s,'BACKUP_STATUS',{}):
    s.backup_database()
    files=list((db.parent/'backups').glob('*.sqlite'))
    self.assertEqual(len(files),1)
    with sqlite3.connect(files[0]) as conn:
     self.assertEqual(conn.execute('SELECT n FROM votes').fetchone()[0],123)
    self.assertEqual(s.BACKUP_STATUS['state'],'ok')
 def test_latest_cache_bytes(self):
  import json,gzip
  s.LATEST_CACHE.update(at=0,payload=None,json=None,gzip=None)
  result=s.latest()
  self.assertEqual(json.loads(s.LATEST_CACHE['json']),result)
  self.assertEqual(gzip.decompress(s.LATEST_CACHE['gzip']),s.LATEST_CACHE['json'])
 def test_directory_only_official_explicit_links(self):
  g=s.MAYOR_TOWNS['mayor-town:63000:010'][0];key=g['mapId']
  with patch.object(s,'GROUP',{key:[{'category':'town'}]}):
   page='ZZ/63000000100000000.html'
   # Synthetic prefix is only a test fixture; never used as a production endpoint.
   valid='<a href="'+page+'">臺北市 松山區 區長選舉</a>'
   found,diag=s.town_directory(valid)
   self.assertEqual(found,{key:page})
   for bad in ('<a href="https://example.org/'+page+'">松山區 區長選舉</a>',valid.replace('松山區','信義區'),valid.replace('ZZ/','TC/')):
    self.assertEqual(s.town_directory(bad)[0],{})
 def test_town_probe_pages_are_roster_matched(self):
  pages=s.town_probe_pages()
  self.assertGreater(len(pages),0)
  self.assertEqual(set(pages),{k for k,g in s.GROUP.items() if g[0]['category']=='town'} & {g[0]['mapId'] for g in s.MAYOR_TOWNS.values()})
  for k,path in pages.items():
   self.assertEqual(path,'TD/'+k.split(':')[1]+'00'+k.split(':')[-1][-3:]+'0000000.html')
   self.assertEqual(s.GROUP[k][0]['category'],'town')
 def test_retry_delay(self):
  self.assertEqual(s.retry_delay('120'),120)
  self.assertEqual(s.retry_delay('99999'),900)
  self.assertEqual(s.retry_delay(None),90)
 def test_town_title_requires_exact_region(self):
  g=[{'number':1,'name':'甲','id':'a','category':'town','cityDisplay':'屏东县','townOriginal':'屏東市'}]
  page='<b>屏東縣 屏東市 市長選舉 候選人得票數</b><p>資料更新時間: 11/28 16:05:00</p><p>已送/應送: 1/4</p><table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>甲</td><td>100</td></tr></table>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(page,g)['rows'],{'a':100})
   with self.assertRaises(ValueError):s.cec_parse(page.replace('屏東市','潮州鎮'),g)
 def test_media_adapter(self):
  import json,media
  cfg={'provenance':'independent','timestamp':'updated','races':'races','district':'key','candidates':'candidates','number':'no','name':'name','votes':'votes','categories':['mayor']}
  group={'g':[{'category':'mayor','id':'a','number':1,'name':'甲'},{'category':'mayor','id':'b','number':2,'name':'乙'}]}
  body={'updated':'2026-11-28T16:05:00+08:00','races':[{'key':'g','candidates':[{'no':1,'name':'甲','votes':100},{'no':2,'name':'乙','votes':0}]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   out,bad=media.normalize(json.dumps(body),cfg,group,s.stamp,s.number,s.norm)
   self.assertEqual(out['g']['rows'],{'a':100,'b':0})
   self.assertIsNone(out['g']['total'])
   self.assertFalse(out['g']['marks_available'])
   body['races'][0]['candidates'][0]['name']='丙'
   self.assertEqual(media.normalize(json.dumps(body),cfg,group,s.stamp,s.number,s.norm),({},1))
   body['updated']='2026-11-28T15:59:00+08:00'
   with self.assertRaises(ValueError):media.normalize(json.dumps(body),cfg,group,s.stamp,s.number,s.norm)
 def test_media_domain_and_hints(self):
  import media
  self.assertTrue(media.allowed('udn','https://udn.com/vote2026/open'))
  self.assertFalse(media.allowed('udn','https://udn.com.example.org/api/votes'))
  self.assertFalse(media.allowed('udn','https://udn.com@evil.example/api/votes'))
  self.assertEqual(media.hints('udn','https://udn.com/vote2026/open','<a href="/api/results.json">data</a><a href="https://evil.example/api/data">x</a>'),['https://udn.com/api/results.json'])
 def test_public_discovery_script(self):
  import media
  page='<script src="/assets/app.js"></script>'
  with patch.object(media,'get',side_effect=[page,'const endpoint="/api/election/results.json";']):
   r=media.inspect_public('udn')
   self.assertIn('https://udn.com/api/election/results.json',r['candidate_links'])
   self.assertEqual(r['script_count'],1)
 def test_kaivote_reject_prior_and_replay(self):
  self.assertEqual(s.kaivote_parse({'schema':2,'stage':'prior','generatedAt':None}),({},{}))
  with self.assertRaises(ValueError):s.kaivote_parse({'schema':2,'stage':'replay','generatedAt':'2026-11-28T16:05:00+08:00'})
 def test_all_county_mayor_town_payload(self):
  result=s.mayor_town_latest('all','cec')
  self.assertEqual(result['configured'],len(s.MAYOR_TOWNS))
  self.assertEqual(result['county'],'all')
  for key in list(s.MAYOR_TOWNS)[:2]:
   g=s.MAYOR_TOWNS[key][0]
   p={'as_of':'2026-11-28T16:05:00+08:00','sent':1,'total':2,'rows':{g['id']:123}}
   s.save('udn',key,p)
   item=s.mayor_town_latest('all','udn')['data'][g['mapId']]
   self.assertEqual(item['parent_district'],g['parentDistrict'])
   self.assertEqual(item['rows'],p['rows'])
   self.assertEqual(item,s.mayor_town_latest(g['parentDistrict'].split(':')[1],'udn')['data'][g['mapId']])
 def test_kaivote_full_roster_and_source_isolation(self):
  key='mayor:63000';g=s.GROUP[key]
  candidates=[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]
  doc={'schema':2,'stage':'count','generatedAt':'2026-11-28T16:05:00+08:00','mayors':{'63000':{'sent':1,'total':2,'candidates':candidates}}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad=s.kaivote_parse(doc)
   self.assertEqual(set(rows[key]['rows']),{r['id'] for r in g})
   self.assertEqual(rows[key]['provenance'],'cec_republished')
   candidates[0]['name']='错名'
   self.assertNotIn(key,s.kaivote_parse(doc)[0])
  town='mayor-town:63000:010'
  s.save('kaivote',town,{'as_of':'2026-11-28T16:05:00+08:00','sent':1,'total':2,'rows':{'a':42}})
  self.assertEqual(s.mayor_town_latest('63000','kaivote')['data']['township:63000:63000010']['rows'],{'a':42})
  self.assertNotEqual(s.mayor_town_latest('63000')['data'].get('township:63000:63000010',{}).get('rows'),{'a':42})
 def test_cec_2026_minute_precision(self):
  g=[{'number':1,'name':'甲','id':'a','category':'mayor','cityDisplay':'屏东县'}]
  page='<b>屏東縣 縣長選舉 候選人得票數</b><p>已送投票所數/總投票所數: 1/740</p><table><tr><th>號次</th><th>姓名</th><th>性別</th><th>得票數</th><th>得票率%</th><th>推薦之政黨</th></tr><tr><td>1</td><td>甲</td><td>男</td><td>123</td><td>100.00</td><td>無黨籍</td></tr></table><p>資料更新時間: 11/28 16:04 (每分鐘更新)</p>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   result=s.cec_parse(page,g)
   self.assertEqual(result['as_of'],'2026-11-28T16:04:00+08:00')
   self.assertEqual(result['rows'],{'a':123})
   with self.assertRaises(ValueError):s.cec_parse(page.replace('1/740','0/740'),g)
 def test_pts_feed(self):
  g=s.MAYORS['mayor:63000']
  doc={'record_time':'2026-11-28T16:05:00+08:00','counties':[{'county':'63000','tbox_rcv':1,'tbox_tot':2,'candidates':[{'cand_no':r['number'],'tks':123} for r in g]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(set(s.pts_parse(doc)[0]['mayor:63000']['rows']),{r['id'] for r in g})
   doc['counties'][0]['candidates'].pop()
   self.assertFalse(s.pts_parse(doc)[0])
   doc['record_time']='2026-11-18T16:05:00+08:00'
   with self.assertRaises(ValueError):s.pts_parse(doc)
 def test_kaivote_current_nested_stations_and_reject_old(self):
  g=s.MAYORS['mayor:63000']
  row={'title':'臺北市 直轄市長選舉 候選人得票數','updatedAt':'2026-11-28T16:05:00+08:00','stations':{'reported':1,'total':2},'candidates':[{'no':r['number'],'name':r.get('nameOriginal',r['name']),'votes':123} for r in g]}
  doc={'schema':2,'stage':'prior','generatedAt':'2026-11-28T16:05:00+08:00','voteDate':'2026-11-28','mayors':{'63000':row}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.kaivote_parse(doc)[0]['mayor:63000']['sent'],1)
   row['updatedAt']='2026-09-14T16:05:00+08:00'
   self.assertFalse(s.kaivote_parse(doc)[0])
 def test_ebc_and_ltn_live_mayor(self):
  g=s.MAYORS['mayor:63000']
  e={'update':'11/28 16:05:39','data':[{'city':[{'city_name':'台北市','candidate':[{'can_id':str(r['number']).zfill(2),'name':r.get('nameOriginal',r['name']),'count':'123'} for r in g]}]}]}
  l={'data':{'2':[{'Number':r['number'],'Name':r.get('nameOriginal',r['name']),'tvNum':123,'tvTime':'1128160539'} for r in g]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(len(s.ebc_parse(e)[0]['mayor:63000']['rows']),len(g))
   self.assertEqual(len(s.ltn_parse(l,'setn')[0]['mayor:63000']['rows']),len(g))
   e['data'][0]['city'][0]['candidate'].pop()
   self.assertFalse(s.ebc_parse(e)[0])
 def test_udn_roster_and_empty_station(self):
  g=s.MAYORS['mayor:63000']
  doc={'tpc':{'city':'台北市','station':{'active':1,'total':2},'candidate':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'count':123} for r in g]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,_=s.udn_parse(doc,'2026-11-28T16:05:00+08:00')
   self.assertEqual(rows['mayor:63000']['time_basis'],'observed')
   doc['tpc']['station']['active']=0
   self.assertFalse(s.udn_parse(doc,'2026-11-28T16:05:00+08:00')[0])
 def test_voco_mixed_source_and_council(self):
  g=s.MAYORS['mayor:63000']
  doc={'part':'mayors','stage':'live','stale':False,'updatedAt':'2026-11-28T08:05:00Z','counties':{'63000':{'s':{'reported':0,'total':0},'c':{str(r['number']):123 for r in g}}},'names':{'63000':{str(r['number']):r.get('nameOriginal',r['name']) for r in g}},'src':{'63000':'TVBS'}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,_=s.voco_parse(doc,'mayors')
   self.assertEqual(rows['mayor:63000']['upstream'],'TVBS')
   self.assertIsNone(rows['mayor:63000']['sent'])
   doc['stale']=True
   with self.assertRaises(ValueError):s.voco_parse(doc,'mayors')
 def test_udn_town_votes_not_county_station_progress(self):
  key=next(k for k in s.MAYOR_TOWNS if k.startswith('mayor-town:63000:'))
  g=s.MAYOR_TOWNS[key]
  doc={'city':'台北市','station':{'active':1,'total':1790},'area_list':[{'district':key.split(':')[-1],'desc':g[0]['townOriginal'],'candidates':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':10} for r in g]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows=s.udn_town_parse(doc,'tpc','2026-11-28T16:05:00+08:00')
   self.assertIn(key,rows)
   self.assertIsNone(rows[key]['total'])
   doc['area_list'][0]['desc']='错误地名'
   self.assertFalse(s.udn_town_parse(doc,'tpc','2026-11-28T16:05:00+08:00'))
 def test_udn_city_detail_and_same_source(self):
  g=s.MAYORS['mayor:63000']
  race={'city':'台北市','station':{'active':1,'total':2},'candidate':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'list':[{'source':'CEC','votes':100},{'source':'UDN','votes':200}]} for r in g]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   t='2026-11-28T16:05:00+08:00'
   rows,_=s.udn_city_parse(race,'tpc',t)
   self.assertEqual(set(rows['mayor:63000']['rows'].values()),{200})
   self.assertIsNone(rows['mayor:63000']['sent'])
   race['candidate'][0]['list'].pop()
   rows,_=s.udn_city_parse({'tpc':race},'tpc',t)
   self.assertEqual(set(rows['mayor:63000']['rows'].values()),{100})
   self.assertEqual(rows['mayor:63000']['provenance'],'cec_republished')
   race['candidate'].pop()
   self.assertFalse(s.udn_city_parse(race,'tpc',t)[0])
   with self.assertRaises(ValueError):s.udn_city_parse({'ntpc':race},'tpc',t)
 def test_candidate_typography_only(self):
  g=[{'number':1,'name':'曾國大 Masaw · Moto','id':'a'},{'number':2,'name':'黃茹君 Haking Yumaʼ','id':'b'}]
  rows=[{'no':1,'name':'曾國大 Masaw･Moto','votes':123},{'no':2,'name':'黄茹君 Haking Yuma’','votes':45}]
  self.assertEqual(s.media_mayor_rows(g,rows,'no','name','votes'),{'a':123,'b':45})
  rows[0]['name']='曾國太 Masaw･Moto'
  with self.assertRaises(ValueError):s.media_mayor_rows(g,rows,'no','name','votes')
 def test_snapshot_retains_provenance_change(self):
  p={'as_of':'2026-11-28T16:05:00+08:00','sent':None,'total':None,'rows':{'a':100},'marks':{},'provenance':'mixed','upstream':'TVBS'}
  s.save('voco','test-upstream',p)
  s.save('voco','test-upstream',{**p,'as_of':'2026-11-28T16:06:00+08:00','upstream':'EBC'})
  with s.connect() as db:
   self.assertEqual(db.execute("SELECT COUNT(*) FROM snapshots WHERE district='test-upstream'").fetchone()[0],2)
 def test_newtalk_verified_current_snapshot(self):
  g=s.MAYORS['mayor:63000']
  c={'areaCode':'63000','areaName':'台北市','contestCode':'mayor-63000','contestStatus':'running','health':'healthy','isStale':False,'snapshotId':123,'sourceUpdatedAt':'2026-11-28T16:05:00+08:00','summary':{'candidateCount':len(g)},'options':[{'optionType':'candidate','ballotNumber':r['number'],'candidateName':r.get('nameOriginal',r['name']),'votes':100} for r in g]}
  doc={'status':True,'result':{'meta':{'eventCode':'2026-local','eventStatus':'running'},'cities':[c]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,_=s.newtalk_parse(doc)
   self.assertEqual(rows['mayor:63000']['provenance'],'cec_republished')
   self.assertEqual(len(rows['mayor:63000']['rows']),len(g))
   c['isStale']=True
   self.assertFalse(s.newtalk_parse(doc)[0])
   c['isStale']=False;c['options'].pop()
   self.assertFalse(s.newtalk_parse(doc)[0])
   doc['result']['meta']['eventStatus']='default'
   with self.assertRaises(ValueError):s.newtalk_parse(doc)
 def test_udn_complete_town_sum_requires_every_area_and_candidate(self):
  parent=s.MAYORS['mayor:63000']
  expected=[(k,g) for k,g in s.MAYOR_TOWNS.items() if g[0]['parentDistrict']=='mayor:63000']
  self.assertTrue(expected)
  areas=[{'district':k.split(':')[-1],'desc':g[0]['townOriginal'],'candidates':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':10 if i==0 else 0} for r in g]} for i,(k,g) in enumerate(expected)]
  doc={'city':'台北市','area_list':areas}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   key,p=s.udn_complete_town_sum(doc,'tpc','2026-11-28T16:05:00+08:00')
   self.assertEqual(key,'mayor:63000')
   self.assertEqual(p['rows'],{r['id']:10 for r in parent})
   self.assertEqual(p['aggregation'],'complete_same_response_townships')
   self.assertIsNone(p['sent'])
   with self.assertRaises(ValueError):s.udn_complete_town_sum({**doc,'area_list':areas[:-1]},'tpc','2026-11-28T16:05:00+08:00')
   areas[0]['candidates'].pop()
   with self.assertRaises(ValueError):s.udn_complete_town_sum(doc,'tpc','2026-11-28T16:05:00+08:00')
 def test_cna_integral_gviz_cells_only(self):
  g=s.MAYORS['mayor:63000']
  doc={'status':'ok','table':{'cols':[{'label':v} for v in ['號次','姓名','政黨','得票數']],'rows':[{'c':[{'v':float(r['number'])},{'v':r.get('nameOriginal',r['name'])},{'v':'黨'},{'v':100.0}]} for r in g]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   def raw():return 'google.visualization.Query.setResponse('+json.dumps(doc,ensure_ascii=False)+');'
   _,p=s.cna_parse(raw(),'63000','2026-11-28T16:05:00+08:00')
   self.assertEqual(set(p['rows'].values()),{100})
   doc['table']['rows'][0]['c'][3]['v']=100.5
   with self.assertRaises(ValueError):s.cna_parse(raw(),'63000','2026-11-28T16:05:00+08:00')
 def test_ltn_partial_separate_no_missing_zero(self):
  g=s.MAYORS['mayor:63000']
  c=[{'Number':r['number'],'Name':r.get('nameOriginal',r['name']),'tvNum':100 if i==0 else None,'tvTime':'1128160500'} for i,r in enumerate(g)]
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   p=s.ltn_partial_rows(c,g,'tvNum','2026-11-28T16:05:00+08:00','tvTime')
   self.assertEqual(p['rows'],{g[0]['id']:100})
   self.assertTrue(p['partial'])
   self.assertTrue(s.save_partial('tvbs','mayor:63000',p))
   with s.connect() as db:
    self.assertIsNotNone(db.execute("SELECT payload FROM partial_tallies WHERE source='tvbs' AND district='mayor:63000'").fetchone())
   c[0]['Name']='錯誤姓名'
   with self.assertRaises(ValueError):s.ltn_partial_rows(c,g,'tvNum','2026-11-28T16:05:00+08:00','tvTime')
 def test_cec_typography_mismatch_guard(self):
  g=[{'number':1,'name':'黃茹君 Haking Yumaʼ','id':'a'}]
  body='<table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>黄茹君 Haking Yuma’</td><td>100</td></tr></table>已送投票所數/總投票所數: 1/2 資料更新時間: 11/28 16:05'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(body,g)['rows'],{'a':100})
   with self.assertRaises(ValueError):s.cec_parse(body.replace('茹君','茹軍'),g)
 def test_cec_changhua_verified_name_difference(self):
  group=s.GROUP['council:10007:08']
  row=next(r for r in group if r['number']==9)
  self.assertEqual(row.get('nameOriginal',row['name']),'洪建興')
  self.assertTrue(s.cec_name_match(row,'洪健興'))
  self.assertFalse(s.cec_name_match({**row,'districtId':'council:10007:07'},'洪健興'))
  self.assertFalse(s.cec_name_match({**row,'number':8},'洪健興'))
  self.assertFalse(s.cec_name_match(row,'洪建新'))
  body='<table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr>'+''.join(f"<tr><td>{r['number']}</td><td>{'洪健興' if r['number']==9 else r.get('nameOriginal',r['name'])}</td><td>100</td></tr>" for r in group)+'</table>已送投票所數/總投票所數: 1/109 資料更新時間: 11/28 16:05'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(len(s.cec_parse(body,group)['rows']),len(group))
   with self.assertRaises(ValueError):s.cec_parse(body.replace('洪健興','洪建新'),group)
 def test_cti_live_state_complete_roster(self):
  g=s.MAYORS['mayor:63000']
  race={'raceId':'mayor-63000','county':{'code':'63000','name':'臺北市'},'reported':True,'progress':{'counted':100*len(g)},'candidates':[{'no':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]}
  live={'settings':{'mode':'live','phase':'counting','updatedAt':'2026-11-28T16:05:00+08:00'},'mayors':{'counties':[race]}}
  # Encode a minimal Nuxt reference table; numeric values are references too.
  a=[['ShallowReactive',1],{}]
  def encode(v):
   i=len(a);a.append(None)
   a[i]={k:encode(w) for k,w in v.items()} if isinstance(v,dict) else [encode(w) for w in v] if isinstance(v,list) else v
   return i
  a[1]['state']=encode({'$slive':live})
  raw='<script id="__NUXT_DATA__" type="application/json">'+json.dumps(a)+'</script>'
  self.assertEqual(s.cti_state(raw),live)
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad,_=s.cti_parse_state(s.cti_state(raw),'mayor')
   self.assertEqual(rows['mayor:63000']['rows'],{r['id']:100 for r in g})
   self.assertFalse(bad)
   race['candidates'][0]['votes']=None
   self.assertFalse(s.cti_parse_state(live,'mayor')[0])
   live['settings']['mode']='demo'
   with self.assertRaises(ValueError):s.cti_parse_state(live,'mayor')
 def test_udn_rotation_all_counties(self):
  codes=list(s.UDN_CODES);cursor=0;seen=set()
  for _ in range(3):
   batch,cursor=s.udn_batch_codes(codes,cursor)
   self.assertEqual(len(batch),8)
   self.assertEqual(len(set(batch)),8)
   seen.update(batch)
  self.assertEqual(seen,set(codes))
  self.assertEqual(cursor,24)
 def test_pts_council_complete_roster(self):
  key='council:63000:01';g=s.GROUP[key]
  district={'district':'01','tbox_rcv':1,'tbox_tot':2,'candidates':[{'cand_no':r['number'],'cand_name':r.get('nameOriginal',r['name']),'tks':100} for r in g]}
  doc={'record_time':'2026-11-28T16:05:00+08:00','counties':[{'county':'63000','districts':[district]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad=s.pts_council_parse(doc)
   self.assertEqual(rows[key]['rows'],{r['id']:100 for r in g})
   self.assertFalse(bad)
   district['candidates'].pop()
   self.assertFalse(s.pts_council_parse(doc)[0])
 def test_kaivote_dual_name_and_wrong_identity(self):
  key='council:63000:08';g=s.GROUP[key]
  candidates=[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]
  row=next(c for c in candidates if 'Haisul' in c['name'])
  row['name']='孔垂崢'
  doc={'schema':2,'stage':'count','generatedAt':'2026-11-28T16:05:00+08:00','council':{'63000':{'08':{'sent':1,'total':2,'candidates':candidates}}}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertIn(key,s.kaivote_parse(doc)[0])
   row['name']='孔垂'
   self.assertNotIn(key,s.kaivote_parse(doc)[0])
 def test_udn_council_dual_name_alias_strict(self):
  g=[{'number':1,'name':'孔垂崢','nameOriginal':'孔垂崢 Haisul Islituan','id':'a'},{'number':2,'name':'林家豪','id':'b'}]
  rows=[{'number':1,'name':'孔垂崢','votes':100},{'number':2,'name':'林家豪','votes':50}]
  self.assertEqual(s.media_mayor_rows(g,rows,'number','name','votes',name_match=s.udn_council_name_match),{'a':100,'b':50})
  with self.assertRaises(ValueError):s.media_mayor_rows(g,rows,'number','name','votes')
  with self.assertRaises(ValueError):s.media_mayor_rows(g,[{**rows[0],'name':'孔垂'} ,rows[1]],'number','name','votes',name_match=s.udn_council_name_match)
  with self.assertRaises(ValueError):s.media_mayor_rows(g,[{**rows[0],'number':2},rows[1]],'number','name','votes',name_match=s.udn_council_name_match)
  self.assertFalse(s.udn_council_name_match(g+[{'number':3,'name':'孔垂崢','id':'c'}],g[0],'孔垂崢'))
  self.assertTrue(s.udn_council_name_match([{'number':4,'name':'戴瑋姗'}],{'number':4,'name':'戴瑋姗'},'戴瑋姍'))
 def test_udn_council_verified_roster(self):
  key='council:63000:01';g=s.GROUP[key]
  area={'code':'tpc01','station':{'active':1,'total':2},'candidates':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]}
  doc={'city':'台北市','area_list':[area]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad=s.udn_council_parse(doc,'tpc','2026-11-28T16:05:00+08:00')
   self.assertEqual(rows[key]['rows'],{r['id']:100 for r in g})
   self.assertFalse(bad)
   self.assertEqual(rows[key]['sent'],1)
   area['candidates'].pop()
   self.assertFalse(s.udn_council_parse(doc,'tpc','2026-11-28T16:05:00+08:00')[0])
 def test_media_declarations_explicit_only(self):
  g=[{'number':1,'id':'a'},{'number':2,'id':'b'}]
  self.assertEqual(s.explicit_media_calls(g,[{'no':1,'status':'elected','sourceMark':'V','declarationSource':'self'},{'no':2,'status':'leading'}],'no','cti'),{'a':'◎'})
  self.assertEqual(s.explicit_media_calls(g,[{'number':1,'stamp_elected':True},{'number':2,'stamp_own':True}],'number','udn'),{'a':'◎'})
  self.assertEqual(s.explicit_media_calls(g,[{'no':1,'status':'elected'}],'no','cti'),{})
 def test_cna_calls_only_explicit_complete_county_sections(self):
  target='mayor:09020';g=s.MAYORS[target];r=g[0]
  def body():
   return '<h1>2026/11/28 九合一</h1>'+''.join('<h2>'+a[0].get('cityOriginal',a[0]['cityDisplay'])+'</h2>' + ('<p>'+r.get('nameOriginal',r['name'])+'</p><p>自行宣布當選（國民黨）</p>' if key==target else '<p>開票中</p>') for key,a in s.MAYORS.items())
  self.assertEqual(s.cna_call_parse(body()),{target:r['id']})
  self.assertEqual(s.cna_call_parse(body().replace('自行宣布當選','暫時領先')),{})
  with self.assertRaises(ValueError):s.cna_call_parse('<h1>2026/11/28 九合一</h1><h2>金門縣</h2>')
if __name__=='__main__':unittest.main()
)
  html=(s.ROOT/'index.html').read_text()
  self.assertIn('src="/party-emblems.js?v=64e7d4799588"',html)
  self.assertIn("typeof PARTY_EMBLEMS==='undefined'?{}:PARTY_EMBLEMS",html)
 def test_rotate(self):
  s.CURSORS.clear()
  a=list(range(22))
  batches=[s.select_batch('test',a,6) for _ in range(4)]
  self.assertEqual(set(sum(batches,[])),set(a))
  self.assertEqual(batches[1],[6,7,8,9,10,11])
 def test_empty(self):
  self.assertEqual(s.select_batch('none',[],6),[])
 def test_parser(self):
  group=[{'number':1,'name':'甲','id':'a'},{'number':2,'name':'乙','id':'b'}]
  html='<p>資料更新時間：11/28&nbsp; 16:05:00</p><p>已送/應送: 1/4</p><table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>甲</td><td>1,234</td></tr><tr><td>2</td><td>乙</td><td>0</td></tr></table>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(html,group)['rows'],{'a':1234,'b':0})
   for invalid in [html.replace('1/4','0/4'),html.replace('甲','丙'),html.replace('11/28','11/27'),html.replace('1,234','—')]:
    with self.assertRaises(ValueError):s.cec_parse(invalid,group)
 def test_no_first_district_gate(self):
  g={str(i):[{'category':'mayor','page':str(i)}] for i in range(12)}
  def fake(url):
   if url.endswith('/0'):raise ValueError('no returns')
   return 'body'
  s.CURSORS.clear();s.READY.clear()
  with patch.object(s,'GROUP',g),patch.object(s,'fetch',side_effect=fake),patch.object(s,'cec_parse',return_value={}),patch.object(s,'save'):
   self.assertEqual(s.collect_category('mayor'),11)
   self.assertIn('mayor',s.READY)
 def test_all_fail_rotate(self):
  g={str(i):[{'category':'council','page':str(i)}] for i in range(20)}
  s.CURSORS.clear();s.READY.clear()
  with patch.object(s,'GROUP',g),patch.object(s,'fetch',side_effect=ValueError('not open')):
   self.assertEqual(s.collect_category('council'),0)
   self.assertEqual(s.CURSORS['council'],18)
   self.assertEqual(s.collect_category('council'),0)
   self.assertEqual(s.CURSORS['council'],16)
 def test_mark_only_after_complete(self):
  g=[{'number':1,'name':'甲','id':'a'}]
  page='<p>資料更新時間：11/28 16:05:00</p><p>已送/應送: 1/4</p><table><tr><th>註記</th><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>◎</td><td>1</td><td>甲</td><td>100</td></tr></table>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(page,g)['marks'],{})
   self.assertEqual(s.cec_parse(page.replace('1/4','4/4'),g)['marks'],{'a':'◎'})
 def test_unchanged_votes_keep_last_check(self):
  payload={'as_of':'2026-11-28T16:01:00+08:00','sent':1,'total':2,'rows':{'a':100},'marks':{}}
  s.save('cec','test-check',payload)
  payload={**payload,'as_of':'2026-11-28T16:02:00+08:00'}
  s.save('cec','test-check',payload)
  with s.connect() as db:
   self.assertEqual(db.execute("SELECT COUNT(*) FROM snapshots WHERE district='test-check'").fetchone()[0],1)
   self.assertEqual(db.execute("SELECT stamp FROM checks WHERE district='test-check'").fetchone()[0],payload['as_of'])
 def test_stale_after_unchanged_observation(self):
  base={'as_of':'2026-11-28T16:01:00+08:00','sent':1,'total':3,'rows':{'a':100}}
  s.save('cec','test-stale',base)
  s.save('cec','test-stale',{**base,'as_of':'2026-11-28T16:03:00+08:00'})
  s.save('cec','test-stale',{**base,'as_of':'2026-11-28T16:02:00+08:00','rows':{'a':90}})
  with s.connect() as db:
   self.assertEqual(db.execute("SELECT COUNT(*) FROM snapshots WHERE district='test-stale'").fetchone()[0],1)
 def test_official_root(self):
  self.assertEqual(s.SOURCES['cec']['url'],s.CEC_BASE)
  self.assertEqual(s.CEC_BASE,'https://vote.cec.gov.tw/2026-local/zh-TW/')
 def test_historical_shape_title_and_reserved_mark(self):
  g=[{'number':1,'name':'甲','id':'a','category':'council','cityDisplay':'台北市'}]
  page='<table><tr><td><b>臺北市 議員選舉 第1選舉區 候選人得票數</b></td></tr></table><p>投開票所數 已送/應送: 1,234/1,234</p><table><thead><tr><th>註記</th><th>號次</th><th>姓名</th><th>性別</th><th>得票數</th></tr></thead><tbody><tr><td>●</td><td>1</td><td>甲</td><td>女</td><td>9,123</td></tr></tbody></table><p>資料更新時間: 11/28 16:05:00</p>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   result=s.cec_parse(page,g)
   self.assertEqual((result['sent'],result['total'],result['rows'],result['marks']),(1234,1234,{'a':9123},{'a':'●'}))
   for bad in (page.replace('臺北市','新北市'),page.replace('議員選舉','市長選舉')):
    with self.assertRaises(ValueError):s.cec_parse(bad,g)
 def test_mayor_town_mapping(self):
  self.assertGreater(len(s.MAYOR_TOWNS),350)
  self.assertNotIn('mayor-town:63000:010',s.GROUP)
  g=s.MAYOR_TOWNS['mayor-town:63000:010']
  self.assertEqual(g[0]['page'],'TC/63000000100000000.html')
  self.assertEqual(g[0]['mapId'],'township:63000:63000010')
  self.assertEqual({x['id'] for x in g},{x['id'] for x in s.MAYORS['mayor:63000']})
 def test_subdivision_title(self):
  g=[{'number':1,'name':'甲','id':'a','category':'mayor-town','cityDisplay':'屏东县','townOriginal':'屏東市'}]
  html='<b>屏東縣 縣長選舉 候選人在 屏東市得票數</b><p>資料更新時間: 11/28 16:05:00</p><p>已送/應送: 1/2</p><table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>甲</td><td>99</td></tr></table>'
  # Original city name is needed: simplified 東 must match source 東.
  g[0]['cityDisplay']='屏東县'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(html,g)['rows'],{'a':99})
   with self.assertRaises(ValueError):s.cec_parse(html.replace('屏東市得票數','潮州鎮得票數'),g)
   with self.assertRaises(ValueError):s.cec_parse(html,[{**g[0],'category':'mayor'}])
 def test_subdivision_isolation(self):
  key='mayor-town:63000:010'
  s.save('cec',key,{'as_of':'2026-11-28T16:05:00+08:00','sent':1,'total':2,'rows':{'a':99},'marks':{'a':'◎'}})
  self.assertNotIn(key,s.latest_uncached()['sources']['cec']['data'])
  r=s.mayor_town_latest('63000')['data']['township:63000:63000010']
  self.assertEqual(r['rows'],{'a':99})
  self.assertNotIn('marks',r)
 def test_coverage_audit_complete_and_missing(self):
  g='mayor:63000';rows={r['id']:100 for r in s.GROUP[g]}
  valid={'rows':rows,'sent':2,'total':2}
  different={**valid,'rows':{**rows,next(iter(rows)):101}}
  result=s.coverage_audit([('cec',g,json.dumps(valid)),('udn',g,json.dumps(different)),('kaivote',g,json.dumps({'rows':{},'sent':2,'total':2}))])
  self.assertEqual(result['cec']['mayor']['reported'],1)
  self.assertEqual(result['cec']['mayor']['complete'],1)
  self.assertEqual(result['udn']['mayor']['different'][0]['id'],g)
  self.assertEqual(result['kaivote']['mayor']['reported'],0)
  self.assertEqual(result['cec']['mayor-town']['total'],368)
  self.assertEqual(result['cec']['council']['total'],221)
  self.assertEqual(result['cec']['town']['total'],204)
  result=s.coverage_audit([('cec',g,json.dumps({**valid,'sent':1})),('udn',g,json.dumps(valid))])
  self.assertEqual(result['udn']['mayor']['same'],0)
  self.assertEqual(result['udn']['mayor']['awaiting_official'],1)
 def test_online_backup_integrity(self):
  from pathlib import Path
  import sqlite3
  with tempfile.TemporaryDirectory() as path:
   db=Path(path)/'test.sqlite'
   with sqlite3.connect(db) as conn:
    conn.execute('CREATE TABLE votes(n INTEGER)')
    conn.execute('INSERT INTO votes VALUES(123)')
   with patch.object(s,'DB',db),patch.object(s,'BACKUP_STATUS',{}):
    s.backup_database()
    files=list((db.parent/'backups').glob('*.sqlite'))
    self.assertEqual(len(files),1)
    with sqlite3.connect(files[0]) as conn:
     self.assertEqual(conn.execute('SELECT n FROM votes').fetchone()[0],123)
    self.assertEqual(s.BACKUP_STATUS['state'],'ok')
 def test_latest_cache_bytes(self):
  import json,gzip
  s.LATEST_CACHE.update(at=0,payload=None,json=None,gzip=None)
  result=s.latest()
  self.assertEqual(json.loads(s.LATEST_CACHE['json']),result)
  self.assertEqual(gzip.decompress(s.LATEST_CACHE['gzip']),s.LATEST_CACHE['json'])
 def test_directory_only_official_explicit_links(self):
  g=s.MAYOR_TOWNS['mayor-town:63000:010'][0];key=g['mapId']
  with patch.object(s,'GROUP',{key:[{'category':'town'}]}):
   page='ZZ/63000000100000000.html'
   # Synthetic prefix is only a test fixture; never used as a production endpoint.
   valid='<a href="'+page+'">臺北市 松山區 區長選舉</a>'
   found,diag=s.town_directory(valid)
   self.assertEqual(found,{key:page})
   for bad in ('<a href="https://example.org/'+page+'">松山區 區長選舉</a>',valid.replace('松山區','信義區'),valid.replace('ZZ/','TC/')):
    self.assertEqual(s.town_directory(bad)[0],{})
 def test_town_probe_pages_are_roster_matched(self):
  pages=s.town_probe_pages()
  self.assertGreater(len(pages),0)
  self.assertEqual(set(pages),{k for k,g in s.GROUP.items() if g[0]['category']=='town'} & {g[0]['mapId'] for g in s.MAYOR_TOWNS.values()})
  for k,path in pages.items():
   self.assertEqual(path,'TD/'+k.split(':')[1]+'00'+k.split(':')[-1][-3:]+'0000000.html')
   self.assertEqual(s.GROUP[k][0]['category'],'town')
 def test_retry_delay(self):
  self.assertEqual(s.retry_delay('120'),120)
  self.assertEqual(s.retry_delay('99999'),900)
  self.assertEqual(s.retry_delay(None),90)
 def test_town_title_requires_exact_region(self):
  g=[{'number':1,'name':'甲','id':'a','category':'town','cityDisplay':'屏东县','townOriginal':'屏東市'}]
  page='<b>屏東縣 屏東市 市長選舉 候選人得票數</b><p>資料更新時間: 11/28 16:05:00</p><p>已送/應送: 1/4</p><table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>甲</td><td>100</td></tr></table>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(page,g)['rows'],{'a':100})
   with self.assertRaises(ValueError):s.cec_parse(page.replace('屏東市','潮州鎮'),g)
 def test_media_adapter(self):
  import json,media
  cfg={'provenance':'independent','timestamp':'updated','races':'races','district':'key','candidates':'candidates','number':'no','name':'name','votes':'votes','categories':['mayor']}
  group={'g':[{'category':'mayor','id':'a','number':1,'name':'甲'},{'category':'mayor','id':'b','number':2,'name':'乙'}]}
  body={'updated':'2026-11-28T16:05:00+08:00','races':[{'key':'g','candidates':[{'no':1,'name':'甲','votes':100},{'no':2,'name':'乙','votes':0}]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   out,bad=media.normalize(json.dumps(body),cfg,group,s.stamp,s.number,s.norm)
   self.assertEqual(out['g']['rows'],{'a':100,'b':0})
   self.assertIsNone(out['g']['total'])
   self.assertFalse(out['g']['marks_available'])
   body['races'][0]['candidates'][0]['name']='丙'
   self.assertEqual(media.normalize(json.dumps(body),cfg,group,s.stamp,s.number,s.norm),({},1))
   body['updated']='2026-11-28T15:59:00+08:00'
   with self.assertRaises(ValueError):media.normalize(json.dumps(body),cfg,group,s.stamp,s.number,s.norm)
 def test_media_domain_and_hints(self):
  import media
  self.assertTrue(media.allowed('udn','https://udn.com/vote2026/open'))
  self.assertFalse(media.allowed('udn','https://udn.com.example.org/api/votes'))
  self.assertFalse(media.allowed('udn','https://udn.com@evil.example/api/votes'))
  self.assertEqual(media.hints('udn','https://udn.com/vote2026/open','<a href="/api/results.json">data</a><a href="https://evil.example/api/data">x</a>'),['https://udn.com/api/results.json'])
 def test_public_discovery_script(self):
  import media
  page='<script src="/assets/app.js"></script>'
  with patch.object(media,'get',side_effect=[page,'const endpoint="/api/election/results.json";']):
   r=media.inspect_public('udn')
   self.assertIn('https://udn.com/api/election/results.json',r['candidate_links'])
   self.assertEqual(r['script_count'],1)
 def test_kaivote_reject_prior_and_replay(self):
  self.assertEqual(s.kaivote_parse({'schema':2,'stage':'prior','generatedAt':None}),({},{}))
  with self.assertRaises(ValueError):s.kaivote_parse({'schema':2,'stage':'replay','generatedAt':'2026-11-28T16:05:00+08:00'})
 def test_all_county_mayor_town_payload(self):
  result=s.mayor_town_latest('all','cec')
  self.assertEqual(result['configured'],len(s.MAYOR_TOWNS))
  self.assertEqual(result['county'],'all')
  for key in list(s.MAYOR_TOWNS)[:2]:
   g=s.MAYOR_TOWNS[key][0]
   p={'as_of':'2026-11-28T16:05:00+08:00','sent':1,'total':2,'rows':{g['id']:123}}
   s.save('udn',key,p)
   item=s.mayor_town_latest('all','udn')['data'][g['mapId']]
   self.assertEqual(item['parent_district'],g['parentDistrict'])
   self.assertEqual(item['rows'],p['rows'])
   self.assertEqual(item,s.mayor_town_latest(g['parentDistrict'].split(':')[1],'udn')['data'][g['mapId']])
 def test_kaivote_full_roster_and_source_isolation(self):
  key='mayor:63000';g=s.GROUP[key]
  candidates=[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]
  doc={'schema':2,'stage':'count','generatedAt':'2026-11-28T16:05:00+08:00','mayors':{'63000':{'sent':1,'total':2,'candidates':candidates}}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad=s.kaivote_parse(doc)
   self.assertEqual(set(rows[key]['rows']),{r['id'] for r in g})
   self.assertEqual(rows[key]['provenance'],'cec_republished')
   candidates[0]['name']='错名'
   self.assertNotIn(key,s.kaivote_parse(doc)[0])
  town='mayor-town:63000:010'
  s.save('kaivote',town,{'as_of':'2026-11-28T16:05:00+08:00','sent':1,'total':2,'rows':{'a':42}})
  self.assertEqual(s.mayor_town_latest('63000','kaivote')['data']['township:63000:63000010']['rows'],{'a':42})
  self.assertNotEqual(s.mayor_town_latest('63000')['data'].get('township:63000:63000010',{}).get('rows'),{'a':42})
 def test_cec_2026_minute_precision(self):
  g=[{'number':1,'name':'甲','id':'a','category':'mayor','cityDisplay':'屏东县'}]
  page='<b>屏東縣 縣長選舉 候選人得票數</b><p>已送投票所數/總投票所數: 1/740</p><table><tr><th>號次</th><th>姓名</th><th>性別</th><th>得票數</th><th>得票率%</th><th>推薦之政黨</th></tr><tr><td>1</td><td>甲</td><td>男</td><td>123</td><td>100.00</td><td>無黨籍</td></tr></table><p>資料更新時間: 11/28 16:04 (每分鐘更新)</p>'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   result=s.cec_parse(page,g)
   self.assertEqual(result['as_of'],'2026-11-28T16:04:00+08:00')
   self.assertEqual(result['rows'],{'a':123})
   with self.assertRaises(ValueError):s.cec_parse(page.replace('1/740','0/740'),g)
 def test_pts_feed(self):
  g=s.MAYORS['mayor:63000']
  doc={'record_time':'2026-11-28T16:05:00+08:00','counties':[{'county':'63000','tbox_rcv':1,'tbox_tot':2,'candidates':[{'cand_no':r['number'],'tks':123} for r in g]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(set(s.pts_parse(doc)[0]['mayor:63000']['rows']),{r['id'] for r in g})
   doc['counties'][0]['candidates'].pop()
   self.assertFalse(s.pts_parse(doc)[0])
   doc['record_time']='2026-11-18T16:05:00+08:00'
   with self.assertRaises(ValueError):s.pts_parse(doc)
 def test_kaivote_current_nested_stations_and_reject_old(self):
  g=s.MAYORS['mayor:63000']
  row={'title':'臺北市 直轄市長選舉 候選人得票數','updatedAt':'2026-11-28T16:05:00+08:00','stations':{'reported':1,'total':2},'candidates':[{'no':r['number'],'name':r.get('nameOriginal',r['name']),'votes':123} for r in g]}
  doc={'schema':2,'stage':'prior','generatedAt':'2026-11-28T16:05:00+08:00','voteDate':'2026-11-28','mayors':{'63000':row}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.kaivote_parse(doc)[0]['mayor:63000']['sent'],1)
   row['updatedAt']='2026-09-14T16:05:00+08:00'
   self.assertFalse(s.kaivote_parse(doc)[0])
 def test_ebc_and_ltn_live_mayor(self):
  g=s.MAYORS['mayor:63000']
  e={'update':'11/28 16:05:39','data':[{'city':[{'city_name':'台北市','candidate':[{'can_id':str(r['number']).zfill(2),'name':r.get('nameOriginal',r['name']),'count':'123'} for r in g]}]}]}
  l={'data':{'2':[{'Number':r['number'],'Name':r.get('nameOriginal',r['name']),'tvNum':123,'tvTime':'1128160539'} for r in g]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(len(s.ebc_parse(e)[0]['mayor:63000']['rows']),len(g))
   self.assertEqual(len(s.ltn_parse(l,'setn')[0]['mayor:63000']['rows']),len(g))
   e['data'][0]['city'][0]['candidate'].pop()
   self.assertFalse(s.ebc_parse(e)[0])
 def test_udn_roster_and_empty_station(self):
  g=s.MAYORS['mayor:63000']
  doc={'tpc':{'city':'台北市','station':{'active':1,'total':2},'candidate':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'count':123} for r in g]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,_=s.udn_parse(doc,'2026-11-28T16:05:00+08:00')
   self.assertEqual(rows['mayor:63000']['time_basis'],'observed')
   doc['tpc']['station']['active']=0
   self.assertFalse(s.udn_parse(doc,'2026-11-28T16:05:00+08:00')[0])
 def test_voco_mixed_source_and_council(self):
  g=s.MAYORS['mayor:63000']
  doc={'part':'mayors','stage':'live','stale':False,'updatedAt':'2026-11-28T08:05:00Z','counties':{'63000':{'s':{'reported':0,'total':0},'c':{str(r['number']):123 for r in g}}},'names':{'63000':{str(r['number']):r.get('nameOriginal',r['name']) for r in g}},'src':{'63000':'TVBS'}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,_=s.voco_parse(doc,'mayors')
   self.assertEqual(rows['mayor:63000']['upstream'],'TVBS')
   self.assertIsNone(rows['mayor:63000']['sent'])
   doc['stale']=True
   with self.assertRaises(ValueError):s.voco_parse(doc,'mayors')
 def test_udn_town_votes_not_county_station_progress(self):
  key=next(k for k in s.MAYOR_TOWNS if k.startswith('mayor-town:63000:'))
  g=s.MAYOR_TOWNS[key]
  doc={'city':'台北市','station':{'active':1,'total':1790},'area_list':[{'district':key.split(':')[-1],'desc':g[0]['townOriginal'],'candidates':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':10} for r in g]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows=s.udn_town_parse(doc,'tpc','2026-11-28T16:05:00+08:00')
   self.assertIn(key,rows)
   self.assertIsNone(rows[key]['total'])
   doc['area_list'][0]['desc']='错误地名'
   self.assertFalse(s.udn_town_parse(doc,'tpc','2026-11-28T16:05:00+08:00'))
 def test_udn_city_detail_and_same_source(self):
  g=s.MAYORS['mayor:63000']
  race={'city':'台北市','station':{'active':1,'total':2},'candidate':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'list':[{'source':'CEC','votes':100},{'source':'UDN','votes':200}]} for r in g]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   t='2026-11-28T16:05:00+08:00'
   rows,_=s.udn_city_parse(race,'tpc',t)
   self.assertEqual(set(rows['mayor:63000']['rows'].values()),{200})
   self.assertIsNone(rows['mayor:63000']['sent'])
   race['candidate'][0]['list'].pop()
   rows,_=s.udn_city_parse({'tpc':race},'tpc',t)
   self.assertEqual(set(rows['mayor:63000']['rows'].values()),{100})
   self.assertEqual(rows['mayor:63000']['provenance'],'cec_republished')
   race['candidate'].pop()
   self.assertFalse(s.udn_city_parse(race,'tpc',t)[0])
   with self.assertRaises(ValueError):s.udn_city_parse({'ntpc':race},'tpc',t)
 def test_candidate_typography_only(self):
  g=[{'number':1,'name':'曾國大 Masaw · Moto','id':'a'},{'number':2,'name':'黃茹君 Haking Yumaʼ','id':'b'}]
  rows=[{'no':1,'name':'曾國大 Masaw･Moto','votes':123},{'no':2,'name':'黄茹君 Haking Yuma’','votes':45}]
  self.assertEqual(s.media_mayor_rows(g,rows,'no','name','votes'),{'a':123,'b':45})
  rows[0]['name']='曾國太 Masaw･Moto'
  with self.assertRaises(ValueError):s.media_mayor_rows(g,rows,'no','name','votes')
 def test_snapshot_retains_provenance_change(self):
  p={'as_of':'2026-11-28T16:05:00+08:00','sent':None,'total':None,'rows':{'a':100},'marks':{},'provenance':'mixed','upstream':'TVBS'}
  s.save('voco','test-upstream',p)
  s.save('voco','test-upstream',{**p,'as_of':'2026-11-28T16:06:00+08:00','upstream':'EBC'})
  with s.connect() as db:
   self.assertEqual(db.execute("SELECT COUNT(*) FROM snapshots WHERE district='test-upstream'").fetchone()[0],2)
 def test_newtalk_verified_current_snapshot(self):
  g=s.MAYORS['mayor:63000']
  c={'areaCode':'63000','areaName':'台北市','contestCode':'mayor-63000','contestStatus':'running','health':'healthy','isStale':False,'snapshotId':123,'sourceUpdatedAt':'2026-11-28T16:05:00+08:00','summary':{'candidateCount':len(g)},'options':[{'optionType':'candidate','ballotNumber':r['number'],'candidateName':r.get('nameOriginal',r['name']),'votes':100} for r in g]}
  doc={'status':True,'result':{'meta':{'eventCode':'2026-local','eventStatus':'running'},'cities':[c]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,_=s.newtalk_parse(doc)
   self.assertEqual(rows['mayor:63000']['provenance'],'cec_republished')
   self.assertEqual(len(rows['mayor:63000']['rows']),len(g))
   c['isStale']=True
   self.assertFalse(s.newtalk_parse(doc)[0])
   c['isStale']=False;c['options'].pop()
   self.assertFalse(s.newtalk_parse(doc)[0])
   doc['result']['meta']['eventStatus']='default'
   with self.assertRaises(ValueError):s.newtalk_parse(doc)
 def test_udn_complete_town_sum_requires_every_area_and_candidate(self):
  parent=s.MAYORS['mayor:63000']
  expected=[(k,g) for k,g in s.MAYOR_TOWNS.items() if g[0]['parentDistrict']=='mayor:63000']
  self.assertTrue(expected)
  areas=[{'district':k.split(':')[-1],'desc':g[0]['townOriginal'],'candidates':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':10 if i==0 else 0} for r in g]} for i,(k,g) in enumerate(expected)]
  doc={'city':'台北市','area_list':areas}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   key,p=s.udn_complete_town_sum(doc,'tpc','2026-11-28T16:05:00+08:00')
   self.assertEqual(key,'mayor:63000')
   self.assertEqual(p['rows'],{r['id']:10 for r in parent})
   self.assertEqual(p['aggregation'],'complete_same_response_townships')
   self.assertIsNone(p['sent'])
   with self.assertRaises(ValueError):s.udn_complete_town_sum({**doc,'area_list':areas[:-1]},'tpc','2026-11-28T16:05:00+08:00')
   areas[0]['candidates'].pop()
   with self.assertRaises(ValueError):s.udn_complete_town_sum(doc,'tpc','2026-11-28T16:05:00+08:00')
 def test_cna_integral_gviz_cells_only(self):
  g=s.MAYORS['mayor:63000']
  doc={'status':'ok','table':{'cols':[{'label':v} for v in ['號次','姓名','政黨','得票數']],'rows':[{'c':[{'v':float(r['number'])},{'v':r.get('nameOriginal',r['name'])},{'v':'黨'},{'v':100.0}]} for r in g]}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   def raw():return 'google.visualization.Query.setResponse('+json.dumps(doc,ensure_ascii=False)+');'
   _,p=s.cna_parse(raw(),'63000','2026-11-28T16:05:00+08:00')
   self.assertEqual(set(p['rows'].values()),{100})
   doc['table']['rows'][0]['c'][3]['v']=100.5
   with self.assertRaises(ValueError):s.cna_parse(raw(),'63000','2026-11-28T16:05:00+08:00')
 def test_ltn_partial_separate_no_missing_zero(self):
  g=s.MAYORS['mayor:63000']
  c=[{'Number':r['number'],'Name':r.get('nameOriginal',r['name']),'tvNum':100 if i==0 else None,'tvTime':'1128160500'} for i,r in enumerate(g)]
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   p=s.ltn_partial_rows(c,g,'tvNum','2026-11-28T16:05:00+08:00','tvTime')
   self.assertEqual(p['rows'],{g[0]['id']:100})
   self.assertTrue(p['partial'])
   self.assertTrue(s.save_partial('tvbs','mayor:63000',p))
   with s.connect() as db:
    self.assertIsNotNone(db.execute("SELECT payload FROM partial_tallies WHERE source='tvbs' AND district='mayor:63000'").fetchone())
   c[0]['Name']='錯誤姓名'
   with self.assertRaises(ValueError):s.ltn_partial_rows(c,g,'tvNum','2026-11-28T16:05:00+08:00','tvTime')
 def test_cec_typography_mismatch_guard(self):
  g=[{'number':1,'name':'黃茹君 Haking Yumaʼ','id':'a'}]
  body='<table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr><tr><td>1</td><td>黄茹君 Haking Yuma’</td><td>100</td></tr></table>已送投票所數/總投票所數: 1/2 資料更新時間: 11/28 16:05'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(s.cec_parse(body,g)['rows'],{'a':100})
   with self.assertRaises(ValueError):s.cec_parse(body.replace('茹君','茹軍'),g)
 def test_cec_changhua_verified_name_difference(self):
  group=s.GROUP['council:10007:08']
  row=next(r for r in group if r['number']==9)
  self.assertEqual(row.get('nameOriginal',row['name']),'洪建興')
  self.assertTrue(s.cec_name_match(row,'洪健興'))
  self.assertFalse(s.cec_name_match({**row,'districtId':'council:10007:07'},'洪健興'))
  self.assertFalse(s.cec_name_match({**row,'number':8},'洪健興'))
  self.assertFalse(s.cec_name_match(row,'洪建新'))
  body='<table><tr><th>號次</th><th>姓名</th><th>得票數</th></tr>'+''.join(f"<tr><td>{r['number']}</td><td>{'洪健興' if r['number']==9 else r.get('nameOriginal',r['name'])}</td><td>100</td></tr>" for r in group)+'</table>已送投票所數/總投票所數: 1/109 資料更新時間: 11/28 16:05'
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertEqual(len(s.cec_parse(body,group)['rows']),len(group))
   with self.assertRaises(ValueError):s.cec_parse(body.replace('洪健興','洪建新'),group)
 def test_cti_live_state_complete_roster(self):
  g=s.MAYORS['mayor:63000']
  race={'raceId':'mayor-63000','county':{'code':'63000','name':'臺北市'},'reported':True,'progress':{'counted':100*len(g)},'candidates':[{'no':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]}
  live={'settings':{'mode':'live','phase':'counting','updatedAt':'2026-11-28T16:05:00+08:00'},'mayors':{'counties':[race]}}
  # Encode a minimal Nuxt reference table; numeric values are references too.
  a=[['ShallowReactive',1],{}]
  def encode(v):
   i=len(a);a.append(None)
   a[i]={k:encode(w) for k,w in v.items()} if isinstance(v,dict) else [encode(w) for w in v] if isinstance(v,list) else v
   return i
  a[1]['state']=encode({'$slive':live})
  raw='<script id="__NUXT_DATA__" type="application/json">'+json.dumps(a)+'</script>'
  self.assertEqual(s.cti_state(raw),live)
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad,_=s.cti_parse_state(s.cti_state(raw),'mayor')
   self.assertEqual(rows['mayor:63000']['rows'],{r['id']:100 for r in g})
   self.assertFalse(bad)
   race['candidates'][0]['votes']=None
   self.assertFalse(s.cti_parse_state(live,'mayor')[0])
   live['settings']['mode']='demo'
   with self.assertRaises(ValueError):s.cti_parse_state(live,'mayor')
 def test_udn_rotation_all_counties(self):
  codes=list(s.UDN_CODES);cursor=0;seen=set()
  for _ in range(3):
   batch,cursor=s.udn_batch_codes(codes,cursor)
   self.assertEqual(len(batch),8)
   self.assertEqual(len(set(batch)),8)
   seen.update(batch)
  self.assertEqual(seen,set(codes))
  self.assertEqual(cursor,24)
 def test_pts_council_complete_roster(self):
  key='council:63000:01';g=s.GROUP[key]
  district={'district':'01','tbox_rcv':1,'tbox_tot':2,'candidates':[{'cand_no':r['number'],'cand_name':r.get('nameOriginal',r['name']),'tks':100} for r in g]}
  doc={'record_time':'2026-11-28T16:05:00+08:00','counties':[{'county':'63000','districts':[district]}]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad=s.pts_council_parse(doc)
   self.assertEqual(rows[key]['rows'],{r['id']:100 for r in g})
   self.assertFalse(bad)
   district['candidates'].pop()
   self.assertFalse(s.pts_council_parse(doc)[0])
 def test_kaivote_dual_name_and_wrong_identity(self):
  key='council:63000:08';g=s.GROUP[key]
  candidates=[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]
  row=next(c for c in candidates if 'Haisul' in c['name'])
  row['name']='孔垂崢'
  doc={'schema':2,'stage':'count','generatedAt':'2026-11-28T16:05:00+08:00','council':{'63000':{'08':{'sent':1,'total':2,'candidates':candidates}}}}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   self.assertIn(key,s.kaivote_parse(doc)[0])
   row['name']='孔垂'
   self.assertNotIn(key,s.kaivote_parse(doc)[0])
 def test_udn_council_dual_name_alias_strict(self):
  g=[{'number':1,'name':'孔垂崢','nameOriginal':'孔垂崢 Haisul Islituan','id':'a'},{'number':2,'name':'林家豪','id':'b'}]
  rows=[{'number':1,'name':'孔垂崢','votes':100},{'number':2,'name':'林家豪','votes':50}]
  self.assertEqual(s.media_mayor_rows(g,rows,'number','name','votes',name_match=s.udn_council_name_match),{'a':100,'b':50})
  with self.assertRaises(ValueError):s.media_mayor_rows(g,rows,'number','name','votes')
  with self.assertRaises(ValueError):s.media_mayor_rows(g,[{**rows[0],'name':'孔垂'} ,rows[1]],'number','name','votes',name_match=s.udn_council_name_match)
  with self.assertRaises(ValueError):s.media_mayor_rows(g,[{**rows[0],'number':2},rows[1]],'number','name','votes',name_match=s.udn_council_name_match)
  self.assertFalse(s.udn_council_name_match(g+[{'number':3,'name':'孔垂崢','id':'c'}],g[0],'孔垂崢'))
  self.assertTrue(s.udn_council_name_match([{'number':4,'name':'戴瑋姗'}],{'number':4,'name':'戴瑋姗'},'戴瑋姍'))
 def test_udn_council_verified_roster(self):
  key='council:63000:01';g=s.GROUP[key]
  area={'code':'tpc01','station':{'active':1,'total':2},'candidates':[{'number':r['number'],'name':r.get('nameOriginal',r['name']),'votes':100} for r in g]}
  doc={'city':'台北市','area_list':[area]}
  with patch.object(s,'now',return_value=datetime.datetime(2026,11,28,16,6,tzinfo=s.TZ)):
   rows,bad=s.udn_council_parse(doc,'tpc','2026-11-28T16:05:00+08:00')
   self.assertEqual(rows[key]['rows'],{r['id']:100 for r in g})
   self.assertFalse(bad)
   self.assertEqual(rows[key]['sent'],1)
   area['candidates'].pop()
   self.assertFalse(s.udn_council_parse(doc,'tpc','2026-11-28T16:05:00+08:00')[0])
 def test_media_declarations_explicit_only(self):
  g=[{'number':1,'id':'a'},{'number':2,'id':'b'}]
  self.assertEqual(s.explicit_media_calls(g,[{'no':1,'status':'elected','sourceMark':'V','declarationSource':'self'},{'no':2,'status':'leading'}],'no','cti'),{'a':'◎'})
  self.assertEqual(s.explicit_media_calls(g,[{'number':1,'stamp_elected':True},{'number':2,'stamp_own':True}],'number','udn'),{'a':'◎'})
  self.assertEqual(s.explicit_media_calls(g,[{'no':1,'status':'elected'}],'no','cti'),{})
 def test_cna_calls_only_explicit_complete_county_sections(self):
  target='mayor:09020';g=s.MAYORS[target];r=g[0]
  def body():
   return '<h1>2026/11/28 九合一</h1>'+''.join('<h2>'+a[0].get('cityOriginal',a[0]['cityDisplay'])+'</h2>' + ('<p>'+r.get('nameOriginal',r['name'])+'</p><p>自行宣布當選（國民黨）</p>' if key==target else '<p>開票中</p>') for key,a in s.MAYORS.items())
  self.assertEqual(s.cna_call_parse(body()),{target:r['id']})
  self.assertEqual(s.cna_call_parse(body().replace('自行宣布當選','暫時領先')),{})
  with self.assertRaises(ValueError):s.cna_call_parse('<h1>2026/11/28 九合一</h1><h2>金門縣</h2>')
if __name__=='__main__':unittest.main()
