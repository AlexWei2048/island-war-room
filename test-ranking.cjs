// 运行：node test-ranking.cjs
const fs=require('node:fs');const assert=require('node:assert/strict');
const html=fs.readFileSync(__dirname+'/index.html','utf8');
const source=html.match(/const rankCandidates=([^\n]+);\nfunction candidates/)[1];
const rankCandidates=new Function('return ('+source+')')();
const rows=[{"id":"a","number":1},{"id":"c","number":3},{"id":"b","number":2}];
for(const [name,votes,expected] of [["未开票",{},["a","b","c"]],["开票降序",{"a":2,"b":8,"c":5},["b","c","a"]],["票数逆转",{"a":19,"b":8,"c":5},["a","b","c"]],["相同票数",{"a":10,"b":10,"c":12},["c","a","b"]],["缺失与零票",{"b":0,"c":2},["c","b","a"]],["无效票数",{"a":-1,"b":0,"c":2},["c","b","a"]]])assert.deepEqual(rankCandidates(rows,votes).map(x=>x.id),expected,name);
assert.equal(rows.map(x=>x.id).join(','),'a,c,b');
console.log('6 ranking cases passed');

const collectPartyWinners=new Function(html.match(/function collectPartyWinners[\s\S]*?\n}\nlet partyWinnersSelection/)[0].replace(/\nlet partyWinnersSelection$/,'')+';return collectPartyWinners')();
const groups={a:[{id:'1',party:'A',category:'council',seats:2},{id:'2',party:'A',category:'council',seats:2},{id:'3',party:'B',category:'council',seats:2}],b:[{id:'4',party:'A',category:'mayor',seats:1}],c:[{id:'5',party:'A',category:'mayor',seats:1},{id:'6',party:'B',category:'mayor',seats:1}]},selected={data:{a:{rows:{'1':60,'2':20,'3':20}},b:{rows:{'4':0}},c:{rows:{'5':3,'6':9}}}},cec={data:{a:{total:4,sent:4,marks_available:true,rows:{'1':40,'2':30,'3':30},marks:{'2':'◎','3':'●'}},b:{total:1,sent:1,marks_available:false,rows:{'4':0}},c:{total:4,sent:3,marks_available:true,rows:{'5':3,'6':9},marks:{'6':'◎'}}}},leading=g=>g==='a'?['1','3']:g==='c'?['6']:[],marked=(s,g,r)=>{const d=s.data[g];return d?.sent===d?.total&&['◎','●'].includes(d?.marks?.[r.id])};
const list=(keys,p,basis)=>collectPartyWinners(keys,p,basis,selected,cec,groups,leading,marked);
assert.deepEqual(list(['a','b','c'],'A','all').map(x=>[x.r.id,x.status]),[['1','lost'],['2','official'],['4','pending'],['5','pending']]);
assert.deepEqual(list(['a'],'A','leading').map(x=>[x.r.id,x.pct,x.official]),[['1',60,false]]);
assert.deepEqual(list(['a'],'A','official').map(x=>[x.r.id,x.pct,x.official]),[['2',30,true]]);
assert.deepEqual(list(['a','b','c'],'A','lost').map(x=>[x.r.id,x.pct]),[['1',40]]);
assert.deepEqual(list(['a','b','c'],'A','pending').map(x=>x.r.id),['4','5']);
cec.data.a.marks={'2':'◎'};assert.deepEqual(list(['a'],'A','lost'),[]);
cec.data.a.marks={'2':'◎','3':'●'};delete cec.data.a.rows['1'];assert.deepEqual(list(['a'],'A','lost'),[]);
console.log('7 party candidate list cases passed');

const completedRules=html.slice(html.indexOf('const verifiedElectorate2026='),html.indexOf('let completedMarks='));
const {confirmedOfficialMark,completedCountMarks}=new Function(completedRules+';return {confirmedOfficialMark,completedCountMarks}')();
const officialRows=[{id:'a'},{id:'b'}],winner=officialRows[0],complete={sent:4,total:4,marks_available:true,rows:{a:100,b:20},marks:{a:'◎'}};
for(const [name,d,expected] of [['完成并确认',complete,'◎'],['妇保当选',{...complete,marks:{a:'●'}},'●'],['尚未完成',{...complete,sent:3},''],['无官方标记列',{...complete,marks_available:false},''],['缺候选人票数',{...complete,rows:{a:100}},''],['部分数据',{...complete,partial:true},''],['零投开票所',{...complete,total:0,sent:0},''],['媒体宣布',{...complete,marks:{},media_calls:{a:'◎'}},''],['完成但未标记',{...complete,marks:{}},'']])assert.equal(confirmedOfficialMark(d,officialRows,winner),expected,name);
assert.equal(confirmedOfficialMark(complete,officialRows,officialRows[1]),'');
const tagSource=html.split('\n').find(l=>l.startsWith('const officialTag='));
assert.ok(tagSource.includes('officialMark(state.sources?.cec||{},parent,r)'));
assert.ok(!tagSource.includes('media_calls')&&!tagSource.includes('news_calls')&&!tagSource.includes('officialMark(s,'));
console.log('10 official mark cases and source isolation passed');

const allocSource=html.slice(html.indexOf('const allocateSeats='),html.indexOf('// Locally hosted'));
const allocate=new Function(allocSource+';return allocateSeats')();
const gm={m:[{id:'a',category:'mayor'},{id:'b',category:'mayor'}],solo:[{id:'s',category:'town'}],c:[{id:'c1',category:'council',seats:2,quota:1,gender:'男',number:1},{id:'c2',category:'council',seats:2,quota:1,gender:'男',number:2},{id:'c3',category:'council',seats:2,quota:1,gender:'女',number:3}]};
const snap=(rows,sent=4)=>({sent,total:4,rows,marks_available:false,marks:{}});
const payload={data:{m:snap({a:100,b:20}),solo:snap({s:100}),c:snap({c1:100,c2:90,c3:50})}};
let calc=completedCountMarks(gm,payload,allocate);
assert.deepEqual(calc.m,{a:'◎'});assert.deepEqual(calc.solo,{});assert.deepEqual(calc.c,{c1:'◎',c3:'●'});
payload.data.m.sent=3;assert.equal(completedCountMarks(gm,payload,allocate).m,undefined);
payload.data.m=snap({a:50,b:50});assert.deepEqual(completedCountMarks(gm,payload,allocate).m,{});
payload.data.c.sent=3;assert.equal(completedCountMarks(gm,payload,allocate).c,undefined);
payload.data.c=snap({c1:100,c2:90,c3:50});payload.data.c.marks_available=true;payload.data.c.marks={c2:'◎'};assert.deepEqual(completedCountMarks(gm,payload,allocate).c,{c2:'◎'});
payload.data.solo.marks_available=true;payload.data.solo.marks={s:'◎'};assert.deepEqual(completedCountMarks(gm,payload,allocate).solo,{s:'◎'});
console.log('8 completed count inference cases passed');

const yilanGroups={'council:10002:08':[12033,6775,5025,3920].map((v,i)=>({id:'d'+i,category:'council',seats:4,quota:1,gender:i<2?'男':'女',number:i+1})),'council:10002:11':[{id:'p',category:'council',seats:1,quota:0,gender:'女',number:1}]};
const yilanData={data:{'council:10002:08':{...snap({d0:12033,d1:6775,d2:5025,d3:3920}),sent:47,total:47},'council:10002:11':{...snap({p:1239}),sent:436,total:436}}};
assert.deepEqual(completedCountMarks(yilanGroups,yilanData,allocate),{'council:10002:08':{d0:'◎',d1:'◎',d2:'◎',d3:'◎'},'council:10002:11':{p:'◎'}});
assert.deepEqual(completedCountMarks(yilanGroups,yilanData,allocate,{}),{'council:10002:08':{},'council:10002:11':{}});
yilanData.data['council:10002:11'].rows.p=250;assert.deepEqual(completedCountMarks(yilanGroups,yilanData,allocate)['council:10002:11'],{p:'<'});
yilanData.data['council:10002:11'].rows.p=251;assert.deepEqual(completedCountMarks(yilanGroups,yilanData,allocate)['council:10002:11'],{p:'◎'});
yilanData.data['council:10002:08'].sent=46;assert.equal(completedCountMarks(yilanGroups,yilanData,allocate)['council:10002:08'],undefined);
console.log('5 equal-contest threshold cases passed');

const auditElectorate=JSON.parse(html.split('const verifiedElectorate2026=')[1].split('\n')[0].replace(/;$/,''));
assert.equal(Object.keys(auditElectorate).length,19);
const equalTown={'township:10013:10013080':[{id:'q',category:'town',seats:1,quota:0,number:1,gender:'男'}]};
assert.deepEqual(completedCountMarks(equalTown,{data:{'township:10013:10013080':snap({q:3710})}},allocate),{'township:10013:10013080':{q:'◎'}});
assert.deepEqual(completedCountMarks(equalTown,{data:{'township:10013:10013080':snap({q:3709})}},allocate),{'township:10013:10013080':{q:'<'}});
console.log('3 electorate audit cases passed');
