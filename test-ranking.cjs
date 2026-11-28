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
const groups={a:[{id:'1',party:'A'},{id:'2',party:'A'},{id:'3',party:'B'}],b:[{id:'4',party:'A'}]},selected={data:{a:{rows:{'1':60,'2':20,'3':20}},b:{rows:{'4':0}}}},cec={data:{a:{rows:{'1':40,'2':30,'3':30},marks:{'2':'◎'}}}},leading=g=>g==='a'?['1','3']:[],marked=(s,g,r)=>s.data[g]?.marks?.[r.id]==='◎';
const list=(keys,p,basis)=>collectPartyWinners(keys,p,basis,selected,cec,groups,leading,marked);
assert.deepEqual(list(['a','b'],'A','leading').map(x=>[x.r.id,x.pct,x.official]),[['1',60,false]]);
assert.deepEqual(list(['a','b'],'A','official').map(x=>[x.r.id,x.pct,x.official]),[['2',30,true]]);
assert.deepEqual(list(['b'],'A','leading'),[]);
assert.deepEqual(list(['a'],'B','official'),[]);
console.log('4 party winner list cases passed');
