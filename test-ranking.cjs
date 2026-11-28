// 运行：node test-ranking.cjs
const fs=require('node:fs');const assert=require('node:assert/strict');
const html=fs.readFileSync(__dirname+'/index.html','utf8');
const source=html.match(/const rankCandidates=([^\n]+);\nfunction candidates/)[1];
const rankCandidates=new Function('return ('+source+')')();
const rows=[{"id":"a","number":1},{"id":"c","number":3},{"id":"b","number":2}];
for(const [name,votes,expected] of [["未开票",{},["a","b","c"]],["开票降序",{"a":2,"b":8,"c":5},["b","c","a"]],["票数逆转",{"a":19,"b":8,"c":5},["a","b","c"]],["相同票数",{"a":10,"b":10,"c":12},["c","a","b"]],["缺失与零票",{"b":0,"c":2},["c","b","a"]],["无效票数",{"a":-1,"b":0,"c":2},["c","b","a"]]])assert.deepEqual(rankCandidates(rows,votes).map(x=>x.id),expected,name);
assert.equal(rows.map(x=>x.id).join(','),'a,c,b');
console.log('6 ranking cases passed');
