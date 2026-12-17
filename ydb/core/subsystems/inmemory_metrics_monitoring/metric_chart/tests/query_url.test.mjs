import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {runInNewContext} from 'node:vm';
import {formatQuery, parseQuery} from '../client.js';

// Exercise the actual Apply, URL writer and URL reader with stand-ins for the editors and network.
const viewer=readFileSync(new URL('../../viewer.cpp',import.meta.url),'utf8');
function section(start,stop){
 const a=viewer.indexOf(start),b=viewer.indexOf(stop,a);
 assert.ok(a>=0&&b>a);
 return viewer.slice(a,b);
}
const apply=section(' function applyQueries()', ' function showMetadata(');
const restore=section(" try{\n  const sources=params.has('queries')", '\n\n})();');

function applyAndReopen(sources){
 let saved;
 const controls={status:{},separate:{checked:false},columns:{value:'2'}};
 const $=id=>controls[id];
 const shared={URL,$,formatQuery,parseQuery,appliedQueries:[],fixed:null,field:'harmonizer.budget'};
 const location={href:'http://localhost/actors/metrics?query=old'};
 runInNewContext(apply+'\napplyQueries();',{
  ...shared,location,editors:sources.map((source,id)=>({id,read:()=>parseQuery(source)})),
  refresh(){},history:{replaceState(_state,_title,url){saved=url;}},
 });
 assert.ok(saved,controls.status.textContent);
 assert.equal(saved.searchParams.has('query'),false);
 const editors=[];
 const reopened=runInNewContext(restore+'\nappliedQueries;',{
  ...shared,params:saved.searchParams,editors,refresh(){},addEditor(query){editors.push({...query,id:editors.length});},
 });
 assert.equal(controls.status.textContent,undefined);
 return JSON.parse(JSON.stringify(reopened)).map(({id,...query})=>query);
}

const longSource=(extra=0)=>'harmonizer.budget{'+Array.from({length:8},(_,i)=>
 `l${i}!="${'x'.repeat(244+(i===0?Math.min(extra,12):i===1?Math.max(extra-12,0):0))}"`).join(',')+'}';

test('Apply and reopen preserve the 2026-character query and its neighbours',()=>{
 const long=longSource();
 assert.equal(long.length,2026);
 const sources=['cpu',long,'memory{node=="42"}'];
 assert.deepEqual(applyAndReopen(sources),sources.map(parseQuery));
});

test('the largest accepted query round-trips without raising the parser limit',()=>{
 const max=longSource(22);
 assert.equal(max.length,2048);
 assert.equal(longSource(23).length,2049);
 assert.throws(()=>parseQuery(longSource(23)),/2048/);
 assert.deepEqual(applyAndReopen([max]),[parseQuery(max)]);
});

test('compact URLs keep quoted labels and escapes',()=>{
 const prefix='m{'+JSON.stringify('label with " quote')+'=='+JSON.stringify('line\n\t\\end')+',';
 const make=extra=>prefix+Array.from({length:8},(_,i)=>`k${i}="${'x'.repeat(240+Math.min(16,Math.max(0,extra-16*i)))}"`).join(',')+'}';
 const source=make(2048-make(0).length);
 assert.equal(source.length,2048);
 assert.deepEqual(applyAndReopen([source]),[parseQuery(source)]);
});

test('an accepted boundary string keeps a literal unpaired code unit through URL JSON',()=>{
 const source=longSource(22).replace('x','\ud800');
 assert.equal(source.length,2048);
 assert.deepEqual(applyAndReopen([source]),[parseQuery(source)]);
});

test('short formatted queries remain unchanged',()=>{
 assert.equal(formatQuery(parseQuery('cpu{pool="Batch",node=="42"}')),'cpu{"pool"="Batch", "node"=="42"}');
});
