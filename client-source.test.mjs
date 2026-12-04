import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import {fileURLToPath} from 'node:url';

const dir=path.dirname(fileURLToPath(import.meta.url));
const core=fs.readFileSync(path.join(dir,'queue-core.js'),'utf8').replace(/^export default .*;\s*$/mg,'').replace(/^export /mg,'');
const layout=fs.readFileSync(path.join(dir,'layout-source.js'),'utf8');
const client=fs.readFileSync(path.join(dir,'client-source.js'),'utf8');

/** Boots the client half against a host stub. `retain` reproduces the real contract:
 *  it throws synchronously for a session the host does not know. */
function boot({jobs,known=[],listPhase='ready',retainThrows=true,binding,reentrant=false}={}){
 const store=new Map([['dsh.html-annotation.queue.v1',JSON.stringify({version:1,jobs,sessions:{}})]].map(([k,v])=>[k,v]));
 const logs=[],effectCleanups=[];let listListener,retainCalls=0;
 const localStorage={getItem:k=>store.get(k)??null,setItem:(k,v)=>store.set(k,String(v)),removeItem:k=>store.delete(k)};
 const ctx={
  sessions:{
   list:{subscribe:fn=>{listListener=fn;return()=>{}},getSnapshot:()=>({phase:listPhase,byId:Object.fromEntries(known.map(id=>[id,{id}]))})},
   retain:(sid)=>{retainCalls++;if(reentrant){if(retainCalls>5)throw Error('recursive retain');listListener?.()}if(retainThrows&&!known.includes(sid))throw Error('sessions.retain: unknown session '+sid);return {ready:Promise.resolve(binding||{session:{subscribe:()=>()=>{},getSnapshot:()=>({openState:'open',running:false}),prompt:async()=>({ok:true}),projections:{faceOf:()=>({getSnapshot:()=>({}),subscribe:()=>()=>{}})}},eventSource:{getSnapshot:()=>({entries:[]}),subscribe:()=>()=>{}}}),release(){}}}},
  effect:fn=>{effectCleanups.push(fn())},
  slots:{inject:()=>{},register:()=>({})},
  layout:{panels:{setRightbar:()=>{}}},
  logger:{info:()=>{}},
 };
 const React={createElement:()=>({}),useState:v=>[typeof v==='function'?v():v,()=>{}],useEffect:()=>{},useRef:()=>({}),useMemo:(f)=>f()};
 const sandbox={window:{addEventListener(){},removeEventListener(){},__ModuleLoader__:{}},document:{head:{appendChild(){}},createElement:()=>({dataset:{},style:{}}),body:{},querySelector:()=>null,querySelectorAll:()=>[],documentElement:{toggleAttribute(){},removeAttribute(){}}},localStorage,navigator:{locks:{request:async(name,fn)=>fn()}},crypto:{randomUUID:()=>'0000'},React,require:n=>n==='react'?React:undefined,console:{error:(...args)=>logs.push(args.map(String).join(' ')),log(){}},setTimeout:(fn)=>0,clearTimeout(){},MutationObserver:class{observe(){}disconnect(){}},queueMicrotask:fn=>fn(),exports:{},innerWidth:1200};
 const script=core+'\n'+layout+'\n'+client;
 sandbox.window.localStorage=localStorage;
 vm.runInNewContext(script,sandbox,{filename:'client-source.js'});
 sandbox.exports.apply(ctx);
 return {retainCalls:()=>retainCalls,exports:sandbox.exports,ctx,store,logs,sandbox,cleanup:()=>effectCleanups.reverse().forEach(f=>f?.()),state:()=>JSON.parse(store.get('dsh.html-annotation.queue.v1'))};
}

const job=(sessionId,status='queued')=>({id:'job-'+sessionId+'-'+status,requestId:'req-'+sessionId,sessionId,path:'a.html',prompt:'p',label:'l',status,createdAt:1,attempts:0,admitted:false});

test('plugin activation survives a host retain throw for an unknown session',()=>{
 const env=boot({jobs:[job('session-deleted')],listPhase:'pending'});
 assert.equal(typeof env.exports.apply,'function');
 assert.equal(env.logs.filter(m=>/unknown session/.test(m)).length,1);
 assert.equal(env.state().jobs[0].status,'queued','orphan policy is decided only after the catalog is ready');
});

test('unknown session with a ready catalog fails the stale job instead of retrying forever',async()=>{
 const env=boot({jobs:[job('session-deleted')]});
 for(let i=0;i<10;i++)await new Promise(r=>setTimeout(r,0));
 const state=env.state();
 assert.equal(state.jobs[0].status,'failed');
 assert.match(state.jobs[0].error,/原会话已不存在/);
});

test('a session missing only because the catalog is still loading is retried, not failed',async()=>{
 const env=boot({jobs:[job('session-pending')],listPhase:'pending'});await new Promise(r=>setImmediate(r));
 assert.equal(env.state().jobs[0].status,'queued','a pending catalog must not be mistaken for a deleted session');
});

test('known sessions still bind and a broken binding does not escape activation',async()=>{
 const env=boot({jobs:[job('session-known')],known:['session-known']});
 for(let i=0;i<10;i++)await new Promise(r=>setTimeout(r,0));
 assert.notEqual(env.state().jobs[0].status,'failed');
 assert.equal(env.logs.some(m=>/start:/.test(m)),false);
});

const tick=()=>new Promise(r=>setTimeout(r,0));
function liveBinding(initial=[]){
 const listeners=new Set(),sent=[];let entries=initial,olderCalls=0,older=[];
 const notify=()=>listeners.forEach(f=>f());const subscribe=f=>{listeners.add(f);return()=>listeners.delete(f)};
 const b={session:{subscribe,getSnapshot:()=>({openState:'open',running:false}),prompt:async(content,mode,signal,rpcId)=>{sent.push(rpcId);return {ok:true}},loadOlder:async()=>{olderCalls++;entries=[...older,...entries];older=[];notify()},projections:{faceOf:()=>({subscribe,getSnapshot:()=>({})})}},eventSource:{subscribe,getSnapshot:()=>({entries,hasMore:older.length>0})}};
 return {b,sent,get olderCalls(){return olderCalls},setOlder:e=>{older=e},append:e=>{entries.push(...e);notify()}};
}
const event=(seq,type,data)=>({type:'event',event:{seq,type,data}});
test('adapter submits two tasks in FIFO order only after matching completion',async()=>{
 const live=liveBinding();const a=job('s'),b={...job('s'),id:'job2',requestId:'req2'};
 const env=boot({jobs:[a,b],known:['s'],binding:live.b});await tick();await tick();
 assert.deepEqual(live.sent,['req-s']);
 live.append([event(1,'turn/start',{turn:1}),event(2,'user/message',{source:{rpcId:'req-s'}})]);await tick();
 assert.equal(live.sent.length,1);
 live.append([event(3,'turn/end',{turn:1,reason:{kind:'completed'}})]);await tick();await tick();
 assert.deepEqual(live.sent,['req-s','req2']);env.cleanup();
});
test('restored head loads older admission evidence before dispatching the next task',async()=>{
 const live=liveBinding([event(20,'turn/end',{turn:5,reason:{kind:'completed'}})]);
 live.setOlder([event(10,'turn/start',{turn:5}),event(11,'user/message',{source:{rpcId:'req-s'}})]);
 const a={...job('s','running'),admitted:true,attempts:1,turn:5},b={...job('s'),id:'job2',requestId:'req2'};
 const env=boot({jobs:[a,b],known:['s'],binding:live.b});await tick();await tick();
 assert.equal(live.olderCalls,1);assert.deepEqual(live.sent,['req2']);assert.equal(env.state().jobs[0].status,'done');env.cleanup();
});
test('completed evidence clears only the automatic pause belonging to that job',async()=>{
 const live=liveBinding([event(1,'turn/start',{turn:1}),event(2,'user/message',{source:{rpcId:'req-s'}}),event(3,'turn/end',{turn:1,reason:{kind:'completed'}})]);
 const a={...job('s','admitting'),attempts:1},b={...job('s'),id:'job2',requestId:'req2'};
 const env=boot({jobs:[a,b],known:['s'],binding:live.b});await tick();await tick();
 assert.equal(env.state().sessions.s.paused,false);assert.deepEqual(live.sent,['req2']);env.cleanup();
});
test('disposing while a session is still unbindable clears pending retry state without throwing',()=>{
 const env=boot({jobs:[job('session-gone')],listPhase:'pending'});
 assert.doesNotThrow(()=>env.cleanup());
});

 test("retain catalog notification does not recursively retain the same session",async()=>{const env=boot({jobs:[job("known")],known:["known"],reentrant:true});await new Promise(r=>setImmediate(r));assert.equal(env.retainCalls(),1);env.cleanup()});
