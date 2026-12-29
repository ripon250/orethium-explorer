// Native-only process lifecycle. Only disposable isolated local journals.
import assert from 'node:assert/strict';
import {spawn,spawnSync,type ChildProcessWithoutNullStreams} from 'node:child_process';
import {randomBytes,randomInt} from 'node:crypto';
import {mkdtempDisposableSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {once} from 'node:events';
import {get as httpGet,type IncomingHttpHeaders} from 'node:http';

function explorerPage(port:number,path='/',headers:Record<string,string>={}){
  return new Promise<{html:string;headers:IncomingHttpHeaders;status:number|undefined}>((resolve,reject)=>{
    const request=httpGet({host:'127.0.0.1',port,path,headers,agent:false,signal:AbortSignal.timeout(15000)},response=>{
      let html='';
      response.setEncoding('utf8');
      response.on('data',chunk=>{html+=chunk});
      response.once('error',reject);
      response.once('end',()=>resolve({html,headers:response.headers,status:response.statusCode}));
    });
    request.once('error',reject);
  });
}
import {setTimeout as delay} from 'node:timers/promises';
import {executable,verifyRuntime} from '../network/runtime.mts';
import {NativeReader} from '../sdk/native.ts';
import {generateFastWallet} from '../sdk/index.mjs';

async function check(count:number){
  const temp=mkdtempDisposableSync(join(tmpdir(),'oth-cluster-'));
  const dir=join(temp.path,'private data'),password=randomBytes(32).toString('hex');
  const children:ChildProcessWithoutNullStreams[]=[];
  const invoke=(args:string[],ok=true,secret=password)=>{
    verifyRuntime();
    const result=spawnSync(executable,args,{windowsHide:true,encoding:'utf8',timeout:90000,input:secret+'\n'});
    if(result.error)throw result.error;
    assert.equal(result.signal,null);
    assert(!result.stdout.includes(password)&&!result.stderr.includes(password));
    if(!ok){assert.equal(result.status,1);return}
    assert.equal(result.status,0,result.stderr);
    return JSON.parse(result.stdout);
  };
  const start=async(args:string[],secret?:string)=>{
    verifyRuntime();
    const child=spawn(executable,[...args,'--supervised'],{windowsHide:true});
    children.push(child);
    if(secret)child.stdin.write(secret+'\n');
    const [data]=await once(child.stdout,'data',{signal:AbortSignal.timeout(95000)});
    return {child,hello:JSON.parse(data.toString())};
  };
  const stop=async(child:ChildProcessWithoutNullStreams,abrupt=false)=>{
    if(child.exitCode!==null||child.signalCode!==null)return;
    const exit=once(child,'close',{signal:AbortSignal.timeout(30000)});
    if(abrupt)child.kill();else child.stdin.end();
    const [code]=await exit;
    if(!abrupt)assert.equal(code,0);
  };
  try{
    const base=randomInt(24000,39000);
    const {commitment,genesis,rpcPort}=invoke(['node','init',dir,String(count),String(base)]);
    const serve=['cluster','serve',dir,commitment];
    const audit=['cluster','audit',dir,commitment];
    invoke([...serve.slice(0,-1),genesis],false);
    if(count===4)invoke(serve,false,randomBytes(32).toString('hex'));
    const {child,hello}=await start(serve,password);
    assert.equal(hello.genesis,genesis);
    assert.equal(hello.commitment,commitment);
    assert.equal(hello.seats,count);
    assert.equal(hello.rpcPort,rpcPort);
    assert.equal(invoke(audit).archives,count);
    if(count===4)invoke(serve,false);
    const to=generateFastWallet().address;
    const fund=['cluster','fund',dir,commitment,to,'1'];
    const first=invoke(fund);
    assert.equal(first.head.height,1);
    assert.equal(first.amount,1_000_000_000);
    invoke(fund,false);
    invoke([...fund.slice(0,-1),'02'],false);
    const explorer=await start(['explorer',genesis,String(rpcPort),'0']);
    assert.equal(explorer.hello.writable,false);
    const port=explorer.hello.port;
    const page=await explorerPage(port,'/',{'sec-fetch-mode':'navigate','sec-fetch-site':'none','sec-fetch-dest':'document'});
    assert.equal(page.status,200);
    assert.equal(page.headers['cache-control'],'no-store');
    const policy=page.headers['content-security-policy'];
    assert(typeof policy==='string');
    assert.match(policy,/script-src 'none'/);
    assert.match(page.html,/id="height">1</);
    assert(page.html.includes(first.head.tip)&&page.html.includes(genesis));
    assert(!page.html.includes('<script')&&!page.html.includes(password));
    assert.equal((await explorerPage(port,'/rpc')).status,400);
    assert.equal((await explorerPage(port,'/',{origin:'https://example.org'})).status,403);
    assert.equal((await explorerPage(port,'/',{'sec-fetch-dest':'iframe'})).status,403);
    const reader=await start(['reader',genesis,String(rpcPort),'0']);
    const url='http://127.0.0.1:'+reader.hello.port+'/api/';
    const get=(path:string,headers:Record<string,string>={})=>fetch(url+path,{headers,redirect:'error',signal:AbortSignal.timeout(15000)});
    for(const route of ['head','blocks','supply','tokens','validators','mining','receipt/'+first.id,'account/'+to,'portfolio/'+to]){
      const response=await get(route);
      assert.equal(response.status,200,route);
      const view=await response.json();
      assert.equal(view.head.tip,first.head.tip);
      if(route==='account/'+to)assert.equal(view.account.balance,first.amount);
      if(route==='receipt/'+first.id)assert.equal(view.status,'finalized');
    }
    assert.equal((await get('receipt/'+first.id+'?x=1')).status,404);
    assert.equal((await get('head',{origin:'https://example.org'})).status,403);
    const api=new NativeReader(genesis,reader.hello.port);
    const ids=Array.from({length:27},()=>randomBytes(32).toString('hex').toUpperCase());
    ids.splice(7,0,first.id);
    const result=await api.reconcileTransfers(ids);
    assert.equal(result.head.tip,first.head.tip);
    assert.equal(result.receipts[7].status,'finalized');
    assert.equal(result.receipts.filter(x=>x.status==='outsideRecentIndex').length,27);
    await assert.rejects(api.reconcileTransfers([first.id,first.id]));
    await assert.rejects(api.reconcileTransfers([...ids,'1'.repeat(64)]));
    await stop(child,true);
    for(let i=0;i<30&&(await get('head')).status!==503;i++)await delay(100);
    assert.equal((await get('head')).status,503);
    const unavailable=await explorerPage(port);
    assert.equal(unavailable.status,503);
    assert(!unavailable.html.includes(first.head.tip));
    await stop(explorer.child);
    await stop(reader.child);
    const second=await start(serve,password);
    const summary=invoke(audit);
    assert.equal(summary.snapshot.head.tip,first.head.tip);
    assert.equal(summary.snapshot.issued,200_000_000_000_000);
    assert.equal(summary.publicLaunch,false);
    await stop(second.child);
    console.log(JSON.stringify({count,archiveReplay:true,restart:true,funded:true,reconciled:28,verifiedRoutes:9}));
  }finally{
    await Promise.all(children.map(c=>stop(c,true)));
    // Windows may need a short delay to release terminated process handles.
    await delay(350);
    temp.remove();
  }
}
for(const count of [4,7])await check(count);
