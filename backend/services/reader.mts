import type {ReadNetwork,Send} from './http.mjs';
import type {Block,Committee} from '../network/protocol.mjs';
import type {Lineage} from '../network/operator-handoff.mjs';
import type {DevState} from '../records.mjs';
interface Metadata {keys:string[];genesis:DevState;lineage?:Lineage}
interface Head {height:number;network:string;tip:string;connected?:boolean}
interface Source {
  request(path:string):Promise<Metadata>;
  block(height:number):Promise<Block>;
  status():Promise<Head>;
}
interface ReaderOptions {
  net:ReadNetwork;status:()=>object;port:number;metadata:()=>object;lineage?:Lineage;extraPaths?:object;
  extra?:(url:URL,response:import('node:http').ServerResponse,send:Send)=>boolean;
}
// Separate, unprivileged replica. No local operator token, validator keys or transaction submission.
import {createServer} from 'node:http';
import {recentPerformance} from './settlements.mjs';
import {fileURLToPath,pathToFileURL} from 'node:url';
import {compactSource,pinnedCommittee} from '../sdk/light10.mjs';
import {sendCompactBlock} from './compact10.mjs';
import {verifyCertificate,execute,committee} from '../network/protocol.mjs';
import {checkSupply,applyBlock,validAddress} from '../ledger/index.mjs';
import {emissionStatus} from '../ledger/emission.mjs';
import {liveUpdates} from './stream.mjs';
import {integrationViews} from './connect.mjs';
import {openCatalog} from './catalog.mjs';
import {rpcBatch} from './rpc.mjs';
import {specification} from './openapi.mjs';
import {assert,body,slimBlock,securityHeaders,serveWeb} from './http.mjs';

const root=fileURLToPath(new URL('../',import.meta.url));
export async function startReader({url='http://127.0.0.1:19748',pin=undefined,port=19749,pollMs=1500,source=undefined,fallbacks=[]}:{url?:string,pin?:string,port?:number,pollMs?:number,source?:Source & {planPin:string},fallbacks?:string[]}={}){
  assert(typeof pin==='string'&&/^[a-f0-9]{64}$/.test(pin),'Supply the independent genesis hash in OTH_GENESIS');
  assert(Number.isInteger(pollMs)&&pollMs>=250&&pollMs<=60000,'Invalid poll interval');
  assert(Array.isArray(fallbacks)&&fallbacks.length<=4&&new Set([url,...fallbacks]).size===fallbacks.length+1&&
    (!source||!fallbacks.length),'Use one to five distinct upstreams');
  const sources:Source[]=source?[source]:[url,...fallbacks].map(origin=>{
    assert(origin!=='http://127.0.0.1:'+port,'Reader cannot monitor itself');
    return compactSource(origin);
  });
  let enrollment:(Metadata & {first:Block,group:Committee})|undefined,lastError:unknown;
  for(const peer of sources){
    try{
      const data=await peer.request('committee');
      enrollment={...data,...pinnedCommittee(data,pin)};
      break;
    }catch(error){lastError=error}
  }
  if(!enrollment)throw lastError;
  const {genesis,first}=enrollment;
  let {keys,group}=enrollment;
  const chain=[first];
  let sourceIndex:number|null=null;
  let state=genesis,connected=false,stopped=false,syncing:Promise<void>|undefined,stream:Awaited<ReturnType<typeof listenReader>>;
  // A standalone operator supplies a separately pinned transition manifest.
  // Verify every block up to activation and independently check both quorums
  // before using the new keys for any certificate or exposing any history.
  const lineage=source?.planPin?enrollment.lineage:undefined;
  const past:{last:number,group:Committee}[]=[];
  if(lineage){
    const {replayArchive}=await import('../network/operator-handoff.mjs');
    const until=lineage.transitions.at(-1)!.proposal.previous!.height;
    assert(Number.isSafeInteger(until)&&until>0&&until<=10000,'Invalid handoff height');
    const blocks=[];let remaining=256*1024*1024;
    for(let h=1;h<=until;h++){
      const block=await source!.block(h);
      remaining-=Buffer.byteLength(JSON.stringify(block));
      assert(remaining>=0,'Handoff history exceeds the local replay bound');
      blocks.push(block);
    }
    const view=replayArchive({...lineage,blocks},source!.planPin);
    assert(view.first.hash===pin,'Unrelated operator history');
    state=view.state;group=view.keys;keys=state.validatorKeys;
    for(const entry of state.pastCommittees!) past.push({last:entry.lastHeight,group:committee(entry.keys)});
    chain.push(...blocks);
  }
  const started=Date.now();
  const net={
    committeeAt:(h:number)=>past.find(e=>h<=e.last)?.group??group,
    state:()=>structuredClone(state),genesis:()=>structuredClone(genesis),publicKeys:()=>keys.slice(),
    height:()=>state.height,tipHash:()=>chain.at(-1)!.hash,
    account:(a:string)=>structuredClone(state.accounts[a]),
    blocks:()=>structuredClone(chain),
    block:(i:number|string)=>structuredClone(Number.isSafeInteger(i)?chain[i as number]:chain.find(b=>b.hash===i)),
    performance:()=>recentPerformance(chain)
  };
  const integrations=integrationViews(net,{readOnly:true});
  const status=()=>({...integrations.query('oth_network'),version:'0.11.0',started,connected,sourceIndex,sourceCount:sources.length,
    validatorSuite:4,validators:[],treasury:state.treasury,supply:state.supply,issued:state.issued,
    recentPerformance:net.performance(),emission:emissionStatus(state,Math.max(Date.now(),state.timestamp))});
  async function ingest(peer:Source,head:Head,index:number){
    const pending=[];let next=state,parent=chain.at(-1)!;
    for(let h=state.height+1;h<=head.height;h+=4){
      if(stopped)return;
      // Bounded prefetch only. Replay remains in strict parent order.
      const batch=await Promise.all(Array.from({length:Math.min(4,head.height-h+1)},(_,i)=>peer.block(h+i)));
      for(const b of batch){
        verifyCertificate(group,b);
        next=execute(parent,next,b,applyBlock);
        checkSupply(next);
        parent=b;pending.push(b);
      }
    }
    assert(parent.hash===head.tip,'Inconsistent source tip');
    if(stopped)return;
    const restored=!connected||sourceIndex!==index;connected=true;sourceIndex=index;
    // Publish only after validating the whole fetched range, including its tip.
    for(const b of pending)chain.push(b);
    state=next;
    if(pending.length||restored)stream?.publish('sync');
  }
  async function refresh(){
    const probes=await Promise.allSettled(sources.map(async(peer,index)=>{
      const head=await peer.status();
      assert(head.connected!==false&&head.network===genesis.network&&Number.isSafeInteger(head.height)&&
        head.height>=state.height&&typeof head.tip==='string'&&/^[a-f0-9]{64}$/.test(head.tip),'Source offline, changed or behind');
      return {peer,index,head};
    }));
    const candidates=probes.filter(p=>p.status==='fulfilled').map(p=>p.value).sort((a,b)=>b.head.height-a.head.height);
    let failure=probes.find(p=>p.status==='rejected')?.reason;
    for(const {peer,index,head} of candidates){
      try{return await ingest(peer,head,index)}catch(error){failure=error}
    }
    throw failure;
  }
  function sync(){
    if(stopped)return Promise.reject(Error('Reader closed'));
    syncing??=refresh().catch(error=>{
      if(connected){connected=false;sourceIndex=null;stream?.publish('offline')}
      throw error;
    }).finally(()=>{syncing=undefined});
    return syncing;
  }
  await sync();
  stream=await listenReader({net,status,port,metadata:()=>({genesis,keys,...(lineage?{generation:past.length,pin:source!.planPin}:{})}),lineage});
  const timer=setInterval(()=>sync().catch(()=>{}),pollMs).unref();
  let closing:Promise<void>|undefined;
  async function shutdown(){
    stopped=true;connected=false;sourceIndex=null;clearInterval(timer);
    await stream.close();await syncing?.catch(()=>{});
  }
  return {url:stream.url,status,sync,close(){closing??=shutdown();return closing}};
}

// Share exactly the same read-only boundary with persistent observers. The
// caller supplies verified data, never a proxy to upstream RPC or a write hook.
export async function listenReader({net,status,port,metadata,lineage=undefined,extra=undefined,extraPaths={}}:ReaderOptions){
  const integrations=integrationViews(net,{readOnly:true}),catalog=openCatalog(net,slimBlock);
  let address!:string;
  const schema=structuredClone(specification);
  for(const [path,verbs] of Object.entries<{post?:object}>(schema.paths)){
    if(path.startsWith('/api/testnet/')||['/api/rehearsal','/api/session','/api/snapshot','/api/drill','/api/benchmark','/api/community','/api/downloads','/api/downloads/{id}'].includes(path)||(verbs.post&&path!=='/api/rpc'))delete schema.paths[path];
  }
  delete schema.paths['/api/rpc'].post.security;
  Object.assign(schema.paths,extraPaths);
  schema.paths['/api/rpc'].post.summary='Read-only JSON-RPC. Mutating methods are unavailable.';
  schema.info.title='Orethium verified read-only replica';
  const server=createServer({headersTimeout:15000,requestTimeout:30000},async(req,res)=>{
    securityHeaders(res);
    const send=(code:number,v?:unknown)=>{res.writeHead(code,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store'});res.end(v===undefined?undefined:JSON.stringify(v))};
    try{
      if(req.headers.host!==address||(req.headers.origin&&req.headers.origin!=='http://'+address)||
        (req.headers['sec-fetch-site']==='cross-site'&&req.headers['sec-fetch-mode']!=='navigate'))return send(403,{error:'Loopback only'});
      const u=new URL(req.url!,'http://'+address),path=u.pathname;
      if(req.method==='POST'&&path==='/api/rpc'){
        let input;
        try{input=await body(req,true,65536)}catch{return send(200,{error:{code:-32700,message:'Parse error'},id:null,jsonrpc:'2.0'})}
        const result=await rpcBatch(input,net,status,null,null,catalog,integrations);
        return result===null?send(204):send(200,result);
      }
      if(req.method!=='GET')return send(405,{error:'Read-only replica'});
      if(path==='/'){res.writeHead(302,{Location:'/explorer'});return res.end()}
      if(path==='/api/openapi.json')return send(200,schema);
      if(path==='/api/status')return send(200,status());
      if(path==='/api/committee')return send(200,metadata());
      if(path==='/api/lineage'&&lineage)return send(200,lineage);
      if(path==='/api/performance')return send(200,net.performance());
      if(path==='/api/state')return send(200,{...net.state(),...status(),blocks:catalog.blocks()});
      if(extra&&extra(u,res,send))return;
      if(path.startsWith('/api/compact/'))return sendCompactBlock(path,net,res,send);
      if(path.startsWith('/api/block/')){
        const key=path.slice(11),b=net.block(/^(0|[1-9]\d{0,14})$/.test(key)?Number(key):key.toLowerCase());
        return b?send(200,b):send(404,{error:'Unknown block'});
      }
      if(path.startsWith('/api/account/')){
        const id=path.slice(13);assert(validAddress(id),'Invalid OTH address');
        return send(200,{address:id,...(net.account(id)??{nonce:0,balance:0,staked:0})});
      }
      const record=integrations.read(u)??catalog.read(u);
      if(record)return send(200,record);
      if(path.startsWith('/api/')||(!path.includes('.')&&!/^\/explorer(?:\/|$)/.test(path)))return send(404,{error:'Read-only replica'});
      return serveWeb(root,path,res,send);
    }catch{return send(400,{error:'Invalid read request or missing record'})}
  });
  server.maxConnections=96;
  await new Promise<void>((resolve,reject)=>{
    server.once('error',reject);
    server.listen(port,'127.0.0.1',()=>{
      const bound=server.address();
      if(!bound || typeof bound==='string')return reject(Error('Expected loopback listener'));
      address='127.0.0.1:'+bound.port;
      resolve();
    });
  });
  const stream=liveUpdates(server,()=>address,status);
  return {
    url:'http://'+address,publish:stream.publish,
    async close(){
      stream.close();
      await new Promise(resolve=>server.close(resolve));
    }
  };
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const fallbacks=process.env.OTH_READ_FALLBACKS?.split(',').map(s=>s.trim())??[];
  const app=await startReader({url:process.env.OTH_UPSTREAM,pin:process.env.OTH_GENESIS,port:Number(process.env.OTH_READER_PORT||19749),fallbacks});
  console.log('Read-only Explorer and RPC at '+app.url+'/explorer');
  for(const signal of ['SIGINT','SIGTERM'])process.once(signal,()=>app.close());
}
