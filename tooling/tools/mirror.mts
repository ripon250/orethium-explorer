import {fixtureValue} from './fixture.mjs';
import {readFileSync,statSync,writeFileSync} from 'node:fs';
import {resolve} from 'node:path';
import {openMirror,startMirror,verifyCommunitySnapshot} from '../services/mirror.mjs';
import {check} from '../network/protocol.mjs';

const maxBytes=256*1024*1024;
async function loadSnapshot(file:string){
  const decode=(bytes:Uint8Array)=>JSON.parse(new TextDecoder('utf8',{fatal:true}).decode(bytes));
  if(!/^https?:\/\//i.test(file)){
    const stat=statSync(file);
    check(stat.isFile()&&stat.size<=maxBytes,'Use a snapshot file up to 256 MiB');
    return decode(readFileSync(file));
  }
  const url=new URL(file);
  check(!url.username&&!url.password&&!url.hash&&
    (url.protocol==='https:'||(url.hostname==='127.0.0.1'&&url.port)),'Use HTTPS or a local mirror');
  const response=await fetch(url,{signal:AbortSignal.timeout(60000),redirect:'error',credentials:'omit'});
  if(!response.ok||Number(response.headers.get('content-length'))>maxBytes){
    await response.body?.cancel();
    throw Error('Unavailable or oversized snapshot');
  }
  let length=0;
  const chunks=[];
  for await(const chunk of fixtureValue(response.body)){
    length+=chunk.length;
    check(length<=maxBytes,'Snapshot exceeds 256 MiB');
    chunks.push(chunk);
  }
  return decode(Buffer.concat(chunks));
}

async function main(){
  const [action='serve',file,...extra]=process.argv.slice(2);
  check(['serve','sync','status','import','verify','export'].includes(action)&&
    !extra.length&&!!file===['import','verify','export'].includes(action),
    'Use serve, sync, status, import FILE_OR_URL, verify FILE_OR_URL or export NEW_FILE');
  const pin=process.env.OTH_GENESIS??'';
  check(pin&&/^[a-f0-9]{64}$/.test(pin),'Set OTH_GENESIS to the independently obtained genesis hash');
  const print=(record:unknown)=>console.log(JSON.stringify(record,null,2));
  if(action==='verify')return print(verifyCommunitySnapshot(await loadSnapshot(file),pin));
  const sources=process.env.OTH_MIRROR_SOURCES?.trim().split(',').map(item=>{
    const [origin,planPin,...extra]=item.trim().split('#');
    check(!extra.length,'Expected origin or operator origin#planPin');
    return planPin===undefined?origin:{origin,planPin};
  })??[];
  const options={dir:resolve(process.env.OTH_MIRROR_DIR||'mirror-data'),pin,mode:process.env.OTH_MIRROR_MODE||'full',
    sources:process.env.OTH_MIRROR_SOURCES?.trim()?sources:[],retain:Number(process.env.OTH_MIRROR_RETAIN||128),
    port:Number(process.env.OTH_MIRROR_PORT||19759),pollMs:Number(process.env.OTH_MIRROR_POLL_MS||3000)};
  if(action==='serve'){
    const app=await startMirror(options);
    print({...app.status(),explorer:app.url+'/explorer',rpc:app.url+'/api/rpc'});
    for(const signal of ['SIGINT','SIGTERM'])process.once(signal,()=>app.close());
    return;
  }
  const app=await openMirror(options);
  try{
    if(action==='sync')return print(await app.sync());
    if(action==='import')return print(app.importSnapshot(await loadSnapshot(file)));
    if(action==='export'){
      const snapshot=app.snapshot();
      const result=verifyCommunitySnapshot(snapshot,pin);
      writeFileSync(file,JSON.stringify(snapshot),{flag:'wx',mode:0o600});
      return print(result);
    }
    print(app.status());
  }finally{await app.close()}
}

main().catch(error=>{
  console.error('Mirror: '+error.message);
  if(error instanceof AggregateError)for(const issue of error.errors)console.error('  '+issue.message);
  process.exitCode=1;
});
