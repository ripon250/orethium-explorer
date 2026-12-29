// Supervise a digest-pinned Rust reader. No request body or unverified
// account data passes through this process.
import {nativeReader} from '../network/native.mjs';

type Options = {pin:string,sources:number[],port?:number};
type Gateway = {url:string,ws:string,close:()=>void,closed:Promise<boolean>};

export async function startNativeRpc({pin,sources,port=19779}:Options):Promise<Gateway> {
  if(!Number.isInteger(port)||port<0||port>65535||!Array.isArray(sources)||
    sources.length<1||sources.length>4||new Set(sources).size!==sources.length||
    !sources.every(p=>Number.isInteger(p)&&p>0&&p<=65535&&p!==port))throw Error('Invalid native RPC ports');
  const child=nativeReader(pin,sources,port);
  return new Promise<Gateway>((resolve,reject)=>{
    let line='';
    let stopping=false;
    const closed=new Promise<boolean>(done=>child.once('exit',()=>done(stopping)));
    const deadline=setTimeout(()=>fail(),60000);
    function close() {
      stopping=true;
      clearTimeout(deadline);
      if(child.exitCode===null&&!child.killed)child.kill();
    }
    function fail() {
      close();
      reject(Error('Rust reader unavailable or unexpected enrollment'));
    }
    child.once('error',fail);
    child.once('exit',fail);
    child.stdin.once('error',fail);
    child.stdout.once('error',fail);
    child.stdout.on('data',(chunk:Buffer)=>{
      line+=chunk.toString('utf8');
      if(line.length>256)return fail();
      if(!line.includes('\n'))return;
      try{
        const row=JSON.parse(line);
        if(row?.genesis!==pin||!Number.isInteger(row.port)||row.port<1||row.port>65535||
          (port!==0&&port!==row.port)||sources.includes(row.port))return fail();
        clearTimeout(deadline);
        resolve({url:'http://127.0.0.1:'+row.port+'/rpc',ws:'ws://127.0.0.1:'+row.port+'/ws',close,closed});
      }catch{fail()}
    });
  });
}
