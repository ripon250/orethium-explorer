import type { Block, Proposal } from './protocol.mjs';
interface Waiting { size:number; parts:Buffer[]; resolve(value:ReplicaReply):void; reject(error:Error):void }

// The worker receives only public blocks. Signers, vault secrets and peer keys
// stay in their original processes. A failed worker never disables the gate.
import {spawn} from 'node:child_process';
import {createHash} from 'node:crypto';
import {readFileSync, lstatSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {check} from './protocol.mjs';

const binary = fileURLToPath(new URL(process.platform === 'win32' ?
  '../rust/target/release/oth.exe' : '../rust/target/release/oth', import.meta.url));

interface ReplicaReply {
  ok:boolean; genesis:string; height:number; tip:string; stateRoot:string;
  candidate?:string; candidateRoot?:string;
}
function startNative(mode:'replica'|'rpc'|'reader',pin:string,ports:string,listen?:number) {
  check(/^[0-9a-f]{64}$/.test(pin),'Expected a genesis hash');
  const expected=process.env.OTH_RUST_SHA256;
  check(expected && /^[0-9a-f]{64}$/.test(expected),'Set OTH_RUST_SHA256 to the trusted binary digest');
  const file=lstatSync(binary);
  check(file.isFile() && file.size<=128*1024*1024 &&
    createHash('sha256').update(readFileSync(binary)).digest('hex')===expected,'Native binary pin mismatch');
  const args=mode==='replica' ? [mode,pin] : [mode,pin,ports];
  if(mode==='reader')args.push(String(listen),'--supervised');
  return spawn(binary,args,{stdio:['pipe','pipe','inherit'],windowsHide:true,
    env:process.platform==='win32'?{SystemRoot:process.env.SystemRoot}:{}});
}
export function nativeReader(pin:string,sources:number[],port:number) {
  return startNative('reader',pin,sources.join(','),port);
}
export function nativeProcess(mode:'replica'|'rpc',pin:string,ports='',onFatal=()=>{}) {
  check(mode==='replica'||mode==='rpc','Unknown native mode');
  const child=startNative(mode,pin,ports);
  let failure:Error|undefined, waiting:Waiting|null|undefined, pending=0, tail=Promise.resolve();
  const stop=(why:string)=>{
    if(failure)return;
    failure=new Error(why);
    if(waiting) waiting.reject(failure);
    if(!child.killed)child.kill();
    onFatal();
  };
  child.on('error',()=>stop('Native process unavailable'));
  child.on('exit',()=>stop('Native process exited'));
  child.stdin.on('error',()=>stop('Native input closed'));
  child.stdout.on('error',()=>stop('Native output closed'));
  child.stdout.on('data',buf=>{
    if(!waiting)return stop('Unsolicited native reply');
    const row=waiting;
    row.size+=buf.length;
    if(row.size>65536)return stop('Oversized native reply');
    row.parts.push(buf);
    const newline=buf.indexOf(10);
    if(newline<0)return;
    if(newline!==buf.length-1)return stop('Unexpected native framing');
    try { row.resolve(JSON.parse(Buffer.concat(row.parts).toString('utf8'))); }
    catch { stop('Invalid native JSON'); }
  });
  async function exchange(message:unknown){
    if(failure)throw failure;
    check(pending<16,'Native request queue full');
    const frame=Buffer.from(JSON.stringify(message)+'\n');
    check(frame.length<=4194304,'Native input too large');
    pending++;
    const call=tail.then(()=>new Promise<ReplicaReply>((resolve,reject)=>{
      if(failure)return reject(failure);
      const timer=setTimeout(()=>stop('Native verifier timeout'),mode==='rpc'?60000:20000);
      const clear=()=>{clearTimeout(timer);waiting=null;};
      waiting={parts:[],size:0,resolve:v=>{clear();resolve(v)},reject:e=>{clear();reject(e)}};
      child.stdin.write(frame);
    }));
    tail=call.then(()=>{},()=>{});
    try{return await call}finally{pending--}
  }
  return {exchange,close:()=>stop('Native process closed')};
}

export async function nativeValidator(genesis:object,first:Block,readBlock:(height:number)=>Block,tip:Block,onFatal:()=>void) {
  const proc=nativeProcess('replica',first.hash,'',onFatal);
  async function accept(request:object,expected:Block){
    const r=await proc.exchange(request);
    check(r?.ok===true && r.genesis===first.hash && r.height===expected.height &&
      r.tip===expected.hash && r.stateRoot===expected.stateRoot,'Rust rejected certificate or state root');
  }
  const commit=(block:Block)=>accept({op:'commit',block},block);
  try{
    await accept({op:'init',state:genesis},first);
    for(let h=1;h<=tip.height;h++)await commit(readBlock(h));
    return {
      close:proc.close,commit,
      async prepare(proposer:number,eligible:number[],block:Proposal,locks?:number[]){
        const r=await proc.exchange({op:'prepare',proposer,eligible,block,locks});
        check(r?.ok===true && r.genesis===first.hash && r.tip===block.prevHash &&
          r.height===block.height-1 && r.candidate===block.hash &&
          r.candidateRoot===block.stateRoot,'Rust rejected proposal, signer or execution');
      }
    };
  }catch(error){proc.close();throw error}
}
