interface WithPart {from:string;nonce:number;action:{type:string;plan?:string;part?:number}}
import type {ReadNetwork, SlimBlock, SlimTransaction} from './http.mjs';
import type {Block} from '../network/protocol.mjs';
interface Post {tx:SlimTransaction;height:number;timestamp:number;blockHash:string;votes:number}
import { committee,verifyCertificate,verifyBlockBody } from '../network/protocol.mjs';
import { authenticatedSigner,validAddress } from '../ledger/signatures.mjs';
import { checkPublication } from '../ledger/publication.mjs';
import {isAtomic} from '../ledger/atomic.mjs';
import {effectiveTransactions} from './settlements.mjs';
import { tokenActivity,tokenHolders,tokenMarkets } from '../web/markets.js';

/** @type {[RegExp,string,string?][]} */
const routes:[RegExp,string,string?][]=[
  [/^\/api\/tokens$/,'oth_tokens'],
  [/^\/api\/token\/([A-Za-z0-9]{2,12})$/,'oth_token','symbol'],
  [/^\/api\/token\/([A-Za-z0-9]{2,12})\/holders$/,'oth_tokenHolders','symbol'],
  [/^\/api\/token\/([A-Za-z0-9]{2,12})\/activity$/,'oth_tokenActivity','symbol'],
  [/^\/api\/publications$/,'oth_publications'],
  [/^\/api\/publication\/([a-f0-9]{64})$/i,'oth_publication','id'],
  [/^\/api\/transaction\/([a-f0-9]{64})$/i,'oth_receipt','id'],
];
export const catalogMethod=(name:string)=>routes.some(([,method])=>method===name);
function check(ok:unknown,msg='Invalid catalog parameters'):asserts ok{if(!ok)throw Error(msg)}
function integer(v:string|number,max:number,min=0){
  check(typeof v==='string'||Number.isSafeInteger(v));
  check(/^(0|[1-9]\d{0,9})$/.test(String(v))&&Number(v)>=min&&Number(v)<=max);
  return Number(v);
}
function keys(params:object,names:string[]){
  check(Object.keys(params).every(k=>names.includes(k)));
}
export function openCatalog(net:ReadNetwork,slimBlock:typeof import("./http.mjs").slimBlock){
  const blocks:SlimBlock[]=[],byId=new Map<string,{height:number,index:number}>(),posts:Post[]=[],validators=committee(net.publicKeys());
  let markets:ReturnType<typeof tokenMarkets>|undefined,first=1;
  const projection=(height:number)=>blocks[height?height-first+1:0];
  // openMesh is an append-only local ledger. Keep only small projections in the
  // index. For receipts reread the original block and check the full commitment.
  function sync(){
    const floor=net.firstHeight?.()??1;
    if(floor!==first){
      first=floor;
      blocks.length=posts.length=0;
      byId.clear();markets=undefined;
    }
    while(!blocks.length||(blocks.at(-1)!.height||first-1)<net.height()){
      const h=blocks.length?(blocks.at(-1)!.height||first-1)+1:0;
      const full:Block=net.block(h)!,b=slimBlock(full);
      for(const [index,tx] of b.txs.entries()){
        byId.set(tx.id,{height:b.height,index});
        if(isAtomic(tx.action.type))tx.paymentStatus='staged';
        if(tx.action.type==='publish')posts.push({tx,height:b.height,timestamp:b.timestamp,blockHash:b.hash,votes:b.votes.length});
      }
      blocks.push(b);
      if(full.txs.some(({action:a}:{action:{type:string,part?:number,parts?:number}})=>isAtomic(a.type)&&a.part===a.parts!-1)){
        // A pruned observer may have dropped the first parts. The retained
        // signed suffix still identifies its parts by sender, plan and nonce.
        const end:WithPart=full.txs.find(({action:a}:{action:{type:string,part?:number,parts?:number}})=>isAtomic(a.type)&&a.part===a.parts!-1)!;
        const settled=first===1?effectiveTransactions(full,h=>net.block(h)):
          blocks.flatMap(block=>block.txs.filter(tx=>tx.from===end.from&&tx.action.type===end.action.type&&
            tx.action.plan===end.action.plan&&tx.nonce-tx.action.part! ===end.nonce-end.action.part!));
        for(const {id} of settled){
          const {height,index}=byId.get(id)!;
          const tx=projection(height).txs[index];
          if(isAtomic(tx.action.type)){
            tx.paymentStatus='settled';
            tx.settlementHeight=b.height;
          }
        }
      }
      markets=undefined;
    }
  }
  function receipt(id:unknown){
    check(typeof id==='string'&&/^[0-9A-Fa-f]{64}$/.test(id),'Invalid transaction ID');
    const location=byId.get(id.toUpperCase());
    check(location,'Transaction not found');
    const block=net.block(location.height)!,tx=block.txs[location.index];
    verifyBlockBody(block);
    verifyCertificate(net.committeeAt?.(block.height)??validators,block);
    const signer=authenticatedSigner(tx);
    check(tx.id===id.toUpperCase()&&block.hash===projection(location.height).hash,'Receipt mismatch');
    if(tx.action.type==='publish')checkPublication(tx.action as import('../records.mjs').Instruction<'publish'>);
    const result:{tx:typeof tx,signer:string,height:number,timestamp:number,blockHash:string,votes:number,verified:boolean,paymentStatus?:string,settlementHeight?:number,settlementHash?:string}={tx,signer,height:block.height,timestamp:block.timestamp,blockHash:block.hash,votes:block.votes.length,verified:true};
    if(isAtomic(tx.action.type)){
      const {paymentStatus,settlementHeight}=projection(block.height).txs[location.index];
      result.paymentStatus=paymentStatus;
      if(settlementHeight){
        const end=net.block(settlementHeight)!;
        verifyBlockBody(end);
        verifyCertificate(net.committeeAt?.(settlementHeight)??validators,end);
        check(end.hash===projection(settlementHeight).hash,'Settlement receipt mismatch');
        result.settlementHeight=settlementHeight;
        result.settlementHash=end.hash;
      }
    }
    return result;
  }
  function query(method:string,p:{q?:string,kind?:string,sort?:string,address?:string,symbol?:string,id?:string,offset?:string|number,limit?:string|number}={}){
    sync();
    if(method==='oth_receipt'||method==='oth_publication'){
      keys(p,['id']);
      const record=receipt(p.id);
      if(method==='oth_receipt')return record;
      check(record.tx.action.type==='publish','Publication not found');
      return {publication:record};
    }
    const paginate=<T,>(items:T[])=>{
      const offset=integer(p.offset===undefined?0:p.offset,2147483647);
      const limit=integer(p.limit===undefined?25:p.limit,100,1);
      return {height:net.height(),tip:net.tipHash(),total:items.length,limit,offset,items:items.slice(offset,offset+limit)};
    };
    const q=p.q===undefined?'':p.q;
    check(typeof q==='string'&&q.length<=80);
    const match=(value:string)=>value.toLowerCase().includes(q.toLowerCase());
    if(method==='oth_publications'){
      keys(p,['address','kind','q','offset','limit']);
      check(p.kind===undefined||['text','image','video'].includes(p.kind));
      check(p.address===undefined||validAddress(p.address),'Invalid address');
      return paginate(posts.filter(({tx:{from,action:a}})=>
        (!p.address||from===p.address||a.recipient===p.address)&&(!p.kind||p.kind===a.kind)&&
        (!q||match(a.title as string)||match(a.caption as string))).reverse());
    }
    check(first===1,'Complete market history requires a full or archive mirror');
    markets??=tokenMarkets(net.state(),blocks);
    if(method==='oth_tokens'){
      keys(p,['sort','q','limit','offset']);
      check(p.sort===undefined||['new','popular'].includes(p.sort));
      const items=markets.filter(t=>!q||match(t.name)||match(t.symbol));
      return paginate(p.sort==='popular'?items.filter(t=>t.popularityRank!==null)
        .sort((a,b)=>a.popularityRank!-b.popularityRank!):items);
    }
    keys(p,method==='oth_token'?['symbol']:['symbol','limit','offset']);
    check(typeof p.symbol==='string'&&/^[a-z0-9]{2,12}$/i.test(p.symbol),'Invalid token symbol');
    const symbol=p.symbol.toUpperCase(),token=markets.find(t=>t.symbol===symbol);
    check(token,'Token not found');
    if(method==='oth_token')return {height:net.height(),tip:net.tipHash(),token};
    if(method==='oth_tokenHolders')return paginate(tokenHolders(net.state(),symbol));
    if(method==='oth_tokenActivity')return paginate(tokenActivity(net.state(),symbol,blocks));
    throw Error('Unknown method');
  }
  return {
    blocks(){sync();return structuredClone(blocks)},
    location(id:string){
      sync();
      const loc=byId.get(id.toUpperCase());
      if(!loc)return null;
      const block=net.block(loc.height)!;
      return {transaction:block.txs[loc.index],height:loc.height,hash:block.hash};
    },
    query,
    read(url:URL){
      for(const [pattern,method,key] of routes){
        const found=pattern.exec(url.pathname);
        if(!found)continue;
        const p=Object.fromEntries(url.searchParams);
        check(Object.keys(p).length===url.searchParams.size);
        if(key){check(!Object.hasOwn(p,key));p[key]=found[1]}
        return query(method,p);
      }
    },
  };
}
