// Disposable, supervised four- and seven-seat Devnets. No personal keys or ledgers.
import assert from 'node:assert/strict';
import {spawn,type ChildProcessWithoutNullStreams} from 'node:child_process';
import {randomBytes,randomInt} from 'node:crypto';
import {mkdtempDisposableSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {once} from 'node:events';
import {executable,verifyRuntime} from '../network/runtime.mts';
import {startNative,fundOnce} from './devnet.mts';
import {NativeGateway,NativeReader} from '../sdk/native.ts';
import {generateFastWallet,signTransfers04,signTx} from '../sdk/index.mjs';

async function check(seats:number){
  const temp=mkdtempDisposableSync(join(tmpdir(),'oth-relay-'));
  try {
    const home=join(temp.path,'private'),password=randomBytes(32).toString('hex'),base=randomInt(24000,40000);
    process.env.OTH_SEATS=String(seats);
    process.env.OTH_PEER_PORT=String(base);
    const server=await startNative({home,seats,base,password});
    const {genesis,rpcPort,network}=server.enrollment;
    const children:ChildProcessWithoutNullStreams[]=[];
    async function listen(mode:string){
      verifyRuntime();
      const child=spawn(executable,[mode,genesis,[rpcPort,rpcPort+1].join(','),'0','--supervised'],{windowsHide:true});
      children.push(child);
      const [data]=await once(child.stdout,'data',{signal:AbortSignal.timeout(30000)});
      const hello=JSON.parse(data.toString());
      assert.equal(hello.genesis,genesis);
      assert.equal(Boolean(hello.writable),mode==='gateway');
      return Number(hello.port);
    }
    const rpc=(port:number,method:string,params:unknown[])=>fetch('http://127.0.0.1:'+port+'/rpc',{
      headers:{'content-type':'application/json'},method:'POST',redirect:'error',signal:AbortSignal.timeout(65000),
      body:JSON.stringify({jsonrpc:'2.0',id:5,method,params})});
    try {
      const sender=generateFastWallet(),to=generateFastWallet().address;
      fundOnce(home,sender.address,'1',password);
      const port=await listen('gateway'),readerPort=await listen('reader');
      const gw=new NativeGateway(genesis,port), reader=new NativeReader(genesis,readerPort);
      const before=await gw.head();
      assert.equal(before.network,network);
      const write='oth_submitVerified';
      const rows=await signTransfers04(sender,network,1,Array.from({length:32},()=>({to,amount:1000})));
      assert.equal((await rpc(readerPort,write,[before.tip,'x'.repeat(2100)])).status,413);
      assert.equal((await (await rpc(readerPort,write,[])).json()).error.code,-32601);
      assert.equal((await (await rpc(port,write,[genesis,rows])).json()).error.code,-32003);
      const wrong=await signTransfers04(sender,'7'.repeat(64),1,[{to,amount:1}]);
      assert.equal((await (await rpc(port,write,[before.tip,wrong])).json()).error.code,-32004);
      for(const index of [1,3301,3310,38973]){
        const bytes=Buffer.from(rows[0].signature,'base64');
        assert(index<bytes.length);
        bytes[index]^=1;
        const changed={...rows[0],signature:bytes.toString('base64')};
        assert.equal((await (await rpc(port,write,[before.tip,[changed]])).json()).error.code,-32004);
      }
      assert.deepEqual(await reader.head(),before);
      const result=await gw.submitVerified(before,rows);
      assert.deepEqual(result.ids,rows.map(tx=>tx.id));
      assert.equal((await reader.account(to)).account.balance,32000);
      assert.equal((await reader.receiptSummary(result.ids[31])).status,'finalized');
      const reordered=result.ids.slice(0,28).reverse();
      const receipts=await reader.reconcileTransfers(reordered);
      assert.equal(receipts.head.tip,result.head.tip);
      assert.deepEqual(receipts.receipts.map(item=>item.summary?.id),reordered);
      const reconcile='oth_reconcileTransfers';
      for(const ids of [[],[result.ids[0],result.ids[0]],['invalid'],[null]]){
        assert.equal((await (await rpc(readerPort,reconcile,[ids])).json()).error.code,-32602);
      }
      await assert.rejects(gw.submitVerified(before,rows),/Stale/);
      assert.equal((await (await rpc(port,write,[result.head.tip,rows])).json()).error.code,-32004);
      for(let i=0;i<seats;i++)assert.equal((await new NativeReader(genesis,rpcPort+i).head()).tip,result.head.tip);
      const extra=generateFastWallet().address;
      const multi=signTx(sender,33,{type:'multiTransfer',network,payments:[{to,amount:11},{to:extra,amount:13}],memo:'native batch'});
      const stake=signTx(sender,34,{type:'stake',network,validator:1,amount:1000});
      const mixed=[multi,stake];
      const actions='oth_submitActions';
      // The reader remains read-only. The original SDK and the original
      // gateway RPC both reject the exact signed batch accepted below.
      await assert.rejects(gw.submitVerified(result.head,mixed),/Suite 04 transfer/);
      assert.equal((await (await rpc(port,write,[result.head.tip,mixed])).json()).error.code,-32602);
      assert.equal((await (await rpc(readerPort,actions,[])).json()).error.code,-32601);
      assert.equal((await rpc(readerPort,actions,[result.head.tip,mixed])).status,413);
      const unsupported=signTx(sender,33,{type:'limit',network,amount:1000});
      assert.equal((await (await rpc(port,actions,[result.head.tip,[unsupported]])).json()).error.code,-32602);
      for(const bad of [unsupported,{...stake,action:{...stake.action,privateKey:'invalid'}},
        {...multi,action:{...multi.action,payments:[{to,amount:2},{to,amount:3}]}},
        {...multi,action:{...multi.action,payments:[{to,amount:1,unexpected:1}]}},
        {...stake,action:{...stake.action,validator:seats+1}}]){
        await assert.rejects(gw.submitActions(result.head,[bad]),/Suite 04 action/);
      }
      assert.deepEqual(await reader.head(),result.head);
      const next=await gw.submitActions(result.head,mixed);
      assert.deepEqual(next.ids,mixed.map(tx=>tx.id));
      assert.equal(next.head.height,result.head.height+1);
      assert.equal(next.previousTip,result.head.tip);
      assert.equal((await reader.account(to)).account.balance,32011);
      assert.equal((await reader.account(extra)).account.balance,13);
      assert.equal((await reader.account(sender.address)).account.staked,1000);
      for(const id of next.ids)assert.equal((await reader.receiptSummary(id)).status,'finalized');
      await assert.rejects(gw.submitActions(result.head,mixed),/Stale/);
      assert.equal((await (await rpc(port,actions,[next.head.tip,mixed])).json()).error.code,-32004);
      for(let i=0;i<seats;i++)assert.equal((await new NativeReader(genesis,rpcPort+i).head()).tip,next.head.tip);
      console.log(JSON.stringify({seats,verified:rows.length,actions:mixed.length,height:next.head.height,
        readOnly:true,transferOnly:true,wrongNetwork:true,tampered:4,replay:true}));
    } finally {
      await Promise.all(children.map(async child=>{
        if(child.exitCode===null&&child.signalCode===null){const exit=once(child,'close');child.kill();await exit}
      }));
      await server.close();
    }
  } finally {temp.remove()}
}
for (const count of [4,7]) await check(count);
await import('./cluster-check.mts');
