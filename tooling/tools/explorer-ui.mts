import {fixtureValue} from './fixture.mjs';
// Disposable QA only. No saved wallets, public endpoints or existing node required.
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import {mkdtempDisposableSync,readFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {chromium} from 'playwright-core';
import {start} from '../server.mjs';
import {Orethium,generateFastWallet,buildPublication} from '../sdk/index.mjs';
import {quoteDetails} from '../ledger/index.mjs';
import {verifySnapshot} from '../services/snapshot.mjs';
import {tokenMarkets,tokenHolders,tokenActivity} from '../web/markets.js';
const tmp=mkdtempDisposableSync(join(tmpdir(),'orethium-explorer-'));
let browser,app:Awaited<ReturnType<typeof start>>|undefined,p: import('playwright-core').Page|undefined,checks=0;
const errors: Array<string|object>=[],widths=[320,390,768,1024,1440];
try{
  app=await start({port:0,dir:tmp.path,password:randomBytes(25).toString('hex'),hybridValidators:4});
  const rpc=new Orethium(app.url),pin=(await rpc.block(0)).hash;
  const [artist,trader,recipient]=Array.from({length:3},()=>generateFastWallet());
  await rpc.faucet(artist.address);
  await rpc.faucet(trader.address);
  const names=[['NOVA','Nova Harbor'],['WAVE','Wave Index'],['MICA','Mica Vault'],['LUMA','Luma Collective'],['SAFE','+Guard CSV'],['ECHO','Echo Bay'],['ORCH','Orchid'],['ONYX','Onyx'],['AERO','Aerolite'],['TIDE','Tide'],['MINT','Mintleaf'],['ATOM','Atomic Lake']];
  const symbol='NOVA',expiresAt=Date.now()+1800000;
  await rpc.send(artist,...names.map(([symbol,name])=>({type:'createToken',name,symbol,supply:1_000_000e6,tiered:true})));
  await rpc.send(artist,...names.slice(0,4).map(([symbol],i)=>({type:'createPool',symbol,token:200_000e6,oth:(90-i*10)*1e6})));
  await rpc.send(artist,{type:'sendToken',symbol,to:trader.address,amount:2000e6},
    {type:'lockToken',symbol,amount:3000e6,unlockAt:expiresAt},
    {type:'burnToken',symbol,amount:1200e6},
    {type:'approveToken',symbol,spender:trader.address,amount:250e6,expected:0,expiresAt});
  await rpc.send(trader,{type:'transferFromToken',symbol,owner:artist.address,to:recipient.address,expected:1,amount:240e6});
  await rpc.send(artist,...['TIDE','ECHO'].map(symbol=>({type:'sendToken',symbol,to:trader.address,amount:50e6})));
  const fx=(side: string,amount: number,s='NOVA')=>({type:'swap',symbol:s,side,amount,maxCreatorFeeMilliPct:950,expiresAt,minOut:1});
  const buy=quoteDetails((await rpc.state()).pools.NOVA,'buy',2e6);
  await rpc.send(trader,fx('buy',2e6),fx('buy',1e6,'WAVE'),fx('buy',500000,'MICA'));
  const sell=quoteDetails((await rpc.state()).pools.NOVA,'sell',800e6);
  const swap=await rpc.send(artist,fx('sell',800e6));
  const pay=await rpc.send(artist,{type:'multiTransfer',payments:[{to:trader.address,amount:12345},{to:recipient.address,amount:45678}]});
  const post=await rpc.send(artist,await buildPublication({kind:'text',title:'Local market update',caption:'Signed note for the explorer.',recipient:trader.address}));
  const st=await rpc.state(),markets=tokenMarkets(st),leaders=await rpc.request('tokens?sort=popular');
  const market=markets.find(m=>m.symbol===symbol),activity=tokenActivity(st,symbol),holders=tokenHolders(st,symbol);
  assert.equal(markets.length,12);assert.equal(leaders.items[0].symbol,symbol);
  assert.equal(market.popularityRank,1);assert.equal(market.traders,2);assert.equal(market.swaps,2);
  assert.equal(market.transfers,2);assert.equal(market.holders,3);
  assert.equal(market.volumeOth,2e6+sell.poolOut);
  assert.equal(market.creatorFees,buy.creatorFee+sell.creatorFee);
  assert.equal(market.liquidityOth,90e6+buy.poolIn-sell.poolOut);
  assert.equal(market.tokenReserve,200000e6-buy.out+800e6);
  assert.equal(activity[0].priceOth,market.priceOth);
  assert.equal(holders[0].locked,3000e6);
  assert.equal(holders.reduce((sum,h)=>sum+h.balance,0)+market.tokenReserve,market.supply);
  assert.deepEqual((await rpc.request('token/NOVA')).token,market);
  assert.deepEqual((await rpc.request('token/NOVA/holders')).items,holders);
  assert.deepEqual((await rpc.request('token/NOVA/activity')).items,activity);
  browser=await chromium.launch({channel:'chrome',headless:true});
  p=await browser.newPage({viewport:{width:1440,height:1000},reducedMotion:'reduce'});
  p.setDefaultTimeout(8000);
  p.on('pageerror',e=>errors.push(e.message));
  p.on('request',r=>{if(/^https?:/.test(r.url())&&!r.url().startsWith(fixtureValue(app).url+'/'))errors.push('Unexpected external request')});
  const L=(q: string)=>fixtureValue(p).locator(q).first();
  const visit=async (path: string)=>{await fixtureValue(p).goto(fixtureValue(app).url+'/explorer'+path);await L('.ex-root h1').waitFor()};
  const shot=async (name: string)=>{
    if(process.env.OTH_QA_OUT)await fixtureValue(p).screenshot({path:join(process.env.OTH_QA_OUT,'Explorer-'+name+'.png'),animations:'disabled'});
  };
  const layouts=async (name: string)=>{
    await fixtureValue(p).evaluate(()=>document.fonts.ready);
    for(const width of widths){
      await fixtureValue(p).setViewportSize({width,height:width===390?1130:1000});
      const overflow=await fixtureValue(p).evaluate(()=>[...document.querySelectorAll('.ex-root,.ex-card,.ex-table,.ex-header,.ex-tools,.ex-pager')].filter(el=>el.scrollWidth>el.clientWidth+2).map(el=>[el.className,el.scrollWidth-el.clientWidth]));
      if(overflow.length)errors.push({name,width,overflow});
      if(['overview','rankings','token','holders'].includes(name)&&[390,1440].includes(width))await shot(name+'-'+width);
      checks++;
    }
  };
  await visit('');await layouts('overview');
  await L('[data-ex-watch=NOVA]').click();assert.equal(await L('[data-ex-star-count]').textContent(),'1');
  await visit('/watchlist');assert.equal(await p.locator('.ex-table tbody tr').count(),1);await layouts('watch');
  await visit('/popular');assert.equal(await L('tbody .ex-asset b').textContent(),'NOVA');await layouts('rankings');
  await visit('/tokens');await layouts('tokens');
  assert.equal(await p.locator('tbody tr').count(),10);
  const [download]=await Promise.all([p.waitForEvent('download'),L('[data-ex-csv]').click()]);
  const csv=readFileSync(await download.path(),'utf8');
  assert.equal(csv.trim().split('\n').length,13);assert(csv.includes("'+Guard CSV"));
  await L('.ex-page').click();assert.equal(await p.locator('tbody tr').count(),2);
  await L('[name=q]').fill('Harbor');await L('.ex-apply').click();assert.equal(await p.locator('tbody tr').count(),1);
  const [filtered]=await Promise.all([p.waitForEvent('download'),L('[data-ex-csv]').click()]);
  assert.equal(readFileSync(await filtered.path(),'utf8').trim().split('\n').length,2);
  await L('tbody .ex-asset').click();await p.waitForURL(app.url+'/explorer/token/NOVA');await layouts('token');
  await visit('/token/NOVA?tab=holders');await layouts('holders');assert.equal(await p.locator('tbody tr').count(),3);
  await visit('/token/NOVA?tab=transfers');await layouts('transfers');assert.equal(await p.locator('tbody tr').count(),2);
  await visit('/token/NOVA?tab=swaps');assert.equal(await p.locator('tbody tr').count(),2);
  await visit('/token/SAFE');await layouts('noPool');
  await visit('/accounts');await layouts('accounts');
  await visit('/account/'+artist.address);await layouts('account');
  assert.equal(await L('.panel .kv .pair [title]').getAttribute('title'),artist.address);
  await visit('/account/'+artist.address+'?tab=portfolio');await layouts('portfolio');
  await visit('/blocks');await layouts('blocks');
  await visit('/block/'+pay.height);await layouts('block');
  await visit('/transactions');await layouts('transactions');
  await L('[name=kind]').selectOption('swap');assert.equal(await p.locator('tbody tr').count(),4);
  await visit('/tx/'+pay.txs[0].id);await L('[data-ex-proof][data-checked=yes]').waitFor();
  assert.equal(await p.locator('[data-payout]').count(),2);await layouts('receipt');
  await visit('/tx/'+swap.txs[0].id);await L('[data-ex-proof][data-checked=yes]').waitFor();
  await visit('/tx/'+post.txs[0].id);await L('[data-ex-proof][data-checked=yes]').waitFor();
  await L('.ex-root a[href="/media/'+post.txs[0].id+'"]').waitFor();await layouts('publication');
  await L('form[data-op=search] input').fill('nova');await L('form[data-op=search] button').click();
  await p.waitForURL(app.url+'/explorer/token/NOVA');
  assert.deepEqual(errors,[]);
  const proof=verifySnapshot(await rpc.request('snapshot'),pin);
  console.log(JSON.stringify({verified:proof.verified,scope:'Fresh four-validator Hybrid 04 local network and desktop Chromium',widths,checks,
    tokens:markets.length,ranked:leaders.total,transactions:proof.transactions,votes:proof.votes,swaps:4,holders:holders.length,
    verifiedCases:['Buy and sell volume, creator fees and reserves against ledger quotes','Locked balances, burns and delegated token transfer','Native payout receipt, publication link and node verification','Market, holder and activity API agreement','Star persistence, CSV escaping and complete filtered export','Pagination, search, filtering and responsive views'],errors},null,2));
} catch(error){
  if(p)console.error(p.url(),JSON.stringify(errors),await p.locator('#toast').allTextContents());
  throw error;
} finally {
  await browser?.close();await app?.close();tmp.remove();
}
