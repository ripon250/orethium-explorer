// HTTP framing only. The native process owns source selection, synchronization,
// transaction execution, quorum validation, account and supply queries.
import {createServer} from 'node:http';
import {nativeProcess} from '../network/native.mjs';

export async function startNativeRpc({pin,sources,port=19779}) {
  if(!Number.isInteger(port)||port<0||port>65535||!Array.isArray(sources)||
    sources.length<1||sources.length>4||new Set(sources).size!==sources.length||
    !sources.every(p=>Number.isInteger(p)&&p>0&&p<=65535&&p!==port))throw Error('Invalid native RPC ports');
  const rpc=nativeProcess('rpc',pin,sources.join(','));
  const server=createServer({maxHeaderSize:4096,requestTimeout:10000,headersTimeout:5000},async(req,res)=>{
    const reply=(status,row)=>{
      res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store',
        'X-Content-Type-Options':'nosniff','Content-Security-Policy':"default-src 'none'",Connection:'close'});
      res.end(JSON.stringify(row));
    };
    if(req.headers.host!=='127.0.0.1:'+req.socket.localPort||req.headers.origin!==undefined||
      req.headers['sec-fetch-site']==='cross-site')return reply(403,{error:'Local clients only'});
    if(req.method!=='POST'||req.url!=='/rpc')return reply(404,{error:'Use POST /rpc'});
    if(!/^application\/json(?:; *charset=utf-8)?$/i.test(req.headers['content-type']??''))return reply(415,{error:'JSON required'});
    if(!req.headers['content-length']||Number(req.headers['content-length'])>2047)return reply(413,{error:'Request too large or unframed'});
    try{
      const chunks=[];
      for await(const chunk of req)chunks.push(chunk);
      const data=JSON.parse(new TextDecoder('utf8',{fatal:true}).decode(Buffer.concat(chunks)));
      if(!Number.isInteger(data?.id)||data.id<0||data.id>4294967295||Buffer.byteLength(JSON.stringify(data))>2047)
        return reply(400,{error:'Invalid request'});
      const output=await rpc.exchange(data);
      if(output?.jsonrpc!=='2.0'||(output.id!==data.id&&output.id!==null))throw Error('Unexpected response');
      reply(200,output);
    }catch(error){
      if(!res.headersSent)reply(error instanceof SyntaxError?400:503,{error:'Request failed'});
    }
  });
  server.maxConnections=16;
  server.setTimeout(75000);
  try{
    const health=await rpc.exchange({id:0,jsonrpc:'2.0',method:'oth_getHead'});
    if(health?.result?.head?.genesis!==pin)throw Error('Rust could not verify the requested chain');
    await new Promise((resolve,reject)=>{
      server.once('error',reject);
      server.listen(port,'127.0.0.1',()=>{server.off('error',reject);resolve(undefined)});
    });
    const address=server.address();
    if(!address||typeof address==='string')throw Error('Expected loopback address');
    return {url:'http://127.0.0.1:'+address.port+'/rpc',close(){
      rpc.close();server.close();server.closeAllConnections();
    }};
  }catch(e){server.close();rpc.close();throw e}
}
