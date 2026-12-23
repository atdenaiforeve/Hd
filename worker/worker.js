export class PhantomRoom {
 constructor(ctx,env){this.ctx=ctx;this.env=env}
 async fetch(request){
  if(request.headers.get("Upgrade")!=="websocket")return new Response("WebSocket connection required",{status:426});
  const role=request.headers.get("X-Phantom-Role");if(role!=="operator"&&role!=="recipient")return new Response("Invalid role",{status:400});
  if(!(await this.ctx.storage.get("chatCleared20261221"))){await this.ctx.storage.delete("history");await this.ctx.storage.put("chatCleared20261221",true);this.broadcast({type:"clear"});}
  const pair=new WebSocketPair(),client=pair[0],server=pair[1];this.ctx.acceptWebSocket(server,[role]);server.serializeAttachment({role,connectedAt:Date.now()});
  server.send(JSON.stringify({type:"history",messages:(await this.ctx.storage.get("history"))||[]}));this.presence();
  const offered=request.headers.get("Sec-WebSocket-Protocol")||"",selected=offered.split(",").map(v=>v.trim()).find(v=>v==="phantom.recipient.v1"||v.startsWith("phantom.operator."));
  return new Response(null,{status:101,webSocket:client,headers:selected?{"Sec-WebSocket-Protocol":selected}:{}});
 }
 async webSocketMessage(ws,message){
  let data;try{data=JSON.parse(message)}catch{ws.send(JSON.stringify({type:"error",message:"Invalid message format."}));return}
  if(data.type==="heartbeat"){ws.send(JSON.stringify({type:"heartbeat_ack",at:data.at||Date.now()}));return}
  const role=(ws.deserializeAttachment()||{}).role;
  if(data.type==="receipt"&&typeof data.id==="string"&&(data.status==="delivered"||data.status==="read")){
   const history=(await this.ctx.storage.get("history"))||[],item=history.find(x=>x.id===data.id);
   if(!item)return;
   const field=data.status==="delivered"?"deliveredAt":"readAt";
   if(!item[field]){item[field]=Date.now();await this.ctx.storage.put("history",history);this.broadcast({type:"receipt",id:item.id,status:data.status,role});}
   return;
  }
  if(data.type!=="message"||typeof data.text!=="string")return;
  const text=data.text.trim().slice(0,2000);if(!text)return;
  const clientMessageId=typeof data.clientMessageId==="string"?data.clientMessageId:null,history=(await this.ctx.storage.get("history"))||[];
  if(clientMessageId){const old=history.find(x=>x.clientMessageId===clientMessageId);if(old){ws.send(JSON.stringify({type:"ack",clientMessageId,id:old.id}));return}}
  const item={id:Date.now().toString(36)+Math.random().toString(36).slice(2),clientMessageId,role,text,timestamp:Date.now()};
  history.push(item);await this.ctx.storage.put("history",history.slice(-500));this.broadcast({type:"message",message:item});if(clientMessageId)ws.send(JSON.stringify({type:"ack",clientMessageId,id:item.id}));
 }
 webSocketClose(){this.presence()}webSocketError(){this.presence()}
 presence(){this.broadcast({type:"presence",operator:this.ctx.getWebSockets("operator").length>0,recipient:this.ctx.getWebSockets("recipient").length>0})}
 broadcast(data){const s=JSON.stringify(data);for(const ws of this.ctx.getWebSockets()){try{ws.send(s)}catch{}}}
}
export default {async fetch(request,env){
 const url=new URL(request.url);if(url.pathname==="/health")return Response.json({ok:true,service:"phantom-relay",version:"0.3.0",operatorAuth:false});
 if(url.pathname!=="/ws")return new Response("Phantom Relay is online. Connect using /ws.",{headers:{"Content-Type":"text/plain; charset=utf-8"}});
 if(request.headers.get("Upgrade")!=="websocket")return new Response("WebSocket upgrade required.",{status:426});
 const offered=(request.headers.get("Sec-WebSocket-Protocol")||"").split(",").map(v=>v.trim()).filter(Boolean);let role=offered.includes("phantom.recipient.v1")?"recipient":null;const op=offered.find(v=>v.startsWith("phantom.operator."));if(op)role="operator";if(!role)return new Response("Valid Phantom client protocol required.",{status:401});
 const stub=env.PHANTOM_ROOM.get(env.PHANTOM_ROOM.idFromName("single-recipient-room")),headers=new Headers(request.headers);headers.set("X-Phantom-Role",role);return stub.fetch(new Request(request,{headers}));
}};