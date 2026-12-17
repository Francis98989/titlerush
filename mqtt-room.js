/* Lobby for TitleRush utenfor claude.ai.
   Alle spillere kobler seg til offentlige MQTT-tjenester (over vanlig HTTPS/WebSocket) og deler status der.
   Ingen direkte kobling mellom telefonene, så det virker på alle nett. Vi bruker to tjenester samtidig,
   så lobbyen virker selv om én av dem er nede. Samme grensesnitt som rommet spillet bruker. */
(function(){
const Q=new URLSearchParams(location.search);
const BROKERS=Q.get('mqtt')?Q.get('mqtt').split(','):['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
const DBG=Q.has('lobbydebug');
const log=(...a)=>{if(DBG)console.log('[lobby]',...a)};
const STALE=6*3600e3;
let lib=null;
const add=src=>new Promise((res,rej)=>{const s=document.createElement('script');s.src=src;s.onload=()=>res();s.onerror=()=>rej(new Error('mqtt'));document.head.appendChild(s)});
const load=()=>lib||(lib=window.mqtt?Promise.resolve():add('mqtt.min.js').catch(()=>add('https://cdn.jsdelivr.net/npm/mqtt@5.18.0/dist/mqtt.min.js')));
const wait=ms=>new Promise(r=>setTimeout(r,ms));

function join(name,{host}={}){
  return new Promise(async(res,rej)=>{
    const room=String(name).toLowerCase().replace(/[^a-z0-9-]/g,'');
    const base='titlerush/v2/'+room+'/p/';
    const me=Math.random().toString(36).slice(2,10)+Date.now().toString(36).slice(-4);
    const mine=base+me;
    let pres={},ts=0,fns=[],closed=false,live=false;
    const maps=BROKERS.map(()=>new Map()); // per tjeneste: id -> {p,ts}
    const subbed=BROKERS.map(()=>false);
    const merged=()=>{const m=new Map();const now=Date.now();
      maps.forEach(mp=>mp.forEach((v,k)=>{if(now-v.ts>STALE&&v.ts)return;const o=m.get(k);if(!o||v.ts>o.ts)m.set(k,v)}));return m};
    const peers=()=>[{peer:me,sameTab:true,isMe:true,kind:'viewer',presence:pres},...[...merged()].map(([k,v])=>({peer:k,sameTab:false,isMe:false,kind:'viewer',presence:v.p}))];
    let fireT=null;
    const fire=()=>{if(!live||fireT)return;fireT=setTimeout(()=>{fireT=null;fns.forEach(f=>{try{f({peers:peers()})}catch(e){console.error(e)}})},0)};
    const send=c=>{if(c&&c.connected&&live&&!closed)c.publish(mine,JSON.stringify({p:pres,ts}),{qos:1,retain:true})};
    const clients=BROKERS.map((url,i)=>{
      const c=mqtt.connect(url,{clientId:'tr_'+me+'_'+i,keepalive:45,reconnectPeriod:2500,connectTimeout:10000,clean:true,
        will:{topic:mine,payload:'',qos:1,retain:true}});
      c.on('connect',()=>{log('tilkoblet',url);
        c.subscribe(base+'+',{qos:1},err=>{if(!err){subbed[i]=true;log('lytter',url)}});send(c)});
      c.on('message',(t,buf)=>{const id=t.slice(base.length);if(!id||id===me)return;const s=buf.toString();
        if(!s){if(maps[i].delete(id))fire();return}
        try{const v=JSON.parse(s);if(v&&typeof v.p==='object'&&v.p){maps[i].set(id,{p:v.p,ts:+v.ts||0});fire()}}catch(e){}});
      c.on('error',e=>log('feil',url,e&&e.message));
      c.on('offline',()=>log('frakoblet',url));
      return c});
    const end=()=>{clients.forEach(c=>{try{if(c.connected)c.publish(mine,'',{qos:0,retain:true});c.end(false)}catch(e){}})};
    const api={name,
      presence:async p=>{pres={...pres};for(const k in p){if(p[k]===null)delete pres[k];else pres[k]=p[k]}pres=JSON.parse(JSON.stringify(pres));ts=Math.max(Date.now(),ts+1);
        clients.forEach(send);fire()},
      peers,onPeers:f=>{fns.push(f);fire();return()=>{fns=fns.filter(x=>x!==f)}},
      leave:async()=>{closed=true;end()},connected:()=>!closed&&clients.some(c=>c.connected)};
    window.addEventListener('pagehide',e=>{if(!e.persisted&&!closed){closed=true;end()}});
    document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible'&&!closed)clients.forEach(c=>{if(!c.connected&&!c.reconnecting)try{c.reconnect()}catch(e){}})});
    const fail=m=>{closed=true;end();rej(new Error(m))};
    // Vent til minst én tjeneste lytter, og litt til, så vi får med oss de som alt er i lobbyen.
    const t0=Date.now();
    while(!subbed.some(Boolean)){if(Date.now()-t0>15000)return fail('timeout');await wait(100)}
    await wait(1500);
    if(host){if(merged().size)return fail('opptatt')}
    else{const t1=Date.now();while(!merged().size&&Date.now()-t1<4500)await wait(200);if(!merged().size)return fail('ingen-vert')}
    live=true;ts=Date.now();clients.forEach(send);log('i lobbyen som',me);res(api);fire();
  });
}
window.claude=window.claude||{};
window.claude.use=async n=>{if(n!=='room')return null;await load();return {join}};
})();
