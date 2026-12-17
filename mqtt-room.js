/* Lobby for TitleRush utenfor claude.ai.
   Alle spillere kobler seg til offentlige MQTT-tjenester (WebSocket over HTTPS) og deler status der.
   Ingen direkte kobling mellom telefonene, så det virker på alle nett. Vi bruker to tjenester samtidig,
   så lobbyen virker selv om én av dem er nede.
   Vi stoler ikke på at tjenesten husker meldinger: den som kommer inn sier «hei», alle svarer med status,
   og alle sender et livstegn hvert 10. sekund. Den som ikke er hørt fra på 40 sekunder, regnes som borte. */
(function(){
const VER='4';
const Q=new URLSearchParams(location.search);
// shiftr.io bruker vanlig port 443 og slipper gjennom strenge nett; de to andre er reserve.
const BROKERS=Q.get('mqtt')?Q.get('mqtt').split(',').map(url=>({url})):[
  {url:'wss://public.cloud.shiftr.io',username:'public',password:'public'},
  {url:'wss://broker.emqx.io:8084/mqtt'},
  {url:'wss://broker.hivemq.com:8884/mqtt'}];
const DBG=Q.has('lobbydebug');
const log=(...a)=>{if(DBG)console.log('[lobby]',...a)};
const BEAT=10000,GONE=40000;
let lib=null;
const add=src=>new Promise((res,rej)=>{const s=document.createElement('script');s.src=src;s.onload=()=>res();s.onerror=()=>rej(new Error('mqtt'));document.head.appendChild(s)});
const load=()=>lib||(lib=window.mqtt?Promise.resolve():add('mqtt.min.js?v='+VER).catch(()=>add('https://cdn.jsdelivr.net/npm/mqtt@5.18.0/dist/mqtt.min.js')));
const wait=ms=>new Promise(r=>setTimeout(r,ms));
window.trLobby={ver:VER,status:[]};

function join(name,{host}={}){
  return new Promise(async(res,rej)=>{
    const room=String(name).toLowerCase().replace(/[^a-z0-9-]/g,'');
    const base='titlerush/v3/'+room+'/';
    const me=Math.random().toString(36).slice(2,10)+Date.now().toString(36).slice(-4);
    let pres={},ts=0,fns=[],closed=false,live=false;
    const seen=new Map(); // id -> {p,ts,at}
    const subbed=BROKERS.map(()=>false);
    const status=window.trLobby.status=BROKERS.map(b=>({url:b.url,connected:false,subscribed:false,error:''}));
    const prune=()=>{const now=Date.now();let ch=false;seen.forEach((v,k)=>{if(now-v.at>GONE){seen.delete(k);ch=true}});return ch};
    const peers=()=>[{peer:me,sameTab:true,isMe:true,kind:'viewer',presence:pres},...[...seen].filter(([k,v])=>v.p).map(([k,v])=>({peer:k,sameTab:false,isMe:false,kind:'viewer',presence:v.p}))];
    let fireT=null;
    const fire=()=>{if(!live||fireT)return;fireT=setTimeout(()=>{fireT=null;fns.forEach(f=>{try{f({peers:peers()})}catch(e){console.error(e)}})},0)};
    const pub=(c,t,m)=>{if(c&&c.connected&&!closed)try{c.publish(base+t,m,{qos:0})}catch(e){}};
    const mine=()=>JSON.stringify({id:me,p:pres,ts});
    const send=c=>{if(live)pub(c,'p',mine())};
    const sendAll=()=>clients.forEach(send);
    const onMsg=(t,buf)=>{let m;try{m=JSON.parse(buf.toString())}catch(e){return}
      if(!m||typeof m.id!=='string'||m.id===me)return;const kind=t.slice(base.length);
      if(kind==='hi'){log('hei fra',m.id);if(live)sendAll();if(!seen.has(m.id))seen.set(m.id,{p:null,ts:0,at:Date.now()});else seen.get(m.id).at=Date.now();return}
      if(kind==='bye'){if(seen.delete(m.id))fire();return}
      if(kind==='p'&&m.p&&typeof m.p==='object'){const o=seen.get(m.id),n=+m.ts||0;
        if(o&&o.p&&n<o.ts){o.at=Date.now();return}
        const same=o&&o.p&&n===o.ts;seen.set(m.id,{p:m.p,ts:n,at:Date.now()});if(!same)fire()}};
    const clients=BROKERS.map((b,i)=>{const url=b.url;
      const c=mqtt.connect(url,{username:b.username,password:b.password,clientId:'tr_'+me+'_'+i,keepalive:30,reconnectPeriod:2500,connectTimeout:10000,clean:true,
        will:{topic:base+'bye',payload:JSON.stringify({id:me}),qos:0,retain:false}});
      c.on('connect',()=>{log('tilkoblet',url);status[i].connected=true;status[i].error='';
        c.subscribe(base+'+',{qos:0},err=>{if(err){status[i].error=String(err.message||err);return}
          subbed[i]=status[i].subscribed=true;log('lytter',url);pub(c,'hi',JSON.stringify({id:me}));send(c)})});
      c.on('message',onMsg);
      c.on('error',e=>{status[i].error=String(e&&e.message||e);log('feil',url,status[i].error)});
      c.on('offline',()=>{status[i].connected=status[i].subscribed=false;log('frakoblet',url)});
      c.on('close',()=>{status[i].connected=false});
      return c});
    const beat=setInterval(()=>{if(closed){clearInterval(beat);return}sendAll();if(prune())fire()},BEAT);
    const end=()=>{clearInterval(beat);clients.forEach(c=>{try{if(c.connected)c.publish(base+'bye',JSON.stringify({id:me}),{qos:0});setTimeout(()=>c.end(true),300)}catch(e){}})};
    const api={name,
      presence:async p=>{pres={...pres};for(const k in p){if(p[k]===null)delete pres[k];else pres[k]=p[k]}pres=JSON.parse(JSON.stringify(pres));ts=Math.max(Date.now(),ts+1);
        sendAll();fire()},
      peers,onPeers:f=>{fns.push(f);fire();return()=>{fns=fns.filter(x=>x!==f)}},
      leave:async()=>{closed=true;end()},connected:()=>!closed&&clients.some(c=>c.connected)};
    window.addEventListener('pagehide',e=>{if(!e.persisted&&!closed){closed=true;end()}});
    document.addEventListener('visibilitychange',()=>{if(document.visibilityState!=='visible'||closed)return;
      clients.forEach(c=>{if(!c.connected&&!c.reconnecting)try{c.reconnect()}catch(e){}});sendAll()});
    const fail=m=>{closed=true;end();rej(new Error(m))};
    const others=()=>[...seen.values()].some(v=>v.p);
    const t0=Date.now();
    while(!subbed.some(Boolean)){if(Date.now()-t0>15000)return fail('timeout');await wait(100)}
    if(host){await wait(1500);if(others())return fail('opptatt')}
    else{const t1=Date.now();while(!others()&&Date.now()-t1<7000){await wait(200);
        // Kom den andre tjenesten på senere, har den alt sagt hei; si hei igjen hvert 2. sekund for sikkerhets skyld.
        if((Date.now()-t1)%2000<200)clients.forEach(c=>pub(c,'hi',JSON.stringify({id:me})))}
      if(!others())return fail('ingen-vert')}
    live=true;ts=Date.now();sendAll();log('i lobbyen som',me);res(api);fire();
  });
}
window.claude=window.claude||{};
window.claude.use=async n=>{if(n!=='room')return null;await load();return {join}};
})();
