/* Lobby for TitleRush utenfor claude.ai: spillerne kobles direkte til hverandre (WebRTC) via PeerJS.
   Verten er "nav": den samler alles status og sender den videre til alle. Samme grensesnitt som rommet spillet bruker. */
(function(){
const Q=new URLSearchParams(location.search);
const OPT=Q.get('peerhost')?{host:Q.get('peerhost'),port:+(Q.get('peerport')||9000),path:'/',secure:false}:{};
let lib=null;
const load=()=>lib||(lib=new Promise((res,rej)=>{if(window.Peer)return res();const s=document.createElement('script');s.src='https://cdn.jsdelivr.net/npm/peerjs@1.5.4/dist/peerjs.min.js';s.onload=()=>res();s.onerror=()=>rej(new Error('peerjs'));document.head.appendChild(s)}));
function join(name,{host}={}){
  return new Promise((res,rej)=>{
    const hubId='titlerush-'+String(name).toLowerCase().replace(/[^a-z0-9]/g,'')+'-vert';
    let me=null,pres={},others={},fns=[],conns=new Map(),hub=null,closed=false,done=false,peer;
    const fail=m=>{if(done)return;done=true;try{peer&&peer.destroy()}catch(e){}rej(new Error(m))};
    const ok=()=>{if(done)return;done=true;clearTimeout(to);res(api)};
    const to=setTimeout(()=>fail('timeout'),15000);
    const peers=()=>[{peer:me,sameTab:true,isMe:true,kind:'viewer',presence:pres},...Object.entries(others).map(([k,v])=>({peer:k,sameTab:false,isMe:false,kind:'viewer',presence:v}))];
    const fire=()=>setTimeout(()=>fns.forEach(f=>{try{f({peers:peers()})}catch(e){console.error(e)}}),0);
    const all=()=>({[me]:pres,...others});
    const bcast=()=>{const m={t:'all',all:all()};conns.forEach(c=>{if(c.open)c.send(m)})};
    const api={name,
      presence:async p=>{pres={...pres};for(const k in p){if(p[k]===null)delete pres[k];else pres[k]=p[k]}pres=JSON.parse(JSON.stringify(pres));
        if(host)bcast();else if(hub&&hub.open)hub.send({t:'p',pres});fire()},
      peers,onPeers:f=>{fns.push(f);fire();return()=>{fns=fns.filter(x=>x!==f)}},
      leave:async()=>{closed=true;try{peer.destroy()}catch(e){}},connected:()=>!closed};
    if(host){
      peer=new Peer(hubId,OPT);
      peer.on('open',id=>{me=id;ok()});
      peer.on('connection',c=>{
        c.on('open',()=>{conns.set(c.peer,c);c.send({t:'all',all:all()})});
        c.on('data',m=>{if(m&&m.t==='p'&&m.pres&&typeof m.pres==='object'){others[c.peer]=m.pres;bcast();fire()}});
        const gone=()=>{conns.delete(c.peer);if(c.peer in others){delete others[c.peer];bcast();fire()}};
        c.on('close',gone);c.on('error',gone)});
      peer.on('error',e=>fail(e.type==='unavailable-id'?'opptatt':e.type||'feil'));
    }else{
      peer=new Peer(undefined,OPT);
      peer.on('open',id=>{me=id;hub=peer.connect(hubId,{reliable:true});
        hub.on('open',()=>{hub.send({t:'p',pres});ok()});
        hub.on('data',m=>{if(m&&m.t==='all'&&m.all){others={};for(const k in m.all)if(k!==me)others[k]=m.all[k];fire()}});
        hub.on('close',()=>{others={};fire()})});
      peer.on('error',e=>fail(e.type==='peer-unavailable'?'ingen-vert':e.type||'feil'));
    }
    window.addEventListener('pagehide',()=>{try{peer.destroy()}catch(e){}});
  });
}
window.claude=window.claude||{};
window.claude.use=async n=>{if(n!=='room')return null;await load();return {join}};
})();
