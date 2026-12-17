/* Lobby for TitleRush utenfor claude.ai: spillerne kobles direkte til hverandre (WebRTC) via PeerJS.
   Verten er "nav": den samler alles status og sender den videre til alle. Samme grensesnitt som rommet spillet bruker.
   Tåler at verten bytter app en stund (kobler seg på igjen), og gjesten prøver flere ganger før den gir opp. */
(function(){
const Q=new URLSearchParams(location.search);
const ICE={iceServers:[
  {urls:['stun:stun.l.google.com:19302','stun:stun1.l.google.com:19302']},
  {urls:'stun:stun.cloudflare.com:3478'},
  {urls:['turn:eu-0.turn.peerjs.com:3478','turn:us-0.turn.peerjs.com:3478'],username:'peerjs',credential:'peerjsp'}
],sdpSemantics:'unified-plan'};
const OPT=Q.get('peerhost')?{host:Q.get('peerhost'),port:+(Q.get('peerport')||9000),path:'/',secure:false,config:ICE}:{config:ICE,pingInterval:4000};
const DBG=Q.has('peerdebug');
const log=(...a)=>{if(DBG)console.log('[lobby]',...a)};
let lib=null;
const add=src=>new Promise((res,rej)=>{const s=document.createElement('script');s.src=src;s.onload=()=>res();s.onerror=()=>rej(new Error('peerjs'));document.head.appendChild(s)});
const load=()=>lib||(lib=window.Peer?Promise.resolve():add('peerjs.min.js').catch(()=>add('https://cdn.jsdelivr.net/npm/peerjs@1.5.4/dist/peerjs.min.js')));

function join(name,{host}={}){
  return new Promise((res,rej)=>{
    const hubId='titlerush-'+String(name).toLowerCase().replace(/[^a-z0-9]/g,'')+'-vert';
    let me=null,pres={},others={},fns=[],conns=new Map(),hub=null,closed=false,done=false,peer,tries=0,retryT=null;
    const fail=m=>{if(done)return;done=true;closed=true;clearTimeout(to);clearTimeout(retryT);try{peer&&peer.destroy()}catch(e){}rej(new Error(m))};
    const ok=()=>{if(done)return;done=true;clearTimeout(to);res(api)};
    const to=setTimeout(()=>fail(host?'timeout':(tries>0&&!hubSeen?'ingen-vert':'timeout')),host?20000:30000);
    let hubSeen=false;
    const peers=()=>[{peer:me,sameTab:true,isMe:true,kind:'viewer',presence:pres},...Object.entries(others).map(([k,v])=>({peer:k,sameTab:false,isMe:false,kind:'viewer',presence:v}))];
    const fire=()=>setTimeout(()=>fns.forEach(f=>{try{f({peers:peers()})}catch(e){console.error(e)}}),0);
    const all=()=>({[me]:pres,...others});
    const bcast=()=>{const m={t:'all',all:all()};conns.forEach(c=>{if(c.open)try{c.send(m)}catch(e){}})};
    const api={name,
      presence:async p=>{pres={...pres};for(const k in p){if(p[k]===null)delete pres[k];else pres[k]=p[k]}pres=JSON.parse(JSON.stringify(pres));
        if(host)bcast();else if(hub&&hub.open)try{hub.send({t:'p',pres})}catch(e){}fire()},
      peers,onPeers:f=>{fns.push(f);fire();return()=>{fns=fns.filter(x=>x!==f)}},
      leave:async()=>{closed=true;clearTimeout(retryT);try{peer.destroy()}catch(e){}},connected:()=>!closed};
    // Hold forbindelsen til PeerJS-tjenesten i live (f.eks. etter at telefonen har vært i en annen app).
    const revive=()=>{if(closed||!peer||peer.destroyed)return;if(peer.disconnected){log('kobler til tjenesten igjen');try{peer.reconnect()}catch(e){}}};
    const keep=()=>{if(document.visibilityState==='visible')revive()};
    document.addEventListener('visibilitychange',keep);window.addEventListener('online',revive);window.addEventListener('focus',revive);
    const beat=setInterval(()=>{if(closed){clearInterval(beat);return}revive();if(!host&&done&&hub&&!hub.open)connectHub()},5000);

    if(host){
      peer=new Peer(hubId,OPT);
      peer.on('open',id=>{me=id;log('vert klar',id);ok()});
      peer.on('disconnected',()=>{log('vert mistet tjenesten');setTimeout(revive,1000)});
      peer.on('connection',c=>{
        log('gjest kobler til',c.peer);
        c.on('open',()=>{const old=conns.get(c.peer);if(old&&old!==c)try{old.close()}catch(e){}conns.set(c.peer,c);try{c.send({t:'all',all:all()})}catch(e){}});
        c.on('data',m=>{if(m&&m.t==='p'&&m.pres&&typeof m.pres==='object'){others[c.peer]=m.pres;bcast();fire()}});
        const gone=()=>{if(conns.get(c.peer)!==c)return;conns.delete(c.peer);if(c.peer in others){delete others[c.peer];bcast();fire()}};
        c.on('close',gone);c.on('error',gone)});
      peer.on('error',e=>{log('feil',e.type);
        if(!done)return fail(e.type==='unavailable-id'?'opptatt':e.type||'feil');
        if(['network','server-error','socket-error','socket-closed'].includes(e.type))setTimeout(revive,2000)});
    }else{
      peer=new Peer(undefined,OPT);
      var connectHub=function(){
        if(closed||!peer.open&&peer.disconnected)return revive();
        if(hub&&hub.open)return;
        try{hub&&hub.close()}catch(e){}
        tries++;log('kobler til verten, forsøk',tries);
        const c=peer.connect(hubId,{reliable:true});hub=c;
        const slow=setTimeout(()=>{if(hub===c&&!c.open&&!closed){log('treg kobling, prøver igjen');connectHub()}},12000);
        c.on('open',()=>{clearTimeout(slow);hubSeen=true;log('koblet til verten');try{c.send({t:'p',pres})}catch(e){}ok()});
        c.on('data',m=>{if(m&&m.t==='all'&&m.all){others={};for(const k in m.all)if(k!==me)others[k]=m.all[k];fire()}});
        c.on('close',()=>{clearTimeout(slow);if(hub!==c)return;log('mistet verten');if(!closed)retryT=setTimeout(connectHub,1500)});
        c.on('error',()=>{});
      };
      peer.on('open',id=>{me=id;connectHub()});
      peer.on('disconnected',()=>setTimeout(revive,1000));
      peer.on('error',e=>{log('feil',e.type);
        if(e.type==='peer-unavailable'){
          // Verten kan være midt i en ny tilkobling: prøv noen ganger før vi gir opp.
          if(!done&&tries>=2&&!hubSeen)return fail('ingen-vert');
          clearTimeout(retryT);retryT=setTimeout(connectHub,2000);return}
        if(!done&&!['network','socket-error','socket-closed','server-error'].includes(e.type))return fail(e.type||'feil');
        setTimeout(revive,2000)});
    }
    window.addEventListener('pagehide',e=>{if(!e.persisted){closed=true;try{peer.destroy()}catch(x){}}});
  });
}
window.claude=window.claude||{};
window.claude.use=async n=>{if(n!=='room')return null;await load();return {join}};
})();
