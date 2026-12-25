const {WebSocketServer}=require('ws'),fs=require('fs'),crypto=require('crypto');
const FILE=process.env.DB||'players.json',BELTS=[0,1,2,3],GRACE=+process.env.TIMEOUT||600000;
const db=fs.existsSync(FILE)?JSON.parse(fs.readFileSync(FILE)):{};
const save=()=>{fs.writeFileSync(FILE+'.tmp',JSON.stringify(db));fs.renameSync(FILE+'.tmp',FILE)};
const wss=new WebSocketServer({port:process.env.PORT||8080,maxPayload:16384});
const online=new Map();let waiting=null;
const send=(ws,m)=>ws&&ws.readyState===1&&ws.send(JSON.stringify(m));
const card=id=>{const{token,...p}=db[id];return{id,...p}};
const board=()=>Object.keys(db).map(card).sort((a,b)=>b.belts.length-a.belts.length||b.wins-a.wins||a.losses-b.losses).slice(0,50);

function finish(m,winner,how){
  if(m.done)return;m.done=true;clearTimeout(m.timer);
  let moved=[];
  if(winner!==null){
    const w=db[m.ids[winner]],l=db[m.ids[1-winner]];
    w.wins++;l.losses++;if(how==='ko')w.kos++;
    moved=l.belts.splice(0);
    if(!moved.length&&!w.belts.length){            // claim one vacant belt
      const held=Object.values(db).flatMap(p=>p.belts),free=BELTS.find(b=>!held.includes(b));
      if(free!==undefined)moved=[free];
    }
    w.belts=[...new Set([...w.belts,...moved])].sort();
    save();
  }
  m.ws.forEach((ws,i)=>{if(!ws)return;ws.match=null;
    send(ws,{t:'result',won:winner===null?null:winner===i,how,belts:moved,you:card(ws.id)})});
}

wss.on('connection',ws=>{
  ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
  ws.on('message',raw=>{
    let d;try{d=JSON.parse(raw)}catch{return}
    if(!d||typeof d!=='object')return;
    if(d.t==='hello'){
      if(ws.id)return;
      let id=String(d.id||''),p=Object.hasOwn(db,id)?db[id]:null,token=d.token;
      if(!p||p.token!==token){
        id=crypto.randomUUID();token=crypto.randomBytes(24).toString('hex');
        p=db[id]={token,name:'',wins:0,losses:0,kos:0,belts:[],look:{}};
      }
      if(online.has(id))return send(ws,{t:'error',msg:'Already online'});
      p.name=String(d.name||'Boxer').replace(/[^\p{L}\p{N} _.-]/gu,'').slice(0,16)||'Boxer';
      if(d.look&&typeof d.look==='object')p.look=d.look;
      ws.id=id;online.set(id,ws);save();
      return send(ws,{t:'welcome',token,you:card(id)});
    }
    if(!ws.id)return;
    const m=ws.match,i=m?m.ws.indexOf(ws):-1;
    if(d.t==='board')send(ws,{t:'board',rows:board()});
    else if(d.t==='cancel'){if(waiting===ws)waiting=null}
    else if(d.t==='queue'&&!m){
      if(!waiting||waiting===ws){waiting=ws;return send(ws,{t:'searching'})}
      const nm={ws:[waiting,ws],ids:[waiting.id,ws.id],ready:[],claim:[],done:false};waiting=null;
      nm.timer=setTimeout(()=>finish(nm,null,'timeout'),GRACE);
      nm.ws.forEach((s,k)=>{s.match=nm;send(s,{t:'faceoff',side:k,you:card(nm.ids[k]),rival:card(nm.ids[1-k])})});
    }
    else if(!m)return;
    else if(d.t==='ready'){m.ready[i]=true;if(m.ready[0]&&m.ready[1]&&!m.started){m.started=true;m.ws.forEach(s=>send(s,{t:'start'}))}}
    else if(d.t==='relay'&&m.started)send(m.ws[1-i],{t:'relay',data:d.data});
    else if(d.t==='over'&&m.started&&(d.winner===0||d.winner===1)){
      m.claim[i]=d.winner;
      if(m.claim[0]!==undefined&&m.claim[1]!==undefined)
        finish(m,m.claim[0]===m.claim[1]?d.winner:null,m.claim[0]===m.claim[1]?(d.ko?'ko':'decision'):'disputed');
    }
  });
  ws.on('close',()=>{
    if(!ws.id)return;online.delete(ws.id);if(waiting===ws)waiting=null;
    const m=ws.match;if(!m)return;
    const i=m.ws.indexOf(ws);m.ws[i]=null;
    finish(m,m.started?1-i:null,m.started?'forfeit':'cancelled'); // quitting mid-fight loses
  });
});
setInterval(()=>wss.clients.forEach(s=>{if(!s.alive)return s.terminate();s.alive=false;s.ping()}),10000);
console.log('Iron Corner server running');
