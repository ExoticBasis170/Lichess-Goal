// Play section: real Lichess games through the Lichess Board API.
// Loaded after the main script, which exposes window.LG.
{
const {S,API,store,esc}=LG,$=id=>document.getElementById(id);
const {Chess,Chessground}=BoardLib;
const SCOPE='board:play';
const MIN=[3,5,8,10,15,20,25,30,45,60,90],INC=[0,1,2,3,5,8,10,15,20,30];
const est=(m,i)=>m*60+i*40;                       // how Lichess decides the speed of a clock
const speedOf=(m,i)=>{const s=est(m,i);return s<180?'bullet':s<480?'blitz':s<1500?'rapid':'classical'};
const PRE={fast:[[3,0],[3,2],[5,0],[5,3]],slow:[[10,0],[10,5],[15,10],[30,0],[30,20]],days:[1,3,7]};
const touch=matchMedia('(pointer:coarse)').matches;
const sleep=ms=>new Promise(r=>setTimeout(r,ms));

let opts={opp:'random',rated:true,level:3,friend:'',m:10,i:0,confirm:'slow',...store.get('r19_play',{})};
let view='goals',games=new Map(),challenges=new Map(),left=new Set(),finished=new Set();
let ev=null,seek=null,G=null,lock=null;

// ---------- Lichess requests ----------
const auth=()=>({Authorization:'Bearer '+S.token});
async function fail(r){
  let m='';try{const j=await r.json();m=typeof j.error==='string'?j.error:Object.values(j.error||j).flat().join(', ')}catch(e){}
  const e=new Error(r.status===429?'Lichess asks for a one-minute break. Try again shortly.':m||'Lichess error '+r.status);e.status=r.status;return e;
}
const body=o=>new URLSearchParams(Object.entries(o).filter(([,v])=>v!=null));
async function call(path,method='GET',data){
  const r=await fetch(API+path,{method,headers:auth(),cache:'no-store',...(data?{body:body(data)}:{})});
  if(!r.ok)throw await fail(r);return r.json().catch(()=>({}));
}
// Reads a newline-delimited JSON stream until it closes. Lichess sends blank lines as a heartbeat;
// with `idle` set, a silent connection is dropped so the caller can reconnect.
async function stream(path,init,ctl,onMsg,{idle=0,onOpen}={}){
  const r=await fetch(API+path,{...init,headers:auth(),signal:ctl.signal,cache:'no-store'});
  if(!r.ok)throw await fail(r);
  onOpen?.();
  const rd=r.body.getReader(),dec=new TextDecoder();let buf='',seen=Date.now();
  const dog=idle?setInterval(()=>{if(Date.now()-seen>idle)ctl.abort()},2000):0;
  try{for(;;){const{done,value}=await rd.read();if(done)break;seen=Date.now();
    buf+=dec.decode(value,{stream:true});const ls=buf.split('\n');buf=ls.pop();
    for(const l of ls)if(l.trim())onMsg(JSON.parse(l))}
    if(buf.trim())onMsg(JSON.parse(buf));
  }finally{clearInterval(dog)}
}

// ---------- Event stream: new games and challenges ----------
const canPlay=()=>!!S.token&&store.get('r19_scope','')===SCOPE;
const isLive=g=>g.speed!=='correspondence';
const overG=()=>!G||G.over;
const liveNow=()=>G&&!G.over&&G.full&&G.full.speed!=='correspondence';
function openEvents(){
  if(ev||!canPlay())return ev?.ready;
  const me=ev={dead:false};me.ready=new Promise(res=>me.open=res);
  (async()=>{let wait=2000;
    while(!me.dead){
      const t0=Date.now();me.ctl=new AbortController();
      try{await stream('/api/stream/event',{},me.ctl,onEvent,{idle:25000,onOpen:()=>{me.open();me.up=true}})}
      catch(e){if(me.dead)return;if(e.status===401){note('Your Lichess sign-in expired. Sign out and sign in again.');return}if(e.status===429)wait=60000}
      me.up=false;if(me.dead)return;
      wait=Date.now()-t0>30000?1000:Math.min(wait*1.7,60000);
      await sleep(wait);
      if(!me.dead)syncGames();
    }})();
  return me.ready;
}
function closeEvents(){if(ev){ev.dead=true;ev.ctl?.abort();ev=null}}
function onEvent(m){
  if(m.type==='gameStart')onGame(m.game);
  else if(m.type==='gameFinish'){const id=m.game.gameId;finished.add(id);games.delete(id);
    if(G?.id===id){G.diff=m.game.ratingDiff;drawGame()}drawLobby()}
  else if(m.type==='challenge'){const c=m.challenge;if(c.destUser?.id===S.user.toLowerCase()&&c.status==='created')challenges.set(c.id,c);drawLobby()}
  else if(m.type==='challengeCanceled'||m.type==='challengeDeclined'){challenges.delete(m.challenge.id);drawLobby()}
}
// Lichess re-announces EVERY ongoing game each time the stream connects. Only a game with a running
// clock may take over the screen; correspondence games just go in the list, so they never block a new game.
function onGame(g){
  if(finished.has(g.gameId))return;
  // Not every Lichess reply says whether this page may play the game, so apply Lichess's own rule.
  g.compat??={board:['rapid','classical','correspondence'].includes(g.speed)||g.speed==='blitz'&&['ai','friend','api'].includes(g.source)};
  if(seek?.challenge===g.gameId)seek.done=true;          // accepted: must not be cancelled any more
  games.set(g.gameId,g);challenges.delete(g.gameId);
  if(isLive(g)&&g.compat?.board!==false&&!left.has(g.gameId)&&G?.id!==g.gameId&&!liveNow()){stopSeek();openGame(g.gameId)}
  drawLobby();
}
async function syncGames(){
  try{const j=await call('/api/account/playing?nb=50');const ids=new Set(j.nowPlaying.map(g=>g.gameId));
    for(const id of games.keys())if(!ids.has(id))games.delete(id);
    j.nowPlaying.forEach(g=>onGame({...games.get(g.gameId),...g}));drawLobby()}catch(e){}
}

// ---------- Finding a game ----------
function note(t){$('pNote').textContent=t||''}
function stopSeek(){if(!seek)return;const s=seek;seek=null;s.dead=true;s.ctl?.abort();
  if(s.challenge&&!s.done)call('/api/challenge/'+s.challenge+'/cancel','POST').catch(()=>{});
  document.title='Lichess Goals';drawLobby()}
async function start(t){          // t: {m,i}, {days} or {unl:true} for no clock at all
  if(liveNow()){note('Finish your current game first.');return}
  stopSeek();note('');
  const who=opts.opp,name=opts.friend.trim();
  if(who==='friend'&&!name){note('Type your friend’s Lichess username first.');$('pFriend').focus();return}
  if(t.unl&&who==='random'){note('Unlimited games are only possible against a friend or the computer.');return}
  const slow=t.days||t.unl;
  if(!slow&&est(t.m,t.i)<(who==='random'?480:180)){note(who==='random'?'Too fast: against random players Lichess only allows 8 minutes or longer here.':'Too fast: the minimum here is 3+0.');return}
  opts.last=t;save();
  const s=seek={t,who,name,at:Date.now(),ctl:new AbortController()};drawLobby();
  const stale=()=>seek!==s;
  try{
    await Promise.race([openEvents(),sleep(6000)]);if(stale())return;
    if(who==='ai'){
      const g=await call('/api/challenge/ai','POST',{level:opts.level,color:'random',...(slow?{days:t.days}:{'clock.limit':t.m*60,'clock.increment':t.i})});
      if(stale())return;seek=null;openGame(g.id);drawLobby();return;
    }
    if(who==='friend'){
      const p='/api/challenge/'+encodeURIComponent(name);
      if(slow){await call(p,'POST',{rated:opts.rated&&!t.unl,days:t.days});   // Lichess has no rated unlimited games
        if(stale())return;seek=null;note('Challenge sent to '+name+'. It shows up under “Ongoing games” once accepted.');drawLobby();return}
      let res='';
      await stream(p,{method:'POST',body:body({rated:opts.rated,'clock.limit':t.m*60,'clock.increment':t.i,keepAliveStream:true})},s.ctl,m=>{const c=m.challenge||m;if(c.id)s.challenge=c.id;if(m.done){res=m.done;s.done=true}});
      if(stale())return;
      if(res==='accepted'){seek=null;openGame(s.challenge);drawLobby();return}
      seek=null;note(res==='declined'?name+' declined.':'The challenge ended without a game.');drawLobby();return;
    }
    if(t.days){await call('/api/board/seek','POST',{rated:opts.rated,days:t.days});if(stale())return;seek=null;
      note('Request posted. The game shows up under “Ongoing games” when someone joins.');drawLobby();return}
    // Real-time: the search lasts as long as this connection stays open.
    while(!stale()&&Date.now()-s.at<6e5){
      try{await stream('/api/board/seek',{method:'POST',body:body({rated:opts.rated,time:t.m,increment:t.i})},s.ctl,()=>{})}
      catch(e){if(e.status!==429||s.again)throw e;s.again=true;await sleep(4000);continue}   // previous search still closing
      for(let k=0;k<2&&!stale();k++){await sleep(1500);if(!stale())await syncGames()}   // closed = paired or expired
    }
    if(!stale()){stopSeek();note('No opponent found in 10 minutes.')}
  }catch(e){if(!stale()){stopSeek();note(e.name==='TypeError'?'Connection lost. Try again.':e.message)}}
}

// ---------- Lobby ----------
const save=()=>store.set('r19_play',opts);
const label=t=>t.unl?'Unlimited':t.days?t.days+(t.days>1?' days':' day'):t.m+'+'+t.i;
function drawLobby(){
  if(view!=='play')return;
  $('pAuth').hidden=canPlay();$('pMain').hidden=!canPlay();
  $('pLobby').hidden=!!G;$('pGame').hidden=!G;
  if(!canPlay()||G)return;
  $('pSeek').hidden=!seek;$('pPick').hidden=!!seek;
  if(seek){$('pSeekT').textContent=seek.who==='friend'?`Waiting for ${seek.name} · ${label(seek.t)}`:seek.who==='ai'?'Starting game…':`Looking for an opponent · ${label(seek.t)}`;
    document.title='Searching… '+label(seek.t)}
  document.querySelectorAll('#pOpp button').forEach(b=>{const on=b.dataset.v===opts.opp;b.classList.toggle('on',on);b.setAttribute('aria-pressed',on)});
  $('pFriend').hidden=opts.opp!=='friend';$('pLevelL').hidden=opts.opp!=='ai';$('pRatedL').hidden=opts.opp==='ai';
  $('pFast').hidden=opts.opp!=='random';
  const tile=(t,l)=>`<button data-t='${JSON.stringify(t)}'><b>${label(t)}</b><span>${l}</span></button>`;
  $('pTiles').innerHTML=[...(opts.opp==='random'?[]:PRE.fast),...PRE.slow].map(([m,i])=>tile({m,i},LG.cap(speedOf(m,i)))).join('')+PRE.days.map(d=>tile({days:d},'per move')).join('')+(opts.opp==='random'?'':tile({unl:true},opts.opp==='ai'?'no clock':'no clock · casual').replace('<b>','<b class="w">'));
  const cs=[...challenges.values()];
  $('pCh').hidden=!cs.length;
  $('pChL').innerHTML=cs.map(c=>`<div class="prow"><span class="sp"><b>${esc(c.challenger?.name||'Anonymous')}</b> ${esc(c.challenger?.rating??'')} · ${esc(c.timeControl?.show||(c.timeControl?.daysPerTurn?c.timeControl.daysPerTurn+' days':'no clock'))} · ${c.rated?'rated':'casual'}${c.variant?.key!=='standard'?' · '+esc(c.variant?.name):''}</span><button class="s g" data-acc="${esc(c.id)}">Accept</button><button class="s" data-dec="${esc(c.id)}">Decline</button></div>`).join('');
  const gs=[...games.values()].sort((a,b)=>isLive(b)-isLive(a)||!!b.isMyTurn-!!a.isMyTurn);
  $('pOn').hidden=!gs.length;
  $('pOnL').innerHTML=gs.map(g=>{const ok=g.compat?.board!==false&&['standard','fromPosition'].includes(g.variant?.key);
    return`<div class="prow"><span class="sp"><b>${esc(g.opponent?.username||'Opponent')}</b> ${esc(g.opponent?.rating??'')} · ${esc(g.speed)}${g.isMyTurn?' · <span class="pos">your turn</span>':''}</span>${ok?`<button class="s ${isLive(g)?'g':''}" data-open="${esc(g.gameId)}">${isLive(g)?'Return':'Open'}</button>`:`<a href="https://lichess.org/${esc(g.fullId||g.gameId)}" target="_blank" rel="noopener">On Lichess</a>`}</div>`}).join('');
}

// ---------- Game ----------
function openGame(id){
  if(G?.id===id)return;
  closeGame(true);note('');
  const g=G={id,moves:[],ctl:null,over:false};
  if(view!=='play')setView('play');
  $('gMsg').textContent='Loading game…';$('gBoard').innerHTML='';$('gMoves').textContent='';
  for(const x of['gTop','gBot'])$(x).innerHTML='';$('gBtns').innerHTML='';$('gConfirm').hidden=true;
  drawLobby();$('pGame').scrollIntoView({block:'start'});
  (async()=>{let wait=1000;
    while(G===g&&!g.over){
      g.ctl=new AbortController();const t0=Date.now();
      try{await stream('/api/board/game/stream/'+id,{},g.ctl,m=>{if(G===g)onMsg(g,m)},{idle:25000})}
      catch(e){if(G!==g)return;
        if(e.status&&e.status!==429&&e.status<500){g.over=true;g.err=e.message;drawGame();return}
        if(e.status===429)wait=60000}
      if(G!==g||g.over)return;
      $('gMsg').textContent='Reconnecting…';
      wait=Date.now()-t0>10000?500:Math.min(wait*1.7,60000);await sleep(wait);
    }})();
}
function closeGame(silent){
  if(!G)return;const g=G;G=null;g.ctl?.abort();g.ground?.destroy();clearInterval(g.tick);
  lock?.release().catch(()=>{});lock=null;$('gPromo').hidden=true;
  if(!silent){if(!g.over&&g.full)left.add(g.id);drawLobby();syncGames()}
}
function onMsg(g,m){
  if(m.type==='gameFull'){
    g.full=m;g.me=m.black?.id===S.user.toLowerCase()?'black':'white';
    if(!['standard','fromPosition'].includes(m.variant.key)){g.over=true;g.err='This variant can only be played on Lichess.';drawGame();return}
    if(!g.ground)mountBoard(g);
    onState(g,m.state);
  }else if(m.type==='gameState')onState(g,m);
  else if(m.type==='opponentGone'){g.gone=m.gone?Date.now()+(m.claimWinInSeconds??0)*1000:0;drawGame()}
}
function onState(g,s){
  const before=g.moves.length;
  g.st=s;g.at=Date.now();g.moves=s.moves?s.moves.split(' '):[];
  if(g.pend&&g.moves.length!==g.pend.n)g.pend=null;
  const was=g.over;g.over=!['created','started'].includes(s.status);if(g.over)g.stage=null;
  if(g.moves.length!==before||!g.ch||g.over)$('gPromo').hidden=true;
  if(g.moves.length!==before)g.view=g.stage=null;        // a new move brings you back to the live position
  place(g);drawGame();
  if(!g.over&&turnOf(g)===g.me&&!g.pend&&!g.stage)g.ground.playPremove();
  if(g.over&&!was){finished.add(g.id);games.delete(g.id);g.ground.cancelPremove();lock?.release().catch(()=>{});lock=null;
    if(g.moves.length>1&&g.full.rated)setTimeout(()=>LG.loadAll().then(LG.render).catch(()=>{}),3000)}
}
const uciMove=(ch,u)=>ch.move({from:u.slice(0,2),to:u.slice(2,4),promotion:u[4]});
function position(g,n=Infinity){        // n: stop after that many half-moves
  const f=g.full.initialFen,ch=f&&f!=='startpos'?new Chess(f):new Chess();
  for(const u of line(g).slice(0,n))uciMove(ch,u);
  return ch;
}
// stage: a move shown on the board that waits for Confirm; pend: a move already sent to Lichess
const line=g=>{const x=g.pend||g.stage;return x?[...g.moves,x.uci]:g.moves};
const turnOf=g=>(g.moves.length+(g.pend?1:0)+(firstBlack(g)?1:0))%2?'black':'white';   // ignores a staged move
const asks=g=>opts.confirm==='all'||opts.confirm==='slow'&&g.full.speed==='correspondence';
const shown=g=>g.view??line(g).length;
// The board drops arrows and circles whenever it is given a position, so hand them back if nothing moved
function setBoard(g,c){if(c.fen===g.fen)c.drawable={shapes:g.ground.state.drawable.shapes};g.fen=c.fen;g.ground.set(c)}
function place(g){
  if(g.view!=null){                     // looking back: show the old position, no moving
    g.ch=position(g);const c=position(g,g.view),u=line(g)[g.view-1];
    g.ground.cancelPremove();
    setBoard(g,{fen:c.fen(),turnColor:c.turn()==='w'?'white':'black',check:c.isCheck(),lastMove:u?[u.slice(0,2),u.slice(2,4)]:undefined,
      movable:{color:undefined,dests:new Map()},premovable:{enabled:false}});return}
  const ch=g.ch=position(g),last=line(g).at(-1),turn=ch.turn()==='w'?'white':'black',dests=new Map();
  if(turn===g.me)for(const m of ch.moves({verbose:true}))dests.set(m.from,[...(dests.get(m.from)||[]),m.to]);
  setBoard(g,{fen:ch.fen(),turnColor:turn,check:ch.isCheck(),lastMove:last?[last.slice(0,2),last.slice(2,4)]:undefined,
    premovable:{enabled:!g.stage&&g.full.speed!=='correspondence'},movable:{color:g.over?undefined:g.me,dests}});
}
function goTo(n){
  const g=G;if(!g?.ground||!g.st)return;const len=line(g).length;n=Math.max(0,Math.min(len,n));
  if(n===shown(g))return;
  $('gPromo').hidden=true;g.view=n===len?null:n;place(g);drawMoves(g);
}
function step(a){const g=G;if(!g?.st)return;
  if(a==='flip')return g.ground?.toggleOrientation();
  goTo({first:0,prev:shown(g)-1,next:shown(g)+1,last:Infinity}[a])}
// Material difference: equal trades cancel out, each side shows only what it has more of
const PIECES=[['q','queen',9],['r','rook',5],['b','bishop',3],['n','knight',3],['p','pawn',1]];
function drawMaterial(g){
  const n={};for(const c of position(g,shown(g)).fen().split(' ')[0])n[c]=(n[c]||0)+1;
  const d=PIECES.map(([k,name,v])=>({name,v,n:(n[k.toUpperCase()]||0)-(n[k]||0)})),score=d.reduce((a,x)=>a+x.n*x.v,0);
  for(const[id,c]of[['mTop',g.me==='white'?'black':'white'],['mBot',g.me]]){
    const el=$(id);if(!el)continue;const s=c==='white'?1:-1,up=d.filter(x=>x.n*s>0),other=c==='white'?'black':'white';
    el.innerHTML=up.map(x=>`<span class="grp">${`<piece class="${x.name} ${other}"></piece>`.repeat(x.n*s)}</span>`).join('')+(score*s>0?`<b>+${score*s}</b>`:'');
    el.setAttribute('aria-label',up.length?'Ahead by '+up.map(x=>x.n*s+' '+x.name).join(', '):'');
  }
}
function drawMoves(g){
  drawMaterial(g);
  const hist=g.ch.history(),off=firstBlack(g)?1:0,at=shown(g),box=$('gMoves');
  box.innerHTML=hist.map((x,i)=>((i+off)%2===0?`<i>${(i+off)/2+1}.</i>`:'')+`<button data-ply="${i+1}" class="${i+1===at?'now':''}">${esc(x)}</button>`).join('');
  const el=box.querySelector('.now');
  if(el){box.scrollLeft=el.offsetLeft-box.clientWidth/2;box.scrollTop=el.offsetTop-box.clientHeight/2}else box.scrollLeft=box.scrollTop=0;
  for(const b of document.querySelectorAll('#gNav [data-n]'))b.disabled=b.dataset.n==='flip'?false:['first','prev'].includes(b.dataset.n)?at<=0:at>=hist.length;
  $('gLive').hidden=g.view==null||g.over;
}
function mountBoard(g){
  const el=document.createElement('div');$('gBoard').replaceChildren(el);
  g.ground=Chessground(el,{orientation:g.me,coordinates:true,autoCastle:true,animation:{duration:180},highlight:{lastMove:true,check:true},
    premovable:{enabled:g.full.speed!=='correspondence'},drawable:{enabled:true},
    movable:{free:false,color:g.me,showDests:true,events:{after:(a,b,meta)=>userMove(g,a,b,meta)}}});
  if(g.full.speed!=='correspondence'){g.tick=setInterval(()=>clocks(g),100);
    navigator.wakeLock?.request('screen').then(l=>{if(G===g&&!g.over)lock=l;else l.release()}).catch(()=>{})}
}
function userMove(g,a,b,meta){
  const promo=g.ch.moves({verbose:true}).some(m=>m.from===a&&m.to===b&&m.promotion);
  if(!promo)return meta?.premove?send(g,a+b):choose(g,a+b);
  if(meta?.premove)return send(g,a+b+'q');
  const n=g.moves.length;
  $('gPromo').innerHTML=['queen','knight','rook','bishop'].map(p=>`<button data-p="${p==='knight'?'n':p[0]}" aria-label="${p}"><span class="cg-wrap"><piece class="${p} ${g.me}"></piece></span></button>`).join('');
  $('gPromo').hidden=false;
  $('gPromo').onclick=e=>{$('gPromo').hidden=true;const p=e.target.closest('[data-p]');if(G!==g||g.moves.length!==n)return;p?choose(g,a+b+p.dataset.p):place(g)};
}
function choose(g,uci){if(!asks(g))return send(g,uci);g.view=null;g.stage={uci};place(g);drawGame()}
function confirmMove(yes){const g=G,x=g?.stage;if(!x)return;g.stage=g.view=null;if(yes)return send(g,x.uci);place(g);drawGame()}
async function send(g,uci){
  g.view=g.stage=null;const p=g.pend={uci,n:g.moves.length,at:Date.now()};place(g);drawGame();
  try{await call(`/api/board/game/${g.id}/move/${uci}`,'POST');if(g.full.speed==='correspondence')await syncGames();if(G===g&&!g.over)drawGame()}
  catch(e){if(G!==g||g.pend!==p)return;g.pend=null;place(g);drawGame();$('gMsg').textContent=e.status?e.message:'Move not sent: connection lost.';if(!e.status)g.ctl.abort()}
}
function left_(g,c){           // milliseconds left for a colour right now
  const s=g.st,t=c==='white'?s.wtime:s.btime,turn=g.moves.length%2===(firstBlack(g)?1:0)?'white':'black';
  if(g.over||turn!==c||t>=2147483647)return t;           // no clock
  if(g.full.speed!=='correspondence'&&g.moves.length<2)return t;
  return Math.max(0,t-((g.pend?g.pend.at:Date.now())-g.at));
}
const firstBlack=g=>g.full.initialFen!=='startpos'&&g.full.initialFen.split(' ')[1]==='b';
function fmt(ms){
  if(ms>=2147483647)return'∞';
  const s=Math.floor(ms/1000),d=Math.floor(s/86400),h=Math.floor(s/3600),p=n=>String(n).padStart(2,'0');
  if(d)return d+'d '+Math.floor(s%86400/3600)+'h';
  if(h)return h+':'+p(Math.floor(s%3600/60))+':'+p(s%60);
  return Math.floor(s/60)+':'+p(s%60)+(s<10?'.'+Math.floor(ms%1000/100):'');
}
function clocks(g){
  if(G!==g||!g.st)return;
  const opp=g.me==='white'?'black':'white',turn=turnOf(g);
  for(const[id,c]of[['cTop',opp],['cBot',g.me]]){const el=$(id);if(!el)continue;const ms=left_(g,c);el.textContent=fmt(ms);
    el.classList.toggle('run',!g.over&&turn===c);el.classList.toggle('low',g.full.speed!=='correspondence'&&ms<20000)}
  const gone=$('gClaim');if(gone&&g.gone){const w=Math.ceil((g.gone-Date.now())/1000);gone.disabled=w>0;gone.textContent=w>0?`Opponent left · claim win in ${w}s`:'Claim win'}
}
function outcome(g){
  const s=g.st.status,w=g.st.winner;
  if(s==='aborted'||s==='noStart')return['','Game aborted'];
  const why={mate:'checkmate',resign:'resignation',outoftime:'time',timeout:'opponent left',stalemate:'stalemate',draw:'',cheat:'cheat detected'}[s]??'';
  const t=w?(w===g.me?['pos','You won']:['neg','You lost']):['','Draw'];
  const y=s==='timeout'&&w!==g.me?'you left the game':why;
  return[t[0],t[1]+(y?' · '+y:'')];
}
function drawGame(){
  const g=G;if(!g)return;
  if(g.err){$('gMsg').textContent=g.err;$('gBtns').innerHTML=`<a href="https://lichess.org/${esc(g.id)}" target="_blank" rel="noopener">Open on Lichess</a>`;return}
  if(!g.st)return;
  const opp=g.me==='white'?'black':'white',s=g.st,o=opp[0],m=g.me[0];
  const who=(c,id)=>{const p=g.full[c]||{};return`<span class="sp"><b>${p.aiLevel?'Computer level '+esc(p.aiLevel):(p.title?esc(p.title)+' ':'')+esc(p.name||'Anonymous')}</b> <span class="mute">${esc(p.rating??'')}${p.provisional?'?':''}</span>${c===g.me&&g.diff!=null?` <span class="${g.diff>=0?'pos':'neg'}">${g.diff>=0?'+':''}${esc(g.diff)}</span>`:''}<span class="mat cg-wrap" role="img" id="${id==='cTop'?'mTop':'mBot'}"></span></span><span class="clk" id="${id}"></span>`};
  $('gTop').innerHTML=who(opp,'cTop');$('gBot').innerHTML=who(g.me,'cBot');
  drawMoves(g);
  $('gConfirm').hidden=!g.stage;if(g.stage)$('gYes').textContent='Confirm '+g.ch.history().at(-1);
  const B=(a,t,c='')=>`<button class="s ${c}" data-a="${a}">${t}</button>`;
  const nextBtn=()=>nextGame()?B('next','Next game: your turn',g.over?'':'g'):'';
  if(g.over){const[c,t]=outcome(g);$('gMsg').innerHTML=`<span class="verdict ${c}">${esc(t)}</span>`;
    $('gBtns').innerHTML=(opts.last&&g.full.speed!=='correspondence'?B('again','New '+label(opts.last)+' game','g'):'')+nextBtn()+`<a href="https://lichess.org/${esc(g.id)}/${g.me}" target="_blank" rel="noopener">Review on Lichess</a>`;
  }else{
    const mine=turnOf(g)===g.me;
    $('gMsg').textContent=s[o+'draw']?'Your opponent offers a draw.':s[o+'takeback']?'Your opponent asks to take a move back.':(mine?'Your turn':'Opponent’s turn')+(s[m+'draw']?' · draw offered':'')+(g.full.speed!=='correspondence'&&g.moves.length<2&&mine?' · play soon or the game is aborted':'');
    $('gBtns').innerHTML=(s[o+'draw']?B('draw/yes','Accept draw','g')+B('draw/no','Decline'):s[o+'takeback']?B('takeback/yes','Allow','g')+B('takeback/no','Decline'):'')
      +(g.gone?'<button class="s g" id="gClaim" data-a="claim-victory"></button>':'')
      +(g.moves.length<2?B('abort','Abort'):(s[o+'draw']||s[m+'draw']?'':B('draw/yes','Offer draw'))+B('resign','Resign'))
      +nextBtn();
  }
  clocks(g);
}

// Another correspondence game waiting for a move, offered once this one isn't
const nextGame=()=>{if(!G||!G.over&&(G.full?.speed!=='correspondence'||!G.st||turnOf(G)===G.me))return null;
  return[...games.values()].find(x=>x.gameId!==G.id&&x.isMyTurn&&!isLive(x)&&['standard','fromPosition'].includes(x.variant?.key))};

// ---------- View switching and events ----------
function setView(v){
  view=v;$('goalsView').hidden=v!=='goals';$('playView').hidden=v!=='play';
  document.querySelectorAll('#views button').forEach(b=>b.classList.toggle('on',b.dataset.v===v));
  if(v==='play'){if(canPlay()){openEvents();syncGames()}drawLobby()}
  else{if(!seek&&!liveNow())closeEvents();LG.render()}
}
$('views').onclick=e=>{const b=e.target.closest('[data-v]');if(!b)return;
  if(b.dataset.v==='play'&&view==='play'&&G){closeGame();scrollTo({top:0});return}   // Play again = back to the game list
  setView(b.dataset.v)};
$('gBack').onclick=()=>closeGame();
$('gNav').onclick=e=>{const b=e.target.closest('[data-n]');if(b)step(b.dataset.n)};
$('gYes').onclick=()=>confirmMove(true);$('gNo').onclick=()=>confirmMove(false);
document.querySelectorAll('.cfm').forEach(x=>{x.value=opts.confirm;x.onchange=()=>{opts.confirm=x.value;save();document.querySelectorAll('.cfm').forEach(y=>y.value=x.value)}});
$('gLive').onclick=()=>goTo(Infinity);
$('gMoves').onclick=e=>{const b=e.target.closest('[data-ply]');if(b)goTo(+b.dataset.ply)};
document.addEventListener('keydown',e=>{
  if(view!=='play'||!G||e.ctrlKey||e.metaKey||e.altKey||/^(INPUT|SELECT|TEXTAREA)$/.test(e.target.tagName))return;
  if(G.stage&&(e.key==='Escape'||e.key==='Enter'&&e.target.tagName!=='BUTTON')){e.preventDefault();confirmMove(e.key==='Enter');return}
  const a={ArrowLeft:'prev',ArrowRight:'next',ArrowUp:'first',ArrowDown:'last',f:'flip'}[e.key];if(a){e.preventDefault();step(a)}});
$('pAllow').onclick=$('toPlay').onclick=()=>{store.set('r19_goplay',true);LG.startOAuth()};
$('pOpp').onclick=e=>{const b=e.target.closest('[data-v]');if(b){opts.opp=b.dataset.v;save();note('');drawLobby()}};
$('pTiles').onclick=e=>{const b=e.target.closest('[data-t]');if(b)start(JSON.parse(b.dataset.t))};
$('pGo').onclick=()=>start({m:+$('pM').value,i:+$('pI').value});
$('pCancel').onclick=()=>stopSeek();
$('pRated').onchange=e=>{opts.rated=e.target.checked;save()};
$('pLevel').onchange=e=>{opts.level=+e.target.value;save()};
$('pFriend').oninput=e=>{opts.friend=e.target.value;save()};
$('pM').onchange=$('pI').onchange=()=>{opts.m=+$('pM').value;opts.i=+$('pI').value;save()};
$('pChL').onclick=async e=>{const a=e.target.dataset.acc,d=e.target.dataset.dec,id=a||d;if(!id)return;
  if(a)stopSeek();
  try{await call(`/api/challenge/${id}/${a?'accept':'decline'}`,'POST')}catch(x){note(x.message)}
  challenges.delete(id);drawLobby();if(a)syncGames()};
$('pOnL').onclick=e=>{const id=e.target.dataset.open;if(id){stopSeek();left.delete(id);openGame(id)}};
$('gBtns').onclick=async e=>{const b=e.target.closest('[data-a]'),g=G;if(!b||!g)return;const a=b.dataset.a;
  if(a==='next'){const x=nextGame();if(x)openGame(x.gameId);return}
  if(a==='again'){closeGame(true);return start(opts.last)}
  if(a==='resign'&&!b.dataset.sure){b.dataset.sure=1;b.textContent='Tap again to resign';b.classList.add('neg');setTimeout(()=>{if(b.isConnected){delete b.dataset.sure;b.textContent='Resign';b.classList.remove('neg')}},4000);return}
  try{await call(`/api/board/game/${g.id}/${a}`,'POST')}catch(x){if(G===g)$('gMsg').textContent=x.message}};
document.addEventListener('visibilitychange',()=>{
  if(document.visibilityState==='hidden'){
    // A phone freezes the page in the background: being paired there would forfeit the game.
    if(touch&&seek&&seek.who!=='ai'&&!seek.t.days&&!seek.t.unl){stopSeek();note('Search stopped because you left the page.')}
    return}
  if(view!=='play'||!canPlay())return;
  ev?.ctl?.abort();if(G&&!G.over)G.ctl?.abort();     // connections may be dead after sleep: reconnect now
  if(liveNow())navigator.wakeLock?.request('screen').then(l=>lock=l).catch(()=>{});
  syncGames();
});

const sel=(a,v)=>a.map(x=>`<option ${x===v?'selected':''}>${x}</option>`).join('');
$('pM').innerHTML=sel(MIN,opts.m);$('pI').innerHTML=sel(INC,opts.i);$('pLevel').innerHTML=sel([1,2,3,4,5,6,7,8],opts.level);
$('pRated').checked=opts.rated;$('pFriend').value=opts.friend;

window.LGPlay={
  busy:()=>!!seek||!!liveNow(),
  sync(){                       // called after sign-in and sign-out
    const on=!!S.token&&!!S.user;$('views').hidden=!on;$('toPlay').hidden=on||!S.user||!LG.canOAuth;
    if(!on){stopSeek();closeGame(true);closeEvents();games.clear();challenges.clear();view='goals';$('goalsView').hidden=false;$('playView').hidden=true;
      document.querySelectorAll('#views button').forEach(b=>b.classList.toggle('on',b.dataset.v==='goals'))}
    else if(store.get('r19_goplay',false)){store.set('r19_goplay',false);setView('play')}
  }
};
LGPlay.sync();
}
