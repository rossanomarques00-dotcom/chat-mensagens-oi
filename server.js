const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const multer = require('multer');

const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const UPLOAD_DIR = path.join(DATA_DIR, 'uploads');
const DATA_FILE = path.join(DATA_DIR, 'chat-data.json');
const MAX_UPLOAD_GB = Number(process.env.MAX_UPLOAD_GB || 10);
const MAX_UPLOAD_BYTES = Math.max(1, MAX_UPLOAD_GB) * 1024 * 1024 * 1024;
const CHUNK_SIZE = Math.max(1, Number(process.env.UPLOAD_CHUNK_MB || 8)) * 1024 * 1024;
const uploadSessions = new Map();
const MAX_CLIENTS = Number(process.env.MAX_CLIENTS || 1000);
fs.mkdirSync(UPLOAD_DIR, { recursive: true });

function loadDB() {
  try {
    const d = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    return { users:d.users||{}, messages:d.messages||[], groups:d.groups||{}, channels:d.channels||{}, statuses:d.statuses||{} };
  } catch { return { users:{}, messages:[], groups:{}, channels:{}, statuses:{} }; }
}
let db = loadDB();
let saveQueue = Promise.resolve();
function saveDB() {
  saveQueue = saveQueue.then(async()=>{
    const tmp = DATA_FILE+'.tmp';
    await fs.promises.writeFile(tmp, JSON.stringify(db), 'utf8');
    await fs.promises.rename(tmp, DATA_FILE);
  }).catch(e=>console.error('DB save error:',e.message));
  return saveQueue;
}
const app = express();
app.disable('x-powered-by');
app.use(express.json({limit:'1mb'}));
app.use('/uploads', express.static(UPLOAD_DIR, { maxAge:'7d', immutable:true }));
app.get('/', (_q,r)=>r.json({service:'CHAT-OI Server',status:'online',version:'2.0.0',users:Object.keys(db.users).length,groups:Object.keys(db.groups).length,channels:Object.keys(db.channels).length,uptime_seconds:Math.floor(process.uptime())}));
app.get('/health', (_q,r)=>r.json({ok:true,service:'CHAT-OI',time:new Date().toISOString(),uploads:{max_file_bytes:MAX_UPLOAD_BYTES,chunk_bytes:CHUNK_SIZE}}));

function safeOriginalName(name) {
  const base = path.basename(String(name || 'ficheiro')).replace(/[\\/\\0-\\r\\n]/g, '_').slice(0, 180);
  return base || 'ficheiro';
}
function publicFile(filename, name, mime, size) {
  return { id:path.basename(filename), name:safeOriginalName(name), type:String(mime||'application/octet-stream').slice(0,120), size:Number(size)||0, url:'/uploads/'+encodeURIComponent(path.basename(filename)) };
}
function checkUploadTarget(code, body) {
  const kind = String(body.conversationType || 'private');
  if (kind === 'private') {
    const to = normalizeCode(body.toCode || '');
    if (!validCode(to) || !db.users[to]) return {error:'Destinatário não encontrado.'};
    return {kind,to};
  }
  if (kind === 'group') {
    const id = clean(body.groupId || body.toCode || '', 40), group = db.groups[id];
    if (!group || !group.members.includes(code)) return {error:'Não pertences a este grupo.'};
    return {kind,groupId:id};
  }
  if (kind === 'channel') {
    const id = clean(body.channelId || body.toCode || '', 40), channel = db.channels[id];
    if (!channel || channel.owner !== code) return {error:'Só o administrador do canal pode publicar anexos.'};
    return {kind,channelId:id};
  }
  return {error:'Tipo de conversa inválido.'};
}
function authUpload(req, res) {
  const code = normalizeCode(req.header('x-chat-code'));
  if (!validCode(code) || !db.users[code]) { res.status(401).json({error:'Conta não reconhecida. Liga-te ao CHAT-OI primeiro.'}); return null; }
  return code;
}

// Compatibilidade com a versão antiga do site. O limite é configurável por MAX_UPLOAD_GB.
const storage = multer.diskStorage({
  destination: (_req,_file,cb)=>cb(null,UPLOAD_DIR),
  filename: (_req,file,cb)=>cb(null, crypto.randomUUID()+path.extname(safeOriginalName(file.originalname)).slice(0,12).toLowerCase())
});
const upload = multer({storage, limits:{fileSize:MAX_UPLOAD_BYTES, files:5}});
app.post('/api/upload', (req,res,next)=>{
  const code=authUpload(req,res); if(!code)return;
  upload.array('files',5)(req,res,err=>{
    if(err){const status=err.code==='LIMIT_FILE_SIZE'?413:400;return res.status(status).json({error:err.code==='LIMIT_FILE_SIZE'?`O ficheiro ultrapassa o limite configurado de ${MAX_UPLOAD_GB} GB.`:'Falha ao receber o ficheiro: '+err.message});}
    next();
  });
}, async (req,res)=>{
  const code=normalizeCode(req.header('x-chat-code'));
  const target=checkUploadTarget(code,req.body||{});
  if(target.error){for(const f of(req.files||[]))fs.unlink(f.path,()=>{});return res.status(400).json({error:target.error});}
  const files=(req.files||[]).map(f=>publicFile(f.filename,f.originalname,f.mimetype,f.size));
  if(!files.length)return res.status(400).json({error:'Nenhum ficheiro foi recebido.'});
  res.json({ok:true,files,fromCode:code,...target});
});

// Envio em partes (chunks): permite ficheiros grandes sem manter 1 GB na memória.
app.post('/api/upload/init', express.json({limit:'32kb'}), (req,res)=>{
  const code=authUpload(req,res); if(!code)return;
  const name=safeOriginalName(req.body?.name), size=Number(req.body?.size), type=String(req.body?.type||'application/octet-stream');
  if(!Number.isSafeInteger(size)||size<0)return res.status(400).json({error:'Tamanho do ficheiro inválido.'});
  if(size>MAX_UPLOAD_BYTES)return res.status(413).json({error:`O ficheiro excede o limite configurado de ${MAX_UPLOAD_GB} GB.`});
  const target=checkUploadTarget(code,req.body||{}); if(target.error)return res.status(400).json({error:target.error});
  const uploadId=crypto.randomUUID(), dir=path.join(UPLOAD_DIR,'.chunks',uploadId);
  try{fs.mkdirSync(dir,{recursive:true});}catch(e){return res.status(500).json({error:'Não foi possível preparar o envio.'});}
  const totalChunks=Math.max(1,Math.ceil(size/CHUNK_SIZE));
  uploadSessions.set(uploadId,{code,name,size,type,dir,totalChunks,target,createdAt:Date.now(),received:new Set()});
  res.json({ok:true,uploadId,chunkSize:CHUNK_SIZE,totalChunks});
});
app.put('/api/upload/chunk/:uploadId/:index', (req,res)=>{
  const code=authUpload(req,res); if(!code)return;
  const session=uploadSessions.get(String(req.params.uploadId));
  if(!session||session.code!==code)return res.status(404).json({error:'Envio não encontrado ou expirado.'});
  const index=Number(req.params.index);
  if(!Number.isInteger(index)||index<0||index>=session.totalChunks)return res.status(400).json({error:'Número de parte inválido.'});
  if(session.received.has(index))return res.json({ok:true,index,alreadyReceived:true});
  const expected=index===session.totalChunks-1?session.size-index*CHUNK_SIZE:CHUNK_SIZE;
  const declared=Number(req.headers['content-length']||0);
  if(declared&&declared!==expected)return res.status(400).json({error:'Tamanho da parte não corresponde ao esperado.'});
  const partPath=path.join(session.dir,String(index)+'.part');
  let received=0, failed=false;
  const out=fs.createWriteStream(partPath,{flags:'wx'});
  req.on('data',chunk=>{received+=chunk.length;if(received>expected&&!failed){failed=true;req.destroy(new Error('Parte demasiado grande'));}});
  out.on('error',()=>{if(!res.headersSent)res.status(500).json({error:'Falha ao guardar uma parte do ficheiro.'});});
  out.on('finish',()=>{
    if(received!==expected){fs.unlink(partPath,()=>{});return res.status(400).json({error:'A parte chegou incompleta.'});}
    session.received.add(index);res.json({ok:true,index,receivedChunks:session.received.size,totalChunks:session.totalChunks});
  });
  req.pipe(out);
});
app.post('/api/upload/:uploadId/complete', express.json({limit:'16kb'}), async (req,res)=>{
  const code=authUpload(req,res); if(!code)return;
  const id=String(req.params.uploadId), session=uploadSessions.get(id);
  if(!session||session.code!==code)return res.status(404).json({error:'Envio não encontrado ou expirado.'});
  if(session.received.size!==session.totalChunks)return res.status(400).json({error:`Faltam partes: ${session.received.size}/${session.totalChunks}.`});
  const ext=path.extname(session.name).slice(0,12).toLowerCase();
  const filename=crypto.randomUUID()+ext, finalPath=path.join(UPLOAD_DIR,filename);
  try{
    const out=fs.createWriteStream(finalPath,{flags:'wx'});
    for(let i=0;i<session.totalChunks;i++){
      const part=path.join(session.dir,String(i)+'.part');
      await new Promise((resolve,reject)=>{const input=fs.createReadStream(part);input.on('error',reject);input.on('end',resolve);input.pipe(out,{end:false});});
    }
    await new Promise((resolve,reject)=>{out.end(resolve);out.on('error',reject);});
    const stat=await fs.promises.stat(finalPath);
    if(stat.size!==session.size)throw new Error('O ficheiro final ficou incompleto.');
    await fs.promises.rm(session.dir,{recursive:true,force:true});uploadSessions.delete(id);
    return res.json({ok:true,files:[publicFile(filename,session.name,session.type,stat.size)],fromCode:code,...session.target});
  }catch(e){console.error('Upload complete:',e.message);return res.status(500).json({error:'Não foi possível concluir o ficheiro. Tenta novamente.'});}
});
app.delete('/api/upload/:uploadId', (req,res)=>{
  const code=authUpload(req,res);if(!code)return;
  const id=String(req.params.uploadId),session=uploadSessions.get(id);
  if(!session||session.code!==code)return res.status(404).json({error:'Envio não encontrado.'});
  uploadSessions.delete(id);fs.promises.rm(session.dir,{recursive:true,force:true}).catch(()=>{});res.json({ok:true});
});
// Limpa sessões abandonadas da memória e dos ficheiros temporários.
setInterval(()=>{const cutoff=Date.now()-24*60*60*1000;for(const [id,s] of uploadSessions){if(s.createdAt<cutoff){uploadSessions.delete(id);fs.promises.rm(s.dir,{recursive:true,force:true}).catch(()=>{});}}},60*60*1000).unref();

const server = http.createServer(app);
const wss = new WebSocket.Server({server,maxPayload:8*1024*1024});
const online = new Map();
const clientCodes = new WeakMap();
const rooms = new Map();
const clean = (v,n=5000)=>String(v??'').replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/g,'').trim().slice(0,n);
const normalizeCode = v=>clean(v,20).toUpperCase().replace(/^OI(\d{6})$/,'OI-$1');
const validCode = v=>/^OI-\d{6}$/.test(v||'');
const send=(ws,o)=>{if(ws&&ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify(o));};
const error=(ws,message,requestType)=>send(ws,{type:'error',message,requestType:requestType||null});
const userPublic=code=>db.users[code]?{code,name:db.users[code].name,online:online.has(code),createdAt:db.users[code].createdAt}:null;
function broadcastAll(o){for(const c of wss.clients)send(c,o);}
function membersOf(group){return group.members||[];}
function broadcastGroup(id,o){const g=db.groups[id];if(!g)return;for(const code of membersOf(g))send(online.get(code),o);}
function broadcastChannel(id,o){const c=db.channels[id];if(!c)return;for(const code of (c.members||[]))send(online.get(code),o);}
function safeName(v){return clean(v,80).replace(/[<>]/g,'');}

wss.on('connection',ws=>{
  if(wss.clients.size>MAX_CLIENTS){ws.close(1013,'Servidor cheio');return;}
  ws.isAlive=true;ws.on('pong',()=>ws.isAlive=true);
  ws.on('message',async raw=>{
    let d;try{d=JSON.parse(raw.toString());}catch{return error(ws,'JSON inválido');}
    if(!d||typeof d.type!=='string')return error(ws,'Pedido inválido');
    const type=d.type;
    if(type==='register'){
      const code=normalizeCode(d.code),name=safeName(d.name);
      if(!validCode(code)||!name)return error(ws,'Código ou nome inválido.',type);
      if(db.users[code]&&db.users[code].name.toLowerCase()!==name.toLowerCase())return error(ws,'Este código pertence a outro nome.',type);
      const old=online.get(code);if(old&&old!==ws){clientCodes.delete(old);try{old.close(4001,'Sessão substituída');}catch{}}
      if(!db.users[code])db.users[code]={name,createdAt:new Date().toISOString()};else db.users[code].name=name;
      online.set(code,ws);clientCodes.set(ws,code);await saveDB();
      send(ws,{type:'registered',user:userPublic(code)});
      send(ws,{type:'bootstrap',groups:Object.values(db.groups).filter(g=>g.members.includes(code)),channels:Object.values(db.channels).filter(c=>c.members.includes(code)),statuses:db.statuses});
      broadcastAll({type:'presence',code,online:true});return;
    }
    const from=clientCodes.get(ws);if(!from||online.get(from)!==ws)return error(ws,'Regista a tua conta primeiro.',type);
    if(type==='lookup_user'){
      const code=normalizeCode(d.code),u=validCode(code)&&userPublic(code);
      return send(ws,u?{type:'user_found',user:u}:{type:'user_not_found',code});
    }
    if(type==='private_message'){
      const to=normalizeCode(d.toCode),text=clean(d.message?.text,5000),attachment=safeAttachment(d.message?.attachment);
      if(!validCode(to)||!db.users[to])return error(ws,'Utilizador não encontrado.',type);
      if(!text&&!attachment)return error(ws,'A mensagem está vazia.',type);
      const packet={type:'private_message',id:crypto.randomUUID(),fromCode:from,fromName:db.users[from].name,toCode:to,message:{...d.message,text,attachment,sentAt:new Date().toISOString()}};
      db.messages.push(packet);if(db.messages.length>100000)db.messages.splice(0,db.messages.length-100000);await saveDB();
      send(ws,{...packet,delivered:online.has(to)});if(to!==from)send(online.get(to),packet);return;
    }
    if(type==='open_conversation'){
      const peer=normalizeCode(d.withCode||d.peerCode||d.code);
      const history=db.messages.filter(m=>(m.fromCode===from&&m.toCode===peer)||(m.fromCode===peer&&m.toCode===from)).slice(-100);
      return send(ws,{type:'conversation_history',withCode:peer,messages:history});
    }
    if(type==='create_group'){
      const name=safeName(d.name);if(!name)return error(ws,'Dá um nome ao grupo.',type);
      const id='GR-'+crypto.randomBytes(4).toString('hex').toUpperCase();
      const g={id,name,owner:from,members:[from],createdAt:new Date().toISOString()};db.groups[id]=g;await saveDB();
      send(ws,{type:'group_created',group:g});return;
    }
    if(type==='join_group'){
      const id=clean(d.groupId,40),g=db.groups[id];if(!g)return error(ws,'Grupo não encontrado.',type);
      if(!g.members.includes(from))g.members.push(from);await saveDB();
      send(ws,{type:'group_joined',group:g,history:db.messages.filter(m=>m.groupId===id).slice(-100)});broadcastGroup(id,{type:'group_member',groupId:id,code:from,name:db.users[from].name});return;
    }
    if(type==='group_message'){
      const id=clean(d.groupId,40),g=db.groups[id],text=clean(d.message?.text,5000),attachment=safeAttachment(d.message?.attachment);
      if(!g||!g.members.includes(from))return error(ws,'Não pertences a este grupo.',type);
      if(!text&&!attachment)return error(ws,'Mensagem vazia.',type);
      const packet={type:'group_message',id:crypto.randomUUID(),groupId:id,fromCode:from,fromName:db.users[from].name,message:{...d.message,text,attachment,sentAt:new Date().toISOString()}};
      db.messages.push(packet);await saveDB();broadcastGroup(id,packet);return;
    }
    if(type==='create_channel'){
      const name=safeName(d.name),description=clean(d.description,240);if(!name)return error(ws,'Dá um nome ao canal.',type);
      const id='CH-'+crypto.randomBytes(4).toString('hex').toUpperCase();const c={id,name,description,owner:from,members:[from],createdAt:new Date().toISOString()};db.channels[id]=c;await saveDB();send(ws,{type:'channel_created',channel:c});return;
    }
    if(type==='join_channel'){
      const id=clean(d.channelId,40),c=db.channels[id];if(!c)return error(ws,'Canal não encontrado.',type);
      if(!c.members.includes(from))c.members.push(from);await saveDB();send(ws,{type:'channel_joined',channel:c,history:db.messages.filter(m=>m.channelId===id).slice(-100)});return;
    }
    if(type==='channel_message'){
      const id=clean(d.channelId,40),c=db.channels[id],text=clean(d.message?.text,5000),attachment=safeAttachment(d.message?.attachment);
      if(!c||c.owner!==from)return error(ws,'Só o administrador pode publicar neste canal.',type);
      if(!text&&!attachment)return error(ws,'Mensagem vazia.',type);
      const packet={type:'channel_message',id:crypto.randomUUID(),channelId:id,fromCode:from,fromName:db.users[from].name,message:{...d.message,text,attachment,sentAt:new Date().toISOString()}};
      db.messages.push(packet);await saveDB();broadcastChannel(id,packet);return;
    }
    if(type==='call_signal'){
      const to=normalizeCode(d.toCode);if(!validCode(to)||!db.users[to])return error(ws,'Pessoa da chamada não encontrada.',type);
      const payload={type:'call_signal',fromCode:from,fromName:db.users[from].name,signal:d.signal,callId:clean(d.callId,80),media:d.media==='video'?'video':'audio'};
      send(online.get(to),payload);send(ws,{type:'call_signal_sent',toCode:to,callId:payload.callId});return;
    }
    if(type==='status_publish'){
      const text=clean(d.text,180);if(!text)return error(ws,'Estado vazio.',type);
      db.statuses[from]={code:from,name:db.users[from].name,text,createdAt:new Date().toISOString(),expiresAt:Date.now()+86400000};await saveDB();
      broadcastAll({type:'status_update',status:db.statuses[from]});return;
    }
    if(type==='ping')return send(ws,{type:'pong',time:new Date().toISOString()});
    return error(ws,'Função desconhecida: '+type,type);
  });
  ws.on('close',()=>{const code=clientCodes.get(ws);if(code&&online.get(code)===ws){online.delete(code);broadcastAll({type:'presence',code,online:false});}});
  ws.on('error',e=>console.error('WS:',e.message));
});
const heartbeat=setInterval(()=>{for(const ws of wss.clients){if(!ws.isAlive){ws.terminate();continue;}ws.isAlive=false;ws.ping();}},30000);
server.listen(PORT,'0.0.0.0',()=>console.log(`CHAT-OI V2 online na porta ${PORT}`));
function shutdown(){clearInterval(heartbeat);for(const ws of wss.clients)ws.close(1001,'Servidor a reiniciar');server.close(()=>process.exit(0));setTimeout(()=>process.exit(0),4000).unref();}
process.on('SIGTERM',shutdown);process.on('SIGINT',shutdown);
