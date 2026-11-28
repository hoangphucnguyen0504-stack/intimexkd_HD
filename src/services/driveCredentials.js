'use strict';
const { isInternalDataDongBo } = require('../config/internalServiceUrl');
const fs=require('node:fs/promises'),path=require('node:path'),crypto=require('node:crypto');
const fault=code=>Object.assign(Error(code),{code});
const validId=id=>typeof id==='string'&&/^[\w.-]{1,100}$/.test(id)&&id!=='prototype'&&!Object.hasOwn(Object.prototype,id);
const own=(map,id)=>Object.hasOwn(map,id)?map[id]:undefined;
function userQuota(error){const detail=error?.response?.data?.error;const reasons=[...(detail?.errors||[]),...(detail?.details||[])].map(x=>x.reason);return Number(error?.response?.status||error?.code)===403&&reasons.includes('userRateLimitExceeded')&&!reasons.includes('rateLimitExceeded');}
function createCredentialStore({env=process.env,root=env.DRIVE_CREDENTIAL_STORAGE_DIR||path.join(env.IMAGE_STORAGE_DIR||'/data/images','.drive-credentials'),fetchImpl=fetch}={}){
 const secret=env.DRIVE_CREDENTIAL_ENCRYPTION_KEY;
 if(secret&&!/^[a-fA-F0-9]{64}$/.test(secret))throw fault('DRIVE_CREDENTIAL_ENCRYPTION_KEY_INVALID');
 const key=secret?Buffer.from(secret,'hex'):null;
 const validateConsumer=consumer=>{if(!['chamcong','hdoi'].includes(consumer))throw fault('DRIVE_CONSUMER_INVALID');};
 const file=consumer=>path.join(root,consumer+'.json');
 function encrypt(value){if(!key)throw fault('DRIVE_CREDENTIAL_ENCRYPTION_REQUIRED');const iv=crypto.randomBytes(12),cipher=crypto.createCipheriv('aes-256-gcm',key,iv);return JSON.stringify({iv:iv.toString('base64'),tag:null,data:Buffer.concat([cipher.update(JSON.stringify(value)),cipher.final()]).toString('base64'),auth:cipher.getAuthTag().toString('base64')});}
 async function read(consumer){try{if(!key)throw fault('DRIVE_CREDENTIAL_ENCRYPTION_REQUIRED');const e=JSON.parse(await fs.readFile(file(consumer),'utf8')),d=crypto.createDecipheriv('aes-256-gcm',key,Buffer.from(e.iv,'base64'));d.setAuthTag(Buffer.from(e.auth,'base64'));return JSON.parse(Buffer.concat([d.update(Buffer.from(e.data,'base64')),d.final()]));}catch(e){if(e.code==='ENOENT')return {credentials:{}};throw e;}}
 async function write(consumer,value){const target=file(consumer),tmp=target+'.'+crypto.randomUUID()+'.tmp',h=await fs.open(tmp,'wx',0o600);try{await h.writeFile(encrypt(value));await h.sync();}finally{await h.close();}await fs.rename(tmp,target);try{const d=await fs.open(root,'r');try{await d.sync();}finally{await d.close();}}catch(e){if(process.platform!=='win32')throw e;}}
 async function locked(consumer,fn){if(!['chamcong','hdoi'].includes(consumer))throw fault('DRIVE_CONSUMER_INVALID');await fs.mkdir(root,{recursive:true,mode:0o700});const lock=file(consumer)+'.lock',until=Date.now()+30000;let h;while(!h){try{h=await fs.open(lock,'wx',0o600);}catch(e){if(e.code!=='EEXIST')throw e;const s=await fs.stat(lock).catch(()=>null);if(s&&Date.now()-s.mtimeMs>120000){await fs.unlink(lock).catch(()=>{});continue;}if(Date.now()>until)throw fault('DRIVE_CREDENTIAL_BUSY');await new Promise(r=>setTimeout(r,30));}}try{return await fn(await read(consumer));}finally{await h.close();await fs.unlink(lock).catch(()=>{});}}
 const fallback=()=>({id:'environment',label:'Environment',clientId:env.DRIVE_CLIENT_ID||env.GOOGLE_OAUTH_CLIENT_ID,clientSecret:env.DRIVE_CLIENT_SECRET||env.GOOGLE_OAUTH_CLIENT_SECRET,refreshToken:env.DRIVE_REFRESH_TOKEN||env.GOOGLE_OAUTH_REFRESH_TOKEN,folderId:env.DRIVE_FOLDER_ID,revision:0});
 async function acquire({consumer='hdoi',currentId,reason='initial',fallbackCredential}={}){return locked(consumer,async state=>{
  if(!['initial','userRateLimitExceeded','invalid_grant','invalid_client','permissionDenied','storageQuotaExceeded','accountDisabled'].includes(reason))throw fault('DRIVE_CREDENTIAL_REASON_INVALID');
  if(currentId!==undefined&&!validId(currentId))throw fault('DRIVE_CREDENTIAL_ID_INVALID');
  if(fallbackCredential&&(fallbackCredential.id!=='environment'||!['clientId','clientSecret','refreshToken','folderId'].every(k=>typeof fallbackCredential[k]==='string'&&fallbackCredential[k].length>0)))throw fault('DRIVE_FALLBACK_INVALID');
  const registryManaged=consumer==='hdoi'&&!!env.DATA_DONG_BO_URL&&!!env.DATA_DONG_BO_TOKEN;
  if(state.activeId&&state.blockedId!==state.activeId&&!(registryManaged&&state.activeId==='environment')&&(reason==='initial'||currentId!==state.activeId)){if(!validId(state.activeId)||!own(state.credentials,state.activeId))throw fault('DRIVE_CREDENTIAL_ID_INVALID');return own(state.credentials,state.activeId);}
  const initial=fallbackCredential||(consumer==='hdoi'?fallback():{});
  if(!state.activeId&&initial.clientId&&initial.clientSecret&&initial.refreshToken&&initial.folderId){state.credentials[initial.id]=initial;state.activeId=initial.id;await write(consumer,state);if(reason==='initial'&&!registryManaged)return initial;}
  if(!env.DATA_DONG_BO_URL||!env.DATA_DONG_BO_TOKEN)throw fault('DRIVE_REGISTRY_NOT_CONFIGURED');
  if(!state.pending){state.pending={consumer,currentId:state.activeId||currentId,reason,requestId:crypto.randomUUID()};await write(consumer,state);}
  let url;try{url=new URL(env.DATA_DONG_BO_URL);if(url.username||url.password||url.search||url.hash||(url.protocol!=='https:'&&!(url.protocol==='http:'&&['localhost','127.0.0.1','[::1]'].includes(url.hostname))&&!isInternalDataDongBo(url,env)))throw Error();}catch{throw fault('DRIVE_REGISTRY_URL_INVALID');}
  let response;try{response=await fetchImpl(url.href.replace(/\/$/,'')+'/v1/drive-credentials/acquire',{method:'POST',redirect:'error',headers:{'Content-Type':'application/json',Authorization:'Bearer '+env.DATA_DONG_BO_TOKEN},body:JSON.stringify(state.pending),signal:AbortSignal.timeout(20000)});}catch{throw fault('DRIVE_REGISTRY_UNAVAILABLE');}
  let body;try{const limit=32768;let size=0;const chunks=[];if(Number(response.headers?.get?.('content-length'))>limit)throw Error();if(response.body){for await(const chunk of response.body){size+=chunk.length;if(size>limit){await response.body.cancel?.().catch(()=>{});throw Error();}chunks.push(Buffer.from(chunk));}body=JSON.parse(Buffer.concat(chunks).toString('utf8'));}else{body=await response.json();if(Buffer.byteLength(JSON.stringify(body))>limit)throw Error();}}catch{throw fault('DRIVE_REGISTRY_RESPONSE_INVALID');}if(!response.ok){if(body?.code==='DRIVE_CREDENTIALS_EXHAUSTED'){state.blockedId=state.activeId;await write(consumer,state);throw fault('DRIVE_CREDENTIALS_EXHAUSTED');}throw fault('DRIVE_REGISTRY_UNAVAILABLE');}const c=body.credential;
  if(c&&c.clientId==null&&c.clientSecret==null&&c.folderId==null){
   const base=own(state.credentials,'environment')||initial;
   if(!['clientId','clientSecret','folderId'].every(k=>typeof base[k]==='string'&&base[k]))throw fault('DRIVE_SHARED_CONFIG_REQUIRED');
   Object.assign(c,{clientId:base.clientId,clientSecret:base.clientSecret,folderId:base.folderId});
  }
  if(body.ok!==true||!c||!validId(c.id)||!['id','label','clientId','clientSecret','refreshToken','folderId'].every(k=>typeof c[k]==='string'&&c[k]&&c[k].length<=8192)||!Number.isSafeInteger(c.revision)||c.revision<0||!Number.isFinite(Date.parse(body.issuedAt)))throw fault('DRIVE_REGISTRY_RESPONSE_INVALID');
  const saved={id:c.id,label:c.label,clientId:c.clientId,clientSecret:c.clientSecret,refreshToken:c.refreshToken,folderId:c.folderId,revision:c.revision,version:body.version,issuedAt:body.issuedAt};
  const old=own(state.credentials,c.id);if(old&&['clientId','clientSecret','refreshToken','folderId'].some(k=>old[k]!==saved[k]))throw fault('DRIVE_CREDENTIAL_IDENTITY_CHANGED');
  state.credentials[c.id]=saved;state.activeId=c.id;delete state.pending;delete state.blockedId;await write(consumer,state);return saved;
 });}
 async function get(consumer,id){validateConsumer(consumer);if(id!==undefined&&!validId(id))throw fault('DRIVE_CREDENTIAL_ID_INVALID');const state=await read(consumer);if((!id||id==='environment')&&consumer==='hdoi')return own(state.credentials,'environment')||fallback();const target=id==='current'?state.activeId:id;if(target!==undefined&&!validId(target))throw fault('DRIVE_CREDENTIAL_ID_INVALID');const c=own(state.credentials,target);if(!c)throw Object.assign(fault('DRIVE_CREDENTIAL_NOT_FOUND'),{status:404});return c;}
 async function owner(consumer,fileId,credentialId){if(!/^[A-Za-z0-9_-]{10,200}$/.test(fileId||'')||Object.hasOwn(Object.prototype,fileId))throw fault('DRIVE_FILE_INVALID');if(credentialId!==undefined&&!validId(credentialId))throw fault('DRIVE_CREDENTIAL_ID_INVALID');return locked(consumer,async state=>{state.owners||={};const old=own(state.owners,fileId);if(credentialId){if(!own(state.credentials,credentialId))throw fault('DRIVE_CREDENTIAL_NOT_FOUND');if(old&&old!==credentialId)throw fault('DRIVE_OWNER_CONFLICT');state.owners[fileId]=credentialId;await write(consumer,state);return credentialId;}if(!old)throw Object.assign(fault('DRIVE_OWNER_NOT_FOUND'),{status:404});return old;});}
 return {acquire,get,owner,userQuota};
}
module.exports={createCredentialStore,userQuota};
