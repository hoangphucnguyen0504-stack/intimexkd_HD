'use strict';
const {Worker, DelayedError, UnrecoverableError} = require('bullmq');
const {config: loadConfig} = require('../config');
const {connect, queues: createQueues} = require('../queues');
const {createStore} = require('../services/store');
const {createGovernor} = require('../services/governor');
const {retryDelay} = require('../utils/protocol');
const {createBackendProcessor} = require('../processors/backend');
const {createGoogleAdapter, createSheetsProcessor} = require('../processors/sheets');
function processor({store, execute, queue}) {
  return async (job, token) => {
    const status = (state,error='')=>store.status(job.data,state,error,{token,queueName:job.queueName});
    if (!await store.ready(job.data)) {
      const prior = typeof store.get === 'function' ? await store.get(job.data.id) : null;
      if (prior?.status !== 'delayed' || prior?.error !== 'WAITING_FOR_PREDECESSOR') {
        await status('delayed', 'WAITING_FOR_PREDECESSOR');
      }
      const waitCount = Number(job.data._waitCount || 0) + 1;
      const delayMs = waitCount <= 3 ? 400 : waitCount <= 8 ? 2000 : 5000;
      if (waitCount <= 9) {
        const next = {...job.data, _waitCount: waitCount};
        await job.updateData(next); job.data = next;
      }
      await job.moveToDelayed(Date.now() + delayMs, token);
      throw new DelayedError();
    }
    await status('active');
    try {
      const result = await execute(job);
      await status('completed');
      return result;
    } catch (error) {
      const code = String(error.code || 'PROCESSOR_FAILED').slice(0, 100);
      if (['SHEETS_LOCAL_RATE_LIMIT','SHEET_CACHE_BUSY'].includes(code)) {
        const queuedAt = Number(job.timestamp || job.data.availableAt);
        if (Number.isFinite(queuedAt) && queuedAt > 0 && Date.now() - queuedAt >= 86400000) {
          await status('failed','SHEETS_ADMISSION_DEADLINE');
          throw new UnrecoverableError('SHEETS_ADMISSION_DEADLINE');
        }
        await status('delayed',code);
        await job.moveToDelayed(Date.now()+Math.max(1000,error.retryAfterMs||5000)+Math.floor(Math.random()*500),token);
        throw new DelayedError();
      }
      if (error.unknown || error.retryable !== true) {
        await status(error.unknown ? 'unknown' : 'failed', code);
        throw new UnrecoverableError(code);
      }
      if (job.attemptsMade + 1 >= job.opts.attempts) {
        await status('failed', code);
        throw new UnrecoverableError(code);
      }
      // Store Retry-After in durable job data for BullMQ's custom backoff.
      const next = {...job.data, retryAfterMs: error.retryAfterMs || 0};
      await job.updateData(next); job.data = next;
      await status('delayed', code);
      throw Object.assign(Error(code), {retryAfterMs: error.retryAfterMs});
    }
  };
}
function sheetsWorkerConcurrency(config){
  // DataDongBo has no Google quota. Parallel writes stop only when this process is full.
  if(process.env.BUSINESS_DATA_PROVIDER==='datadongbo')return config.concurrency;
  return 1;
}
async function main() {
  const config = loadConfig(), redis = connect(config, true), queues = createQueues(config, redis);
  const store = createStore(redis, queues, config);
  await redis.ping();
  let imageService,imageSweep,imageWorkers=[];
  if(config.imagesEnabled){
    await queues.images.setGlobalConcurrency(config.imageConcurrency);
    await queues.imageMetadata.setGlobalConcurrency(2);
    const {createImageDrive,createImageSync}=require('../services/imageDrive');
    imageService=require('../services/images').createImages({config,queues,drive:await createImageDrive(),sync:createImageSync()});
    imageWorkers=[new Worker('images',job=>imageService.processUpload(job.data),{connection:redis,prefix:config.prefix,concurrency:config.imageConcurrency}),
      new Worker('imageMetadata',job=>imageService.processMetadata(job.data),{connection:redis,prefix:config.prefix,concurrency:2})];
    for(const worker of imageWorkers)worker.on('error',()=>console.error(JSON.stringify({event:'image-worker-unavailable'})));
    await imageService.sweep();
    let sweeping=false;
    imageSweep=setInterval(async()=>{if(sweeping)return;sweeping=true;try{await imageService.sweep();}catch{console.error(JSON.stringify({event:'image-sweep-unavailable'}));}finally{sweeping=false;}},15000);
  }
  const useDataDongBo=process.env.BUSINESS_DATA_PROVIDER==='datadongbo';
  const sheetsConcurrency=sheetsWorkerConcurrency(config);
  // Google mode keeps one Sheets write at a time across every replica.
  // DataDongBo clears that cap, including a value left in Redis by an older worker.
  if(useDataDongBo){await queues.sheets.removeGlobalConcurrency();await queues.sheets.removeGlobalRateLimit();}
  else await queues.sheets.setGlobalConcurrency(1);
  await queues.background.setGlobalConcurrency(config.concurrency);
  const sheets=useDataDongBo
    ? require('../processors/datadongbo').createDataDongBoProcessor()
    : createSheetsProcessor({google:await createGoogleAdapter(),governor:createGovernor(redis,config)});
  const coordination = require('../services/coordination').createCoordination(redis, config);
  const guardedSheets = async job => {
    if(useDataDongBo) return sheets(job);
    const {hash} = require('../utils/protocol');
    const payload = job.data.payload, owner = require('node:crypto').randomUUID();
    const name = 'sheet-batch/' + hash(payload.spreadsheetId);
    if (!await coordination.execute({op:'lockAcquire',name,owner,ttlMs:180000})) throw Object.assign(Error('SHEET_CACHE_BUSY'),{code:'SHEET_CACHE_BUSY',retryable:true,retryAfterMs:3000});
    let lost = false;
    const renew = setInterval(() => coordination.execute({op:'lockRenew',name,owner,ttlMs:180000}).then(owned => {if(!owned)lost=true;}).catch(()=>{lost=true;}),30000);
    try {
      let result;
      try {result = await sheets(job);}
      catch(error) {
        if(!useDataDongBo&&error.status===429){const seconds=Math.max(1,Math.ceil((error.retryAfterMs||60000)/1000));await coordination.execute({op:'set',key:'sheets-cooldown/'+(error.write?'write':'read'),value:{until:Date.now()+seconds*1000},ttl:seconds}).catch(()=>{});}
        throw error;
      }
      if (lost) throw Object.assign(Error('SHEET_LEASE_LOST'),{code:'SHEET_LEASE_LOST',unknown:true});
      const cacheName = 'sheet-cache/' + hash(JSON.stringify([payload.spreadsheetId,payload.sheet]));
      await coordination.execute({op:'remove',key:cacheName});
      return result;
    } finally {clearInterval(renew); await coordination.execute({op:'lockRelease',name,owner}).catch(()=>{});}
  };
  const background = createBackendProcessor(config,fetch,{images:imageService});
  const workers = Object.entries({sheets:guardedSheets, background}).map(([kind, execute]) => {
    const worker = new Worker(kind, processor({store, execute, queue: queues[kind]}), {
      connection: redis, prefix: config.prefix, concurrency: kind === 'sheets' ? sheetsConcurrency : config.concurrency,
      lockDuration: 180000, stalledInterval: 120000, maxStalledCount: 1, drainDelay: 30,
      settings: {backoffStrategy: (attempt, _type, err, job) => retryDelay(attempt, err.retryAfterMs || job?.data.retryAfterMs || 0)}
    });
    worker.on('error', () => console.error(JSON.stringify({event: 'worker-error', queue: kind})));
    worker.on('failed', (job, error) => {
      console.error(JSON.stringify({event: 'job-failed', queue: kind, id: job?.id, code: error.name}));
      // BullMQ itself may fail a job after repeated stalls, bypassing processor.
      if (job && error.message.includes('stalled')) store.status(job.data, 'unknown', 'STALLED_MANUAL_REVIEW').catch(() => {});
    });
    return worker;
  });
  let stopped = false, linkBeat;
  if(useDataDongBo){
    const beat=()=>sheets.ping().catch(()=>{});
    beat();
    linkBeat=setInterval(beat,30000);
    linkBeat.unref?.();
  }
  await require('node:fs/promises').writeFile('/tmp/hdoi-worker-heartbeat', String(Date.now()));
  const heartbeat = setInterval(() => require('node:fs').writeFile('/tmp/hdoi-worker-heartbeat', String(Date.now()), () => {}), 10000);
  // Same store.dispatch as commit: scans Redis pending-intent index, never Neon or Sheets.
  const dispatch = async () => {
    while (!stopped) {
      try {await store.dispatch();} catch {console.error(JSON.stringify({event: 'dispatch-unavailable'}));}
      await new Promise(resolve => setTimeout(resolve, 3000));
    }
  };
  const loop = dispatch();
  async function stop() {
    if (stopped) return; stopped = true; clearInterval(heartbeat); clearInterval(linkBeat);clearInterval(imageSweep);
    await Promise.all(imageWorkers.map(worker=>worker.close()));
    await Promise.all(workers.map(worker => worker.close())); await loop;
    await Promise.all(Object.values(queues).map(queue => queue.close())); await redis.quit();
  }
  process.once('SIGTERM', stop); process.once('SIGINT', stop);
}
if (require.main === module) main().catch(() => {console.error('queue-worker-start-failed'); process.exitCode = 1;});
module.exports = {processor, sheetsWorkerConcurrency};
