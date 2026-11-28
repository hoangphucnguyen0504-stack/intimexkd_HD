function isInternalDataDongBo(url, env) {
  return env.INTERNAL_SERVICE_HTTP === '1' && url.origin === 'http://datadongbo-api:3200';
}

module.exports = { isInternalDataDongBo };
