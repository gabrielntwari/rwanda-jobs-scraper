// RwandaJobs personal Gmail relay. Deploy as a web app, then run setup once.
function setup() {
  const url = ScriptApp.getService().getUrl();
  if (!url) throw Error('Deploy as a web app first.');
  const props = PropertiesService.getScriptProperties();
  const key = props.getProperty('SIGNING_KEY') || Utilities.getUuid() + Utilities.getUuid();
  props.setProperties({SIGNING_KEY: key, GMAIL_RELAY: (url.endsWith('/exec') ? url : 'PASTE_DEPLOYED_WEB_APP_URL') + '#' + key});
  MailApp.getRemainingDailyQuota(); // Request send permission without sending anything.
}

function doPost(e) {
  const reply = status => ContentService.createTextOutput(status);
  try {
    if (!e.postData || e.postData.contents.length > 20000) return reply('denied');
    const {payload, signature} = JSON.parse(e.postData.contents);
    const key = PropertiesService.getScriptProperties().getProperty('SIGNING_KEY');
    if (!key || typeof payload !== 'string' || !/^[a-f0-9]{64}$/.test(signature)) return reply('denied');
    const expected = Array.from(Utilities.computeHmacSha256Signature(payload,key,Utilities.Charset.UTF_8))
      .map(n => ('0' + (n & 255).toString(16)).slice(-2)).join('');
    let difference = 0;
    for (let i=0; i<64; i++) difference |= signature.charCodeAt(i) ^ expected.charCodeAt(i);
    if (difference) return reply('denied');
    const {email,subject,body,id,timestamp} = JSON.parse(payload);
    if (!Number.isInteger(timestamp) || Math.abs(Date.now()/1000-timestamp)>300 ||
        !/^[a-f0-9]{64}$/.test(id) || !/^[^\s,;<>@]+@[^\s,;<>@]+$/.test(email) ||
        /[\r\n]/.test(subject)) return reply('denied');
    const lock = LockService.getScriptLock();
    if (!lock.tryLock(5000)) return reply('busy');
    try {
      const cache = CacheService.getScriptCache();
      if (cache.get(id)) return reply('sent');
      if (MailApp.getRemainingDailyQuota()<1) return reply('quota');
      MailApp.sendEmail({to:email, subject:subject, body:body, name:'RwandaJobs'});
      cache.put(id,'1',21600);
      return reply('sent');
    } finally {
      lock.releaseLock();
    }
  } catch (_) {
    return reply('failed');
  }
}
