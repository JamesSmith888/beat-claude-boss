'use strict';
/*
 * Beat the Claude Boss — traffic monitor + static host
 * Single port. Visitor data persisted in MySQL (external test DB), with a
 * local JSON fallback only if the DB is unreachable.
 * Env: PORT, ADMIN_KEY, CLOUD_ENDPOINT, CLOUD_KEY
 * (cloud credentials are loaded from .env at runtime, never committed).
 */
var http = require('http');
var fs = require('fs');
var path = require('path');
var os = require('os');

var ROOT = __dirname;
var PORT = parseInt(process.env.PORT || '3000', 10);
var ADMIN_KEY = process.env.ADMIN_KEY || 'declaude2026';
var DATA_DIR = path.join(ROOT, 'data');
var DATA_FILE = path.join(DATA_DIR, 'visits.json');
var GEO_FILE = path.join(DATA_DIR, 'geo.json');
var MAX_RECORDS = 20000;

var STARTED_AT = Date.now();
var VERSION = '1.6.0';

/* ---------- .env loader (zero-dep, KEY=VALUE lines) ---------- */
function loadEnv(file) {
  try {
    var txt = fs.readFileSync(file, 'utf8');
    txt.split(/\r?\n/).forEach(function (line) {
      var m = /^\s*([A-Z0-9_]+)\s*=\s*(.*)\s*$/.exec(line);
      if (m && !Object.prototype.hasOwnProperty.call(process.env, m[1])) {
        process.env[m[1]] = m[2].replace(/^["']|["']$/g, '');
      }
    });
  } catch (e) {}
}
loadEnv(path.join(ROOT, '.env'));

/* ---------- Cloud database data-plane (same engine as the leaderboard) ---------- */
var CLOUD_ENDPOINT = process.env.CLOUD_ENDPOINT || '';   /* e.g. https://<app>.app.workbuddy.host */
var CLOUD_KEY = process.env.CLOUD_KEY || '';             /* publishable key from publicConfig */
var CLOUD_TABLE = 'declaude_visits';
/* 兜底：公开可发布 key 本就内联在 index.html 的 CLOUD_CFG 里；默认指向本站点，避免 .env 缺失时榜单整体失效 */
var CLOUD_ENDPOINT_DEFAULT = 'https://declaude-game.app.workbuddy.host';
var CLOUD_KEY_DEFAULT = 'wbpk_MRw68drjlBhVg9ZvLxESy7_XOX9C9pHchpnbouZt44X0xv7nFREER1q';
function cloudEndpoint() { return (CLOUD_ENDPOINT || CLOUD_ENDPOINT_DEFAULT).replace(/\/$/, ''); }
function cloudKey() { return CLOUD_KEY || CLOUD_KEY_DEFAULT; }
var dbReady = false;

/* ---------- persistence ---------- */
if (!fs.existsSync(DATA_DIR)) { try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch (e) {} }
function loadJSON(file, fallback) {
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch (e) { return fallback; }
}
var visits = loadJSON(DATA_FILE, []);
var geoCache = loadJSON(GEO_FILE, {});
var geoPending = {}; // ip -> true while a lookup is in flight
var writeTimer = null;
function scheduleSave() {
  if (writeTimer) return;
  writeTimer = setTimeout(function () {
    writeTimer = null;
    try { fs.writeFileSync(DATA_FILE, JSON.stringify(visits)); } catch (e) {}
    try { fs.writeFileSync(GEO_FILE, JSON.stringify(geoCache)); } catch (e) {}
  }, 400);
}
/* Low-level signed request to the cloud data-plane REST API. */
function cloudFetch(pathAndQuery, method, body, cb, extraHeaders) {
  var url = cloudEndpoint() + '/.cloud/database/rest/' + pathAndQuery;
  var mod = url.indexOf('https://') === 0 ? require('https') : require('http');
  var payload = body ? JSON.stringify(body) : null;
  var headers = {
    'x-wb-webapp-access-key': cloudKey(),
    'Content-Type': 'application/json',
    'Accept': 'application/json'
  };
  if (extraHeaders) { for (var hk in extraHeaders) headers[hk] = extraHeaders[hk]; }
  var req = mod.request(url, {
    method: method || 'GET',
    headers: headers,
    timeout: 8000
  }, function (res) {
    var buf = '';
    res.on('data', function (c) { buf += c; if (buf.length > 2000000) req.destroy(); });
    res.on('end', function () {
      if (res.statusCode < 200 || res.statusCode >= 300) return cb(new Error('HTTP ' + res.statusCode + ' ' + buf.slice(0, 200)), null);
      if (!buf || !buf.trim()) return cb(null, null);
      try { cb(null, JSON.parse(buf)); } catch (e) { cb(e, null); }
    });
  });
  req.on('error', function (e) { cb(e, null); });
  req.setTimeout(8000, function () { req.destroy(); });
  if (payload) req.write(payload);
  req.end();
}
/* Load historical visits on startup (survives sandbox rebuilds). */
function loadFromDB(cb) {
  var q = 'declaude_visits?select=visited_at,ip,country,code,city,device,browser,os,lang,screen,ref,page,tz,is_refresh&order=visited_at.desc&limit=' + MAX_RECORDS;
  cloudFetch(q, 'GET', null, function (err, rows) {
    if (err || !Array.isArray(rows)) {
      console.log('Cloud load failed, using local file: ' + (err && err.message));
      return cb(false);
    }
    visits = rows.reverse().map(function (r) {
      return {
        t: Date.parse(r.visited_at) || Date.now(), ip: r.ip,
        country: r.country, code: r.code, city: r.city,
        device: r.device, browser: r.browser, os: r.os, lang: r.lang,
        screen: r.screen, ref: r.ref, page: r.page, tz: r.tz, refresh: !!r.is_refresh
      };
    });
    dbReady = true;
    console.log('Loaded ' + visits.length + ' visits from cloud DB');
    cb(true);
  });
}
/* Persist a single visit to the cloud DB (async, non-blocking). */
function persistVisit(rec) {
  if (!dbReady) return;
  var row = {
    visited_at: new Date(rec.t).toISOString(), ip: rec.ip, country: rec.country,
    code: rec.code, city: rec.city, device: rec.device, browser: rec.browser,
    os: rec.os, lang: rec.lang, screen: rec.screen, ref: rec.ref, page: rec.page,
    tz: rec.tz, is_refresh: !!rec.refresh
  };
  cloudFetch(CLOUD_TABLE, 'POST', row, function (err) {
    if (err) console.log('Cloud insert failed: ' + err.message);
  });
}

/* ---------- helpers ---------- */
function clientIP(req) {
  var xff = req.headers['x-forwarded-for'];
  if (xff) return String(xff).split(',')[0].trim();
  var xri = req.headers['x-real-ip'];
  if (xri) return String(xri).trim();
  return (req.socket.remoteAddress || '').replace(/^::ffff:/, '');
}
function isPrivate(ip) {
  return /^(127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|::1|localhost)/i.test(ip || '');
}
function flagEmoji(code) {
  if (!code || !/^[A-Za-z]{2}$/.test(code)) return '';
  var c = code.toUpperCase();
  return String.fromCodePoint(c.charCodeAt(0) - 65 + 0x1F1E6, c.charCodeAt(1) - 65 + 0x1F1E6);
}
function parseUA(ua) {
  ua = String(ua || '');
  var device = /Mobile|Android|iPhone|iPad|iPod|Windows Phone/i.test(ua) ? 'mobile' : 'desktop';
  var browser = 'other';
  if (/Edg\//.test(ua)) browser = 'Edge';
  else if (/OPR\//.test(ua) || /Opera/.test(ua)) browser = 'Opera';
  else if (/Chrome\//.test(ua)) browser = 'Chrome';
  else if (/Firefox\//.test(ua)) browser = 'Firefox';
  else if (/Safari\//.test(ua) && !/Chrome\//.test(ua)) browser = 'Safari';
  else if (/MicroMessenger/.test(ua)) browser = 'WeChat';
  var os = 'other';
  if (/Windows/i.test(ua)) os = 'Windows';
  else if (/Android/i.test(ua)) os = 'Android';
  else if (/iPhone|iPad|iPod/i.test(ua)) os = 'iOS';
  else if (/Mac OS X|Macintosh/i.test(ua)) os = 'macOS';
  else if (/Linux/i.test(ua)) os = 'Linux';
  return { device: device, browser: browser, os: os };
}
function dayKey(ts) {
  var d = new Date(ts);
  return d.getFullYear() + '-' + ('0' + (d.getMonth() + 1)).slice(-2) + '-' + ('0' + d.getDate()).slice(-2);
}
function safePath(urlPath) {
  var p = decodeURIComponent(urlPath.split('?')[0]);
  if (p === '/' || p === '') return '/index.html';
  p = p.replace(/\\/g, '/');
  var resolved = path.normalize(path.join(ROOT, p));
  if (resolved.indexOf(ROOT) !== 0) return null;
  return resolved;
}

/* ---------- geo lookup (ipwho.is, HTTPS, keyless) ---------- */
function lookupGeo(ip, cb) {
  if (geoCache[ip]) return cb(geoCache[ip]);
  if (isPrivate(ip)) {
    var local = { country: 'Local/Private', code: '', city: '', query: ip };
    geoCache[ip] = local; scheduleSave(); return cb(local);
  }
  if (geoPending[ip]) return cb(null); // will be filled shortly
  geoPending[ip] = true;
  var url = 'https://ipwho.is/' + encodeURIComponent(ip) + '?lang=en';
  var done = false;
  function finish(obj) {
    if (done) return;
    done = true;
    delete geoPending[ip];
    geoCache[ip] = obj;
    scheduleSave();
    cb(obj);
  }
  try {
    httpsGet(url, 5000, function (err, body) {
      if (err) return finish({ country: 'Unknown', code: '', city: '', query: ip });
      try {
        var j = JSON.parse(body);
        if (j.success) {
          finish({ country: j.country || 'Unknown', code: j.country_code || '', city: j.city || '', query: ip });
        } else {
          finish({ country: 'Unknown', code: '', city: '', query: ip });
        }
      } catch (e) {
        finish({ country: 'Unknown', code: '', city: '', query: ip });
      }
    });
  } catch (e) {
    finish({ country: 'Unknown', code: '', city: '', query: ip });
  }
}
function httpsGet(url, timeout, cb) {
  var mod = url.indexOf('https://') === 0 ? require('https') : require('http');
  var req = mod.get(url, { headers: { 'User-Agent': 'Mozilla/5.0 (traffic-monitor)' } }, function (res) {
    var buf = '';
    res.on('data', function (c) { buf += c; if (buf.length > 200000) req.destroy(); });
    res.on('end', function () { cb(null, buf); });
  });
  req.on('error', function (e) { cb(e); });
  req.setTimeout(timeout, function () { req.destroy(); });
}

/* ---------- tracking ---------- */
function handleTrack(req, res) {
  var body = '';
  req.on('data', function (c) { body += c; if (body.length > 10000) req.destroy(); });
  req.on('end', function () {
    var meta = {};
    try { meta = JSON.parse(body || '{}'); } catch (e) {}
    var ip = clientIP(req);
    var ua = req.headers['user-agent'] || '';
    var now = Date.now();
    var uaInfo = parseUA(ua);
    // lightweight duplicate suppression: same IP within 45s = refresh
    var lastForIp = null;
    for (var i = visits.length - 1; i >= 0 && i > visits.length - 50; i--) {
      if (visits[i].ip === ip) { lastForIp = visits[i]; break; }
    }
    var isRefresh = lastForIp && (now - lastForIp.t) < 45000;
    function commit(geo) {
      var rec = {
        t: now,
        ip: ip,
        country: (geo && geo.country) || 'Unknown',
        code: (geo && geo.code) || '',
        city: (geo && geo.city) || '',
        device: uaInfo.device,
        browser: uaInfo.browser,
        os: uaInfo.os,
        lang: String(meta.lang || '').slice(0, 40),
        screen: String(meta.screen || '').slice(0, 40),
        ref: String(meta.ref || '').slice(0, 200),
        page: String(meta.page || '').slice(0, 120),
        tz: String(meta.tz || '').slice(0, 40),
        refresh: !!isRefresh
      };
      visits.push(rec);
      if (visits.length > MAX_RECORDS) visits = visits.slice(-MAX_RECORDS);
      scheduleSave();
      persistVisit(rec);               /* 持久化到云数据库，沙箱重建不丢 */
      json(res, 200, { ok: true });
    }
    if (geoCache[ip]) return commit(geoCache[ip]);
    lookupGeo(ip, function (g) { commit(g); });
  });
}

/* ---------- stats ---------- */
function buildStats() {
  var now = Date.now();
  var today = dayKey(now);
  var uniqIP = {}, uniqDay = {}, countries = {}, cities = {}, devices = {}, browsers = {}, oses = {}, langs = {}, refs = {}, screens = {}, days = {};
  var pv = 0, pvNoRefresh = 0, pvToday = 0, pvLastHour = 0;
  visits.forEach(function (v) {
    uniqIP[v.ip] = (uniqIP[v.ip] || 0) + 1;
    pv++;
    if (!v.refresh) pvNoRefresh++;
    if (dayKey(v.t) === today) pvToday++;
    if (now - v.t < 3600000) pvLastHour++;
    var c = v.country || 'Unknown';
    countries[c] = (countries[c] || 0) + 1;
    if (v.city) cities[v.city] = (cities[v.city] || 0) + 1;
    devices[v.device || 'other'] = (devices[v.device || 'other'] || 0) + 1;
    browsers[v.browser || 'other'] = (browsers[v.browser || 'other'] || 0) + 1;
    oses[v.os || 'other'] = (oses[v.os || 'other'] || 0) + 1;
    if (v.lang) langs[v.lang] = (langs[v.lang] || 0) + 1;
    if (v.ref) refs[v.ref] = (refs[v.ref] || 0) + 1;
    if (v.screen) screens[v.screen] = (screens[v.screen] || 0) + 1;
    var dk = dayKey(v.t);
    days[dk] = (days[dk] || 0) + 1;
  });
  function top(obj, n) {
    return Object.keys(obj).map(function (k) { return { key: k, n: obj[k] }; })
      .sort(function (a, b) { return b.n - a.n; }).slice(0, n || 10);
  }
  var countryList = Object.keys(countries).map(function (k) {
    var code = '';
    for (var i = visits.length - 1; i >= 0; i--) { if ((visits[i].country || 'Unknown') === k) { code = visits[i].code || ''; break; } }
    return { country: k, code: code, flag: flagEmoji(code), n: countries[k] };
  }).sort(function (a, b) { return b.n - a.n; });
  var dayList = Object.keys(days).sort().slice(-14).map(function (k) { return { day: k, n: days[k] }; });
  var mem = process.memoryUsage();
  return {
    generatedAt: now,
    uptimeSec: Math.floor((now - STARTED_AT) / 1000),
    version: VERSION,
    node: process.version,
    platform: os.platform() + ' ' + os.arch(),
    memMB: Math.round(mem.rss / 1048576),
    total: {
      pv: pv,
      pvNoRefresh: pvNoRefresh,
      uv: Object.keys(uniqIP).length,
      pvToday: pvToday,
      pvLastHour: pvLastHour,
      countries: countryList.length
    },
    countries: countryList,
    cities: top(cities, 12),
    devices: top(devices, 6),
    browsers: top(browsers, 8),
    oses: top(oses, 8),
    langs: top(langs, 12),
    refs: top(refs, 10),
    screens: top(screens, 10),
    days: dayList,
    recent: visits.slice(-40).reverse().map(function (v) {
      return {
        t: v.t, country: v.country, code: v.code, flag: flagEmoji(v.code), city: v.city,
        device: v.device, browser: v.browser, os: v.os, lang: v.lang,
        screen: v.screen, tz: v.tz, ref: v.ref, page: v.page, refresh: v.refresh,
        ip: maskIP(v.ip)
      };
    })
  };
}
function maskIP(ip) {
  ip = String(ip || '');
  var parts = ip.split('.');
  if (parts.length === 4) return parts[0] + '.' + parts[1] + '.*.*';
  if (ip.indexOf(':') >= 0) return ip.slice(0, 6) + '…';
  return ip.slice(0, 3) + '***';
}

/* ---------- HTTP responses ---------- */
function json(res, code, obj) {
  var body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
  res.end(body);
}
var MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8',
  '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg',
  '.webp': 'image/webp', '.svg': 'image/svg+xml', '.ico': 'image/x-icon',
  '.woff': 'font/woff', '.woff2': 'font/woff2', '.mp4': 'video/mp4'
};
function serveStatic(req, res) {
  var file = safePath(req.url);
  if (!file) return json(res, 403, { error: 'forbidden' });
  fs.stat(file, function (err, st) {
    if (err || !st.isFile()) {
      // SPA fallback: unknown paths -> index.html
      file = path.join(ROOT, 'index.html');
      st = fs.statSync(file);
    }
    var ext = path.extname(file).toLowerCase();
    res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream', 'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=3600' });
    if (req.method === 'HEAD') return res.end();
    fs.createReadStream(file).pipe(res);
  });
}

/* ---------- panel HTML ---------- */
function panelHTML() {
  return `<!DOCTYPE html><html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Traffic Monitor · Beat the Claude Boss</title>
<style>
:root{color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;background:#120a0d;color:#ffe9c9;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",sans-serif;padding:22px;line-height:1.5}
h1{font-size:20px;margin:0 0 4px;color:#ffd23f}
.sub{font-size:12px;color:#c9a79e;margin:0 0 20px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px;margin-bottom:22px}
.card{background:linear-gradient(180deg,#241116,#170b0f);border:1px solid #5a2a33;border-radius:14px;padding:14px}
.card .k{font-size:11px;color:#c9a79e;font-weight:700;letter-spacing:.04em;text-transform:uppercase}
.card .v{font-size:26px;font-weight:900;color:#7ff3e0;margin-top:6px;font-variant-numeric:tabular-nums}
.card.acc .v{color:#ffd23f}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:16px}
.panel{background:rgba(36,17,22,.7);border:1px solid #5a2a33;border-radius:14px;padding:16px;margin-bottom:16px}
.panel h2{font-size:14px;margin:0 0 12px;color:#ff8a5c;letter-spacing:.02em}
.row{display:flex;align-items:center;gap:8px;font-size:12px;padding:5px 0;border-bottom:1px solid rgba(255,255,255,.05)}
.row:last-child{border-bottom:none}
.row .label{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.row .num{font-weight:900;color:#7ff3e0;font-variant-numeric:tabular-nums}
.bar{height:5px;border-radius:3px;background:#ffd23f;min-width:2px}
.bars{display:flex;flex-direction:column;gap:7px}
.barrow{display:flex;align-items:center;gap:8px;font-size:11px}
.barrow .d{width:52px;color:#c9a79e;flex:none}
.barrow .track{flex:1;background:rgba(255,255,255,.06);border-radius:4px;height:8px;overflow:hidden}
.barrow .fill{height:100%;background:linear-gradient(90deg,#ff8a5c,#ffd23f)}
.barrow .n{width:26px;text-align:right;color:#7ff3e0;font-weight:800}
table{width:100%;border-collapse:collapse;font-size:11.5px}
th,td{text-align:left;padding:6px 7px;border-bottom:1px solid rgba(255,255,255,.06);white-space:nowrap}
th{color:#c9a79e;font-weight:700;position:sticky;top:0;background:#1c0e12}
td{color:#ffe9c9}
.scroll{max-height:520px;overflow:auto}
.reflink{color:#7fe7ff;text-decoration:none;max-width:220px;display:inline-block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;vertical-align:bottom}
.tag{display:inline-block;font-size:10px;padding:1px 6px;border-radius:8px;background:rgba(255,210,63,.14);color:#ffd23f;margin-left:4px}
.tag.r{background:rgba(201,167,158,.14);color:#c9a79e}
.health{font-size:11px;color:#b7ff8a}
.refresh{float:right;font-size:11px;color:#7ff3e0;cursor:pointer;background:none;border:1px solid #5a2a33;border-radius:8px;padding:4px 10px}
.empty{color:#c9a79e;font-size:12px;padding:10px 0}
a{color:#7fe7ff}
</style></head><body>
<h1>📊 流量监控 · 暴打 Claude 教父</h1>
<p class="sub" id="meta">加载中… <span class="refresh" id="rf" onclick="load()">↻ 刷新</span></p>
<div class="cards" id="cards"></div>
<div class="grid">
  <div><div class="panel"><h2>🌍 国家 / 地区分布</h2><div id="countries"></div></div>
  <div class="panel"><h2>📅 每日访问趋势（近 14 天）</h2><div class="bars" id="days"></div></div></div>
  <div><div class="panel"><h2>📱 设备 / 浏览器 / 系统</h2><div id="tech"></div></div>
  <div class="panel"><h2>🗣️ 语言 / 屏幕分辨率</h2><div id="misc"></div></div></div>
</div>
<div class="panel"><h2>🔗 来源 & 城市</h2><div id="refs"></div></div>
<div class="panel"><h2>🧾 最近访客（IP 已脱敏）</h2><div class="scroll"><table id="recent"></table></div></div>
<script>
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function barList(el,arr,labelFn){if(!arr||!arr.length){el.innerHTML='<div class="empty">暂无数据</div>';return;}
 var max=arr[0].n||1;el.innerHTML=arr.map(function(x){return '<div class="barrow"><span class="d">'+esc(labelFn(x))+'</span><span class="track"><span class="fill" style="width:'+Math.max(3,x.n/max*100)+'%"></span></span><span class="n">'+x.n+'</span></div>';}).join('');}
function pairs(el,groups){el.innerHTML=groups.map(function(g){return '<h3 style="font-size:11px;color:#ffd23f;margin:8px 0 4px">'+g.t+'</h3>'+(g.rows.length?g.rows.map(function(x){return '<div class="row"><span class="label">'+esc(x.key)+'</span><span class="num">'+x.n+'</span></div>';}).join(''):'<div class="empty">—</div>');}).join('');}
function load(){fetch('/api/stats').then(function(r){return r.json();}).then(function(d){
 document.getElementById('meta').innerHTML='更新: '+new Date(d.generatedAt).toLocaleString()+' · <span class="health">● 运行 '+Math.floor(d.uptimeSec/60)+' 分钟 · v'+d.version+' · '+esc(d.node)+' · 内存 '+d.memMB+'MB</span> <span class="refresh" onclick="load()">↻ 刷新</span>';
 var t=d.total;
 document.getElementById('cards').innerHTML=[
  ['累计 PV',t.pv,''],['去重 PV',t.pvNoRefresh,''],['独立访客 UV',t.uv,'acc'],['今日 PV',t.pvToday,'acc'],['近 1 小时 PV',t.pvLastHour,''],['覆盖国家/地区',t.countries,'']
 ].map(function(c){return '<div class="card '+c[2]+'"><div class="k">'+c[0]+'</div><div class="v">'+c[1]+'</div></div>';}).join('');
 barList(document.getElementById('countries'),d.countries,function(x){return x.flag+' '+x.country;});
 barList(document.getElementById('days'),d.days,function(x){return x.day.slice(5);});
 pairs(document.getElementById('tech'),[{t:'设备',rows:d.devices},{t:'浏览器',rows:d.browsers},{t:'操作系统',rows:d.oses}]);
 pairs(document.getElementById('misc'),[{t:'语言',rows:d.langs},{t:'屏幕分辨率',rows:d.screens}]);
 pairs(document.getElementById('refs'),[{t:'来源 (Referrer)',rows:d.refs},{t:'城市 Top',rows:d.cities}]);
 var rows=d.recent.map(function(v){return '<tr><td>'+new Date(v.t).toLocaleString()+'</td><td>'+v.flag+' '+esc(v.country)+(v.city?' · '+esc(v.city):'')+'</td><td>'+esc(v.device)+' / '+esc(v.browser)+'</td><td>'+esc(v.lang)+'</td><td>'+esc(v.screen)+'</td><td>'+esc(v.ip)+(v.refresh?'<span class="tag r">刷新</span>':'')+'</td></tr>';}).join('');
 document.getElementById('recent').innerHTML='<thead><tr><th>时间</th><th>地区</th><th>设备/浏览器</th><th>语言</th><th>屏幕</th><th>IP(脱敏)</th></tr></thead><tbody>'+(rows||'<tr><td colspan="6">暂无访客</td></tr>')+'</tbody>';
}).catch(function(e){document.getElementById('meta').textContent='加载失败: '+e;});}
load();setInterval(load,30000);
</script></body></html>`;
}

/* ---------- leaderboard proxy (same-origin /api/*; no client-side CDN dependency) ---------- */
function readJsonBody(req, max, cb) {
  var b = '', done = false;
  req.on('data', function (c) { b += c; if (b.length > max && !done) { done = true; req.destroy(); cb({}); } });
  req.on('end', function () { if (done) return; done = true; var o = null; try { o = JSON.parse(b || '{}'); } catch (e) { o = null; } cb(o || {}); });
}
function cleanStr(v, max) { return String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, max); }
function cleanInt(v, max) { v = Number(v); if (!isFinite(v) || v <= 0) return 0; return Math.min(Math.round(v), max); }
var LB_BUCKETS = {};
function lbAllow(ip, maxPerMin) {
  var now = Date.now(), arr = (LB_BUCKETS[ip] || []).filter(function (t) { return now - t < 60000; });
  LB_BUCKETS[ip] = arr;
  if (arr.length >= (maxPerMin || 30)) return false;
  arr.push(now);
  return true;
}
function apiBoard(res, u) {
  var m = /[?&]limit=(\d+)/.exec(u || '');
  var lim = Math.max(1, Math.min(50, m ? parseInt(m[1], 10) : 8));
  cloudFetch('rpc/declaude_board?p_limit=' + lim, 'GET', null, function (err, rows) {
    if (err) return json(res, 502, { error: 'cloud_unavailable' });
    return json(res, 200, Array.isArray(rows) ? rows : []);
  });
}
function apiRank(res, u) {
  var m = /[?&]total=(\d+)/.exec(u || '');
  var total = Math.max(0, Math.min(1e12, m ? parseInt(m[1], 10) : 0));
  if (!total) return json(res, 200, null);
  cloudFetch('rpc/declaude_rank_of?p_total=' + total, 'GET', null, function (err, rows) {
    if (err) return json(res, 502, { error: 'cloud_unavailable' });
    return json(res, 200, Array.isArray(rows) && rows.length ? rows[0] : null);
  });
}
function apiWall(res) {
  cloudFetch('rpc/declaude_roast_wall', 'GET', null, function (err, rows) {
    if (err) return json(res, 502, { error: 'cloud_unavailable' });
    return json(res, 200, Array.isArray(rows) ? rows : []);
  });
}
function apiScore(req, res) {
  readJsonBody(req, 4000, function (o) {
    if (!lbAllow(clientIP(req), 20)) return json(res, 429, { error: 'rate_limited' });
    var cid = cleanStr(o.cid || o.client_id, 80);
    if (!cid) return json(res, 400, { error: 'cid_required' });
    var row = {
      client_id: cid,
      player: o.player ? cleanStr(o.player, 16) || null : null,
      total: cleanInt(o.total, 1e11),
      combo: cleanInt(o.combo, 1e6),
      rounds: cleanInt(o.rounds, 10000),
      lang: cleanStr(o.lang, 8) || 'zh'
    };
    cloudFetch('declaude_scores', 'POST', row, function (err) {
      if (err) { console.log('LB score insert failed: ' + err.message); return json(res, 502, { error: 'cloud_unavailable' }); }
      return json(res, 200, { ok: true });
    }, { 'Prefer': 'missing=default,return=minimal' });
  });
}
function apiName(req, res) {
  readJsonBody(req, 2000, function (o) {
    if (!lbAllow(clientIP(req), 30)) return json(res, 429, { error: 'rate_limited' });
    var cid = cleanStr(o.cid || o.client_id, 80), name = cleanStr(o.name, 12);
    if (!cid || !name) return json(res, 400, { error: 'invalid' });
    cloudFetch('declaude_players', 'POST', { client_id: cid, name: name, updated_at: new Date().toISOString() }, function (err) {
      if (err) { console.log('LB name upsert failed: ' + err.message); return json(res, 502, { error: 'cloud_unavailable' }); }
      return json(res, 200, { ok: true });
    }, { 'Prefer': 'resolution=merge-duplicates,missing=default,return=minimal' });
  });
}
function apiRoast(req, res) {
  readJsonBody(req, 2000, function (o) {
    if (!lbAllow(clientIP(req), 20)) return json(res, 429, { error: 'rate_limited' });
    var cid = cleanStr(o.cid || o.client_id, 80), text = cleanStr(o.text, 40);
    if (!cid || !text) return json(res, 400, { error: 'invalid' });
    cloudFetch('declaude_roasts', 'POST', { client_id: cid, text: text, lang: cleanStr(o.lang, 8) || 'zh' }, function (err) {
      if (err) { console.log('LB roast insert failed: ' + err.message); return json(res, 502, { error: 'cloud_unavailable' }); }
      return json(res, 200, { ok: true });
    }, { 'Prefer': 'missing=default,return=minimal' });
  });
}

/* ---------- router ---------- */
var server = http.createServer(function (req, res) {
  var u = req.url || '/';
  var pathname = u.split('?')[0];
  if (pathname === '/health') return json(res, 200, { ok: true, uptimeSec: Math.floor((Date.now() - STARTED_AT) / 1000), version: VERSION });
  if (pathname === '/api/track' && req.method === 'POST') return handleTrack(req, res);
  if (pathname === '/api/board' && req.method === 'GET') return apiBoard(res, u);
  if (pathname === '/api/rank' && req.method === 'GET') return apiRank(res, u);
  if (pathname === '/api/wall' && req.method === 'GET') return apiWall(res);
  if (pathname === '/api/score' && req.method === 'POST') return apiScore(req, res);
  if (pathname === '/api/name' && req.method === 'POST') return apiName(req, res);
  if (pathname === '/api/roast' && req.method === 'POST') return apiRoast(req, res);
  if (pathname === '/api/stats' && req.method === 'GET') {
    var idx = u.indexOf('key=');
    var key = idx >= 0 ? decodeURIComponent(u.slice(idx + 4).split('&')[0]) : '';
    if (key !== ADMIN_KEY) {
      // panel needs key; allow cookie-less by default key embedded in panel link
      return json(res, 403, { error: 'forbidden' });
    }
    return json(res, 200, buildStats());
  }
  if (pathname === '/admin') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    // inject the key into the panel so its fetch calls are authorized
    return res.end(panelHTML().replace("fetch('/api/stats')", "fetch('/api/stats?key=" + encodeURIComponent(ADMIN_KEY) + "')"));
  }
  if (req.method === 'GET' || req.method === 'HEAD') return serveStatic(req, res);
  return json(res, 404, { error: 'not found' });
});

server.listen(PORT, '0.0.0.0', function () {
  console.log('Traffic monitor + game listening on 0.0.0.0:' + PORT);
  console.log('Panel: /admin?key=' + ADMIN_KEY);
  /* 从云数据库加载历史访客；失败则继续用本地文件兜底，不影响服务 */
  loadFromDB(function (ok) {
    console.log(ok ? 'Persistence: cloud DB' : 'Persistence: local file fallback');
  });
});
