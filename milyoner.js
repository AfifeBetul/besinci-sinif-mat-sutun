/* Kim Milyoner Olmak İster? — sunucu (slayt) tarafı.
   Telefonlar oyna.html üzerinden bağlanır. Haberleşme: herkese açık MQTT sunucusu (WebSocket). */
window.MIL = (() => {
  const QS = [
    { t: 'Hangisi sütun grafiğinde yer almaz?', o: ['Başlık', 'Dikey eksen', 'Yatay eksen', 'Pasta dilimi'], a: 3 },
    { t: 'Dikey eksende ne yazar?', o: ['Grupların adları', 'Sayılar', 'Grafiğin başlığı', 'Renkler'], a: 1 },
    { t: 'En uzun sütun neyi gösterir?', o: ['En az seçileni', 'En çok seçileni', 'İlk grubu', 'Son grubu'], a: 1 },
    { t: 'Dikey eksendeki sayılar hangisi gibi olmalı?', o: ['0, 10, 20, 30', '0, 5, 20, 25', '0, 10, 15, 40', '10, 20, 50, 60'], a: 0 },
    { t: 'Elmayı 8, muzu 5 kişi seçti. Elma sütunu muz sütunundan kaç birim uzun?', o: ['2', '3', '5', '8'], a: 1 },
  ];
  const DUR = 30, L = 'ABCD';
  const BROKERS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'];
  const MQTT_URL = 'https://cdn.jsdelivr.net/npm/mqtt@5.10.1/dist/mqtt.min.js';
  const QR_URL = 'https://cdn.jsdelivr.net/npm/qrcode-generator@1.4.4/qrcode.js';
  const override = new URLSearchParams(location.search).get('broker');

  let muted = false, AC = null, MG = null, fxQ = Promise.resolve();
  let H = null, cli = null, G = null, bIdx = 0, tick = null, lobbyTick = null, status = '', qrSvg = '', qrFor = '', failed = false, connecting = false, resetArm = false;
  const esc = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const root = () => document.getElementById('mq');
  const rid = n => { const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let r = ''; for (let i = 0; i < n; i++) r += a[Math.random() * a.length | 0]; return r; };
  const newGame = () => ({ room: rid(6), phase: 'lobby', qi: -1, players: {}, kicked: [], ans: {}, qStart: 0, seq: 0 });
  function save() { try { localStorage.setItem('sg-mil', JSON.stringify(G)); } catch (e) {} }
  function loadG() { try { const g = JSON.parse(localStorage.getItem('sg-mil') || 'null'); if (g && g.room && g.players) return g; } catch (e) {} return null; }
  function load(src) {
    return new Promise((ok, no) => {
      if ([...document.scripts].some(s => s.src === src && s.dataset.ok)) return ok();
      const s = document.createElement('script'); s.src = src;
      s.onload = () => { s.dataset.ok = 1; ok(); }; s.onerror = no; document.head.appendChild(s);
    });
  }
  const T = () => `sgm/${G.room}`;

  /* ---------- bağlantı ---------- */
  function tryConn(url) {
    return new Promise(res => {
      let done = false;
      const c = mqtt.connect(url, { clientId: 'sgp_' + rid(10).toLowerCase(), connectTimeout: 6000, reconnectPeriod: 2500, clean: true });
      const t = setTimeout(() => { if (!done) { done = true; c.end(true); res(null); } }, 8000);
      c.once('connect', () => { if (done) return; done = true; clearTimeout(t); res(c); });
      c.on('error', () => {});
    });
  }
  async function connect() {
    if (cli || connecting) return;
    connecting = true; failed = false; status = 'Bağlanıyor…'; render();
    try { await Promise.all([load(MQTT_URL), load(QR_URL)]); } catch (e) { connecting = false; failed = true; render(); return; }
    const urls = override ? [override] : BROKERS;
    for (let i = 0; i < urls.length && !cli; i++) { const c = await tryConn(urls[i]); if (c) { cli = c; bIdx = i; } }
    connecting = false;
    if (!cli) { failed = true; render(); return; }
    cli.on('message', onMsg);
    cli.on('connect', () => { sub(); pub(); status = 'Bağlandı'; updStatus(); });
    cli.on('offline', () => { status = 'Bağlantı koptu, yeniden deneniyor…'; updStatus(); });
    sub(); pub(); status = 'Bağlandı'; render();
  }
  let subbed = '';
  function sub() {
    if (!cli) return;
    if (subbed && subbed !== G.room) cli.unsubscribe(`sgm/${subbed}/p/+`);
    cli.subscribe(`${T()}/p/+`, { qos: 1 }); subbed = G.room;
  }
  function stateMsg() {
    const s = { phase: G.phase, qi: G.qi, n: QS.length, seq: G.seq, dur: DUR, k: G.kicked.slice(-200) };
    if (['question', 'timeup', 'reveal'].includes(G.phase)) {
      const q = QS[G.qi]; s.q = { t: q.t, o: q.o };
      s.left = G.phase === 'question' ? Math.max(0, DUR - (Date.now() - G.qStart) / 1000) : 0;
    }
    if (G.phase === 'reveal') s.correct = QS[G.qi].a;
    if (G.phase === 'end') s.rank = ranking(QS.length - 1).map(r => ({ id: r.id, name: r.name, rank: r.rank, c: r.c, t: r.t }));
    return s;
  }
  function pub() { if (cli && cli.connected) cli.publish(`${T()}/s`, JSON.stringify(stateMsg()), { qos: 1, retain: true }); }

  function onMsg(topic, buf) {
    const parts = topic.split('/'); if (parts[1] !== G.room) return;
    const id = parts[3]; if (!/^[a-z0-9]{6,24}$/.test(id) || G.kicked.includes(id)) return;
    let m; try { m = JSON.parse(buf.toString()); } catch (e) { return; }
    const p = G.players[id] || (G.players[id] = { name: '', status: 'scanned', seen: 0 });
    p.seen = Date.now();
    if (m.t === 'ready' && typeof m.name === 'string') { p.name = m.name.trim().slice(0, 20) || 'Oyuncu'; p.status = 'ready'; }
    if (m.t === 'ans' && G.phase === 'question' && m.q === G.qi && p.status === 'ready') {
      const A = G.ans[G.qi] || (G.ans[G.qi] = {});
      const c = m.c | 0;
      if (!A[id] && c >= 0 && c < 4) {
        A[id] = { c, ms: Math.round(Math.max(0, Math.min(DUR * 1000, +m.ms || DUR * 1000))) };
        save();
        if (Object.keys(A).length >= readyIds().length) { endQ(); return; }
        const e = document.getElementById('mqCnt'); if (e) e.textContent = `Cevaplayan: ${Object.keys(A).length} / ${readyIds().length}`;
        return;
      }
    }
    save();
    if (G.phase === 'lobby') updLobby(true);
  }

  /* ---------- oyun akışı ---------- */
  const readyIds = () => Object.keys(G.players).filter(id => G.players[id].status === 'ready');
  const waitingCount = () => Object.values(G.players).filter(p => p.status === 'scanned' && Date.now() - p.seen < 15000).length;
  function ranking(last) {
    return readyIds().map(id => {
      let c = 0, t = 0;
      for (let i = 0; i <= last; i++) { const a = (G.ans[i] || {})[id]; if (a) { t += a.ms; if (a.c === QS[i].a) c++; } else t += DUR * 1000; }
      return { id, name: G.players[id].name, c, t };
    }).sort((a, b) => b.c - a.c || a.t - b.t).map((r, i) => ({ ...r, rank: i + 1 }));
  }
  function startQ() { G.phase = 'question'; G.qStart = Date.now(); G.seq++; G.ans[G.qi] = {}; save(); pub(); render(); runTick(); }
  function runTick() {
    clearInterval(tick);
    tick = setInterval(() => {
      if (G.phase !== 'question') { clearInterval(tick); return; }
      const left = DUR - (Date.now() - G.qStart) / 1000;
      const s = document.getElementById('mqSec'), r = document.getElementById('mqRing');
      if (s) s.textContent = Math.max(0, Math.ceil(left));
      if (r) { r.style.strokeDashoffset = 339.3 * (1 - Math.max(0, left) / DUR); r.style.stroke = left <= 5 ? '#FF5A5F' : '#F5C518'; }
      if (left <= -1) endQ();   /* 1 sn tolerans: geç ulaşan cevaplar için */
    }, 150);
  }
  function endQ() { clearInterval(tick); G.phase = 'timeup'; G.seq++; save(); pub(); render(); }
  function reveal() { G.phase = 'reveal'; G.seq++; save(); pub(); render(); }
  function next() { if (G.qi < QS.length - 1) { G.qi++; startQ(); } else { G.phase = 'end'; G.seq++; save(); pub(); render(); } }
  function reset() {
    clearInterval(tick);
    if (cli && cli.connected) cli.publish(`${T()}/s`, '', { qos: 1, retain: true }); /* eski odanın kaydını temizle */
    G = newGame(); save(); qrFor = ''; sub(); pub(); render();
  }

  /* ---------- çizim ---------- */
  function joinUrl() {
    const u = new URL('oyna.html', location.href);
    u.search = ''; u.hash = '';
    u.searchParams.set('r', G.room);
    if (override) u.searchParams.set('bu', override); else u.searchParams.set('b', bIdx);
    return u.href;
  }
  function qr() {
    const url = joinUrl();
    if (qrFor === url) return qrSvg;
    if (!window.qrcode) return '';
    const q = qrcode(0, 'M'); q.addData(url); q.make();
    qrSvg = q.createSvgTag({ cellSize: 8, margin: 2, scalable: true }); qrFor = url; return qrSvg;
  }
  function updStatus() { const e = document.getElementById('mqSt'); if (e) e.textContent = status; }
  const fmt = ms => (ms / 1000).toFixed(1).replace('.', ',') + ' sn';
  function topList(last, max) {
    const R = ranking(last).slice(0, max);
    if (!R.length) return '<p class="mq-empty">Henüz oyuncu yok.</p>';
    return '<ol class="mq-top">' + R.map(r => `<li class="${r.rank <= 3 ? 'g' + r.rank : ''}"><span class="rk">${r.rank}</span><span class="nm">${esc(r.name)}</span><span class="sc">${r.c} doğru</span><span class="tm">${fmt(r.t)}</span></li>`).join('') + '</ol>';
  }
  function render() {
    const r = root(); if (!r || !G) return;
    clearInterval(lobbyTick);
    if (failed) {
      r.innerHTML = `<div class="mq-fail"><div class="mq-logo">Kim Milyoner<br>Olmak İster?</div><p>Yarışma için internet bağlantısı gerekiyor ve bu bölüm sadece sunumun internet sitesinde çalışıyor.</p><p class="u">afifebetul.github.io/besinci-sinif-mat-sutun</p><button class="mq-btn" data-a="retry">Tekrar dene</button></div>`;
      return;
    }
    const q = QS[G.qi];
    if (G.phase === 'lobby') {
      r.innerHTML = `<div class="mq-lobby">
        <div class="mq-l">
          <div class="mq-logo">Kim Milyoner<br>Olmak İster?</div>
          <div class="mq-qr" id="mqQr">${qr() || '<span>QR hazırlanıyor…</span>'}</div>
          <div class="mq-code">Oda kodu: <b>${G.room}</b> · <span id="mqSt">${esc(status)}</span></div>
        </div>
        <div class="mq-r">
          <h3>Hazır olanlar <span class="mq-n" id="mqN">0</span></h3>
          <div class="mq-names" id="mqNames"><span class="mq-empty" id="mqEmpty">Telefonunla QR kodu okut, ismini yaz ve “Hazırım”a bas.</span></div>
          <p class="mq-wait" id="mqWait"></p>
          <button class="mq-btn big" data-a="start" id="mqStart" disabled>Başla</button>
        </div></div>
        <div class="mq-fx" id="mqFx"></div>
        <div class="mq-tools"><button class="mq-reset" data-a="reset">Verileri sıfırla</button><button class="mq-reset" data-a="snd">${muted ? 'Ses: Kapalı' : 'Ses: Açık'}</button></div>`;
      updLobby(false);
      lobbyTick = setInterval(() => { if (G.phase === 'lobby') updLobby(true); }, 3000);
      return;
    }
    if (G.phase === 'question' || G.phase === 'timeup') {
      const A = G.ans[G.qi] || {}, up = G.phase === 'timeup';
      const left = up ? 0 : Math.max(0, DUR - (Date.now() - G.qStart) / 1000);
      r.innerHTML = `<div class="mq-q">
        <div class="mq-bar"><span class="mq-qn">Soru ${G.qi + 1} / ${QS.length}</span><span id="mqCnt">Cevaplayan: ${Object.keys(A).length} / ${readyIds().length}</span>
          <div class="mq-timer"><svg viewBox="0 0 120 120" aria-hidden="true"><circle cx="60" cy="60" r="54" class="bg"/><circle cx="60" cy="60" r="54" class="fg" id="mqRing" style="stroke-dashoffset:${339.3 * (1 - left / DUR)}"/></svg><span id="mqSec">${Math.ceil(left)}</span></div></div>
        <div class="mq-qbox">${esc(q.t)}</div>
        <div class="mq-opts">${q.o.map((o, i) => `<div class="mq-opt"><b>${L[i]}:</b> ${esc(o)}</div>`).join('')}</div>
        <div class="mq-act">${up ? '<span class="mq-up">Süre doldu!</span><button class="mq-btn" data-a="reveal">Sonuçları göster</button>' : ''}</div></div>`;
      return;
    }
    if (G.phase === 'reveal') {
      const A = G.ans[G.qi] || {}, cnt = [0, 0, 0, 0];
      Object.values(A).forEach(a => cnt[a.c]++);
      const m = Math.max(...cnt), st = m <= 10 ? 1 : m <= 20 ? 2 : 5, max = Math.max(Math.ceil(m / st) * st, st * 4);
      const svg = H.chart({ data: q.o.map((o, i) => ({ n: L[i] + ') ' + o, v: cnt[i], c: i === q.a ? '#22B573' : '#7B8BE8' })), w: 900, h: 610, max, step: st, wrap: true, yl: 'Öğrenci Sayısı', xl: 'Şıklar' });
      r.innerHTML = `<div class="mq-rev">
        <div class="mq-chart"><h3 class="mq-ct">${esc(q.t)}</h3>${svg}<p class="mq-ok">Doğru cevap: <b>${L[q.a]}) ${esc(q.o[q.a])}</b></p></div>
        <div class="mq-side"><h3>Sıralama</h3>${topList(G.qi, 8)}
          <button class="mq-btn" data-a="next">${G.qi < QS.length - 1 ? 'Sonraki soru →' : 'Yarışmayı bitir'}</button></div></div>`;
      return;
    }
    if (G.phase === 'end') {
      r.innerHTML = `<div class="mq-end"><div class="mq-logo sm">Kim Milyoner Olmak İster?</div><h2>Milyonerlerimiz!</h2>${topList(QS.length - 1, 5)}<p class="mq-cert">Telefonundan milyoner sertifikanı indirebilirsin!</p>
        <div class="mq-conf" aria-hidden="true">${Array.from({ length: 40 }, (_, i) => `<i style="left:${(i * 37) % 100}%;animation-delay:${(i % 10) * .35}s;background:${['#F5C518', '#fff', '#7FE0B8', '#FF9AD5'][i % 4]}"></i>`).join('')}</div></div>
        <button class="mq-reset" data-a="reset">Verileri sıfırla</button>`;
    }
  }


  /* ---------- isimlerin sihirli gelişi ---------- */
  const RM = matchMedia('(prefers-reduced-motion: reduce)');
  function ac() { if (!AC) { const C = window.AudioContext || window.webkitAudioContext; if (!C) return null; AC = new C(); MG = AC.createGain(); MG.gain.value = .5; MG.connect(AC.destination); } if (AC.state === 'suspended') AC.resume(); return AC; }
  function tone(f, t0, dur, type, vol) { const o = AC.createOscillator(), g = AC.createGain(); o.type = type; o.frequency.setValueAtTime(f, t0); g.gain.setValueAtTime(0, t0); g.gain.linearRampToValueAtTime(vol, t0 + .012); g.gain.exponentialRampToValueAtTime(.0001, t0 + dur); o.connect(g); g.connect(MG); o.start(t0); o.stop(t0 + dur + .05); }
  function sndMagic() {
    if (muted) return; try { const a = ac(); if (!a) return; const t = a.currentTime, N = [1319, 1568, 1760, 2093, 2349, 2637, 3136, 3520];
      N.forEach((f, i) => tone(f * (1 + (Math.random() - .5) * .01), t + i * .05, .45, i % 2 ? 'sine' : 'triangle', .08));
      [2093, 2637, 3136].forEach((f, i) => { tone(f, t + .45 + i * .025, 1, 'triangle', .06); tone(f * 1.006, t + .45 + i * .025, 1, 'sine', .04); });
    } catch (e) {}
  }
  const SC = ['#FFE27A', '#FFFFFF', '#FF9AD5', '#8FE3FF', '#F5C518'];
  function star(layer, x, y, dx, dy, sz, dur, delay) {
    const e = document.createElement('div'); e.className = 'st'; e.style.setProperty('--sz', sz + 'px'); e.style.setProperty('--c', SC[Math.random() * SC.length | 0]); layer.appendChild(e);
    const r = Math.random() * 360;
    e.animate([{ transform: `translate(${x - sz / 2}px,${y - sz / 2}px) scale(0) rotate(${r}deg)`, opacity: 1 }, { transform: `translate(${x + dx - sz / 2}px,${y + dy - sz / 2}px) scale(1) rotate(${r + 160}deg)`, opacity: 1, offset: .55 }, { transform: `translate(${x + dx * 1.25 - sz / 2}px,${y + dy * 1.25 + 30 - sz / 2}px) scale(.2) rotate(${r + 300}deg)`, opacity: 0 }], { duration: dur, delay, easing: 'cubic-bezier(.2,.8,.3,1)', fill: 'both' }).onfinish = () => e.remove();
  }
  function burst(layer, x, y, n, pow) { for (let i = 0; i < n; i++) { const a = Math.random() * Math.PI * 2, d = pow * (.4 + Math.random() * .8); star(layer, x, y, Math.cos(a) * d, Math.sin(a) * d, 12 + Math.random() * 20, 650 + Math.random() * 450, Math.random() * 100); } }
  function rel(el) { const R = root().getBoundingClientRect(), b = el.getBoundingClientRect(), sc = R.width / root().offsetWidth || 1; return { x: (b.left - R.left + b.width / 2) / sc, y: (b.top - R.top + b.height / 2) / sc }; }
  function placeChip(el, id, box) {
    if (!box.clientWidth) { requestAnimationFrame(() => placeChip(el, id, box)); return; }
    const p = G.players[id], W = box.clientWidth, Hh = box.clientHeight, w = el.offsetWidth, h = el.offsetHeight, pad = 16, gap = 12;
    const others = [...box.querySelectorAll('.mq-chip')].filter(c => c !== el && c.dataset.x).map(c => ({ x: +c.dataset.x, y: +c.dataset.y, w: c.offsetWidth, h: c.offsetHeight }));
    const ov = (x, y) => others.reduce((s, o) => s + Math.max(0, Math.min(x + w + gap, o.x + o.w) - Math.max(x - gap, o.x)) * Math.max(0, Math.min(y + h + gap, o.y + o.h) - Math.max(y - gap, o.y)), 0);
    let best = null, bs = 1e12;
    if (p.pos && p.pos.x + w <= W - pad + 1 && p.pos.y + h <= Hh - pad + 1 && ov(p.pos.x, p.pos.y) === 0) best = p.pos;
    else for (let k = 0; k < 500; k++) { const x = pad + Math.random() * Math.max(1, W - w - 2 * pad), y = pad + Math.random() * Math.max(1, Hh - h - 2 * pad), v = ov(x, y); if (v < bs) { bs = v; best = { x: Math.round(x), y: Math.round(y) }; } if (v === 0) break; }
    p.pos = best; el.style.left = best.x + 'px'; el.style.top = best.y + 'px'; el.dataset.x = best.x; el.dataset.y = best.y;
  }
  function arrive(el) {
    if (!el.isConnected) return;
    const fx = document.getElementById('mqFx'), qrEl = document.getElementById('mqQr');
    if (!fx || RM.matches) { el.style.visibility = ''; sndMagic(); return; }
    const P0 = qrEl ? rel(qrEl) : { x: 300, y: 300 }, P2 = rel(el), P1 = { x: (P0.x + P2.x) / 2, y: Math.min(P0.y, P2.y) - 200 }, D = 700, t0 = performance.now();
    const at = u => ({ x: (1 - u) * (1 - u) * P0.x + 2 * (1 - u) * u * P1.x + u * u * P2.x, y: (1 - u) * (1 - u) * P0.y + 2 * (1 - u) * u * P1.y + u * u * P2.y });
    sndMagic(); burst(fx, P0.x, P0.y, 10, 90);
    const orb = document.createElement('div'); orb.className = 'orb'; fx.appendChild(orb);
    const kf = []; for (let i = 0; i <= 20; i++) { const q = at(i / 20); kf.push({ transform: `translate(${q.x - 27}px,${q.y - 27}px) scale(${1 + .4 * Math.sin(i / 20 * Math.PI)})` }); }
    const tr = setInterval(() => { const e = (performance.now() - t0) / D; if (e >= 1) { clearInterval(tr); return; } const q = at(e < .5 ? 2 * e * e : 1 - Math.pow(-2 * e + 2, 2) / 2); star(fx, q.x, q.y, (Math.random() - .5) * 50, (Math.random() - .2) * 50, 9 + Math.random() * 14, 550, 0); }, 34);
    orb.animate(kf, { duration: D, easing: 'ease-in-out', fill: 'both' }).onfinish = () => {
      orb.remove(); if (!el.isConnected) return;
      burst(fx, P2.x, P2.y, 22, 130);
      const ring = document.createElement('div'); ring.className = 'ring'; fx.appendChild(ring);
      ring.animate([{ transform: `translate(${P2.x - 20}px,${P2.y - 20}px) scale(.3)`, opacity: 1 }, { transform: `translate(${P2.x - 20}px,${P2.y - 20}px) scale(5)`, opacity: 0 }], { duration: 600, easing: 'ease-out' }).onfinish = () => ring.remove();
      el.style.visibility = '';
      el.animate([{ transform: 'scale(0) rotate(-12deg)', opacity: 0 }, { transform: 'scale(1.25) rotate(5deg)', opacity: 1, offset: .6 }, { transform: 'scale(1) rotate(0)', opacity: 1 }], { duration: 600, easing: 'cubic-bezier(.3,1.4,.5,1)' });
    };
  }
  function updLobby(anim) {
    const box = document.getElementById('mqNames'); if (!box || G.phase !== 'lobby') return;
    const rd = readyIds(), w = waitingCount();
    document.getElementById('mqN').textContent = rd.length;
    document.getElementById('mqWait').textContent = w ? `${w} kişi QR kodu okuttu ama henüz ismini girmedi…` : rd.length ? 'Herkes hazır!' : '';
    document.getElementById('mqStart').disabled = !cli || !rd.length || w > 0;
    document.getElementById('mqEmpty').style.display = rd.length ? 'none' : '';
    const q = document.getElementById('mqQr'); if (q && !q.querySelector('svg') && qr()) q.innerHTML = qr();
    box.querySelectorAll('.mq-chip').forEach(c => {
      if (rd.includes(c.dataset.id)) return;
      const fx = document.getElementById('mqFx'); if (fx && anim && !RM.matches) { const p = rel(c); burst(fx, p.x, p.y, 12, 80); }
      c.remove();
    });
    let changed = false;
    rd.forEach(id => {
      if (box.querySelector(`.mq-chip[data-id="${id}"]`)) return;
      const el = document.createElement('span'); el.className = 'mq-chip'; el.dataset.id = id;
      el.innerHTML = `${esc(G.players[id].name)}<button data-kick="${id}" aria-label="${esc(G.players[id].name)} adını kaldır">×</button>`;
      box.appendChild(el); placeChip(el, id, box); changed = true;
      if (anim) { el.style.visibility = 'hidden'; fxQ = fxQ.then(() => new Promise(res => { arrive(el); setTimeout(res, 420); })); }
    });
    if (changed) save();
  }
  function onClick(e) {
    const k = e.target.closest('[data-kick]');
    if (k) { const id = k.dataset.kick; delete G.players[id]; if (!G.kicked.includes(id)) G.kicked.push(id); save(); pub(); updLobby(true); return; }
    const b = e.target.closest('[data-a]'); if (!b || b.disabled) return;
    const a = b.dataset.a;
    if (a === 'start' && G.phase === 'lobby') { G.qi = 0; startQ(); }
    else if (a === 'reveal' && G.phase === 'timeup') reveal();
    else if (a === 'next' && G.phase === 'reveal') next();
    else if (a === 'retry') { failed = false; connect(); }
    else if (a === 'snd') { muted = !muted; b.textContent = muted ? 'Ses: Kapalı' : 'Ses: Açık'; }
    else if (a === 'reset') {
      if (!resetArm) { resetArm = true; b.textContent = 'Emin misin? Tekrar bas'; setTimeout(() => { resetArm = false; if (b.isConnected) b.textContent = 'Verileri sıfırla'; }, 3000); }
      else { resetArm = false; reset(); }
    }
  }

  return {
    enter(helpers) {
      H = helpers;
      if (!G) { G = loadG() || newGame(); save(); }
      const r = root();
      if (r && !r.dataset.bound) { r.addEventListener('click', onClick); r.dataset.bound = 1; }
      render();
      if (G.phase === 'question') runTick();
      connect();
    },
  };
})();
