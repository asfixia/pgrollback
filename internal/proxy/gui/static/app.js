'use strict';

var API_BASE = '__API_BASE__';
// Must match config.PasswordMask in Go: sent back on save to keep the stored password.
var PASSWORD_MASK = '******';

// Core: data and formatting, no DOM. The page test (ui_render_test.go) runs it under Node.
var Core = (function () {
  var SPEED_PRESETS = {
    full: { slow: 1000, verySlow: 10000 },
    optimized: { slow: 200, verySlow: 2000 }
  };

  // Go time.Duration.String() ("142µs", "1.81ms", "10.0093s", "1m2.5s") to milliseconds.
  function durationToMs(raw) {
    if (!raw || typeof raw !== 'string') return null;
    var re = /([\d.]+)(h|ms|m|s|µs|us|μs|ns)/g, m, total = 0, matched = false;
    while ((m = re.exec(raw))) {
      matched = true;
      var v = parseFloat(m[1]);
      switch (m[2]) {
        case 'h': total += v * 3600000; break;
        case 'm': total += v * 60000; break;
        case 's': total += v * 1000; break;
        case 'ms': total += v; break;
        case 'ns': total += v / 1e6; break;
        default: total += v / 1000;
      }
    }
    return matched ? total : null;
  }

  function formatMs(ms) {
    if (ms == null || !isFinite(ms)) return '';
    if (ms < 1) return (Math.round(ms * 1000)) + ' µs';
    if (ms < 1000) return (ms < 10 ? ms.toFixed(2) : ms < 100 ? ms.toFixed(1) : Math.round(ms)) + ' ms';
    if (ms < 60000) return (ms < 10000 ? (ms / 1000).toFixed(2) : (ms / 1000).toFixed(1)) + ' s';
    var min = Math.floor(ms / 60000);
    return min + ' min ' + Math.round((ms % 60000) / 1000) + ' s';
  }

  function speedOf(ms, preset) {
    var p = SPEED_PRESETS[preset] || SPEED_PRESETS.full;
    if (ms == null) return 'fast';
    return ms >= p.verySlow ? 'very-slow' : ms >= p.slow ? 'slow' : 'fast';
  }

  // "phpunit-0ddcefbcf361e0d1" → "phpunit": short-lived sessions of one suite are listed together.
  function groupKey(id) {
    var m = /^(.+?)[-_]([0-9a-f]{8,})$/i.exec(id || '');
    return m ? m[1] : null;
  }

  function hasPlaceholders(sql) { return /\$\d+/.test(sql || ''); }

  // Line breaks before the main clauses, for reading only; Copy hands out the original text.
  function prettySql(sql) {
    var s = (sql || '').trim();
    if (s.length > 4000) return s;
    var re = /\s+(FROM|WHERE|AND|OR|LEFT JOIN|RIGHT JOIN|INNER JOIN|JOIN|GROUP BY|ORDER BY|LIMIT|OFFSET|VALUES|RETURNING|SET|HAVING|UNION)\b/gi;
    return s.replace(re, function (m, kw) { return '\n' + kw; });
  }

  function clockTime(at) {
    var d = new Date(at);
    if (isNaN(d.getTime())) return at || '';
    function p(n, w) { n = String(n); while (n.length < w) n = '0' + n; return n; }
    return p(d.getHours(), 2) + ':' + p(d.getMinutes(), 2) + ':' + p(d.getSeconds(), 2) + '.' + p(d.getMilliseconds(), 3);
  }

  // Store: every query the page knows, by seq, and each session's seqs in order. ingest reports
  // when an entry is new and when seqs were skipped (an event dropped by the server's hub), so the
  // page reads the missing ones from /api/history instead of showing a hole.
  function Store(maxEntries) {
    this.entries = new Map();
    this.bySession = new Map();
    this.maxSeq = 0;
    this.synced = false;
    this.maxEntries = maxEntries || 25000;
  }
  Store.prototype.ingest = function (e) {
    var known = this.entries.has(e.seq);
    this.entries.set(e.seq, e);
    if (known) return { isNew: false, gapFrom: null };
    var list = this.bySession.get(e.test_id);
    if (!list) { list = []; this.bySession.set(e.test_id, list); }
    if (!list.length || list[list.length - 1] < e.seq) {
      list.push(e.seq);
    } else {
      var i = list.length;
      while (i > 0 && list[i - 1] > e.seq) i--;
      list.splice(i, 0, e.seq);
    }
    var gapFrom = (this.synced && e.seq > this.maxSeq + 1) ? this.maxSeq : null;
    if (e.seq > this.maxSeq) this.maxSeq = e.seq;
    this.prune();
    return { isNew: true, gapFrom: gapFrom };
  };
  Store.prototype.prune = function () {
    if (this.entries.size <= this.maxEntries) return;
    var drop = this.entries.size - Math.floor(this.maxEntries * 0.8);
    var it = this.entries.keys();
    var dropped = [];
    for (var n = 0; n < drop; n++) dropped.push(it.next().value);
    var self = this;
    dropped.sort(function (a, b) { return a - b; });
    dropped.forEach(function (seq) {
      var e = self.entries.get(seq);
      self.entries.delete(seq);
      var list = self.bySession.get(e.test_id);
      if (list && list[0] === seq) list.shift();
      else if (list) list.splice(list.indexOf(seq), 1);
    });
  };
  Store.prototype.seqs = function (id) { return this.bySession.get(id) || []; };
  Store.prototype.get = function (seq) { return this.entries.get(seq); };

  return {
    SPEED_PRESETS: SPEED_PRESETS, durationToMs: durationToMs, formatMs: formatMs, speedOf: speedOf,
    groupKey: groupKey, hasPlaceholders: hasPlaceholders, prettySql: prettySql, clockTime: clockTime, Store: Store
  };
})();

if (typeof document !== 'undefined' && document.getElementById('sessionList')) {
  startApp();
}

function startApp() {
  var SOFT_ROWS = 500;   // rows kept on screen while following the newest
  var HARD_ROWS = 2000;  // rows kept even while the user reads older ones
  var SPEED_KEY = 'pgrollback_speed_preset';

  var $ = function (id) { return document.getElementById(id); };
  var store = new Core.Store();
  var sessions = new Map();     // id -> view model
  var sharedIds = ['default'];
  var selectedId = null;
  var loadedConfig = null;
  var speedPreset = readSpeedPreset();
  var slowCount = 0;
  var orderCounter = 0;

  var listEl = $('sessionList');
  var historyEl = $('history');
  var pillEl = $('newPill');
  var pending = 0;
  var mouseDownInHistory = false;
  var rowBySeq = new Map();
  var firstShownIndex = 0;      // index in store.seqs(selectedId) of the oldest row on screen

  var sharedBlock = block('Shared');
  var sessionsBlock = block('Sessions');
  listEl.appendChild(sharedBlock.el);
  listEl.appendChild(sessionsBlock.el);
  var groups = new Map();

  function block(title) {
    var el = document.createElement('div');
    var h = document.createElement('div');
    h.className = 'block-title';
    h.textContent = title;
    var body = document.createElement('div');
    el.appendChild(h);
    el.appendChild(body);
    el.hidden = true;
    return { el: el, body: body };
  }

  function readSpeedPreset() {
    try { return localStorage.getItem(SPEED_KEY) || 'full'; } catch (e) { return 'full'; }
  }

  // ---------- sessions list ----------

  function kindOf(id) {
    if (id === 'default') return 'noid';
    if (sharedIds.indexOf(id) >= 0) return 'shared';
    return Core.groupKey(id) ? 'member' : 'single';
  }

  function ensureSession(id) {
    var s = sessions.get(id);
    if (s && !s.removed) return s;
    if (!s) {
      s = { id: id, live: false, endedAt: null, summary: null, order: orderCounter++ };
      sessions.set(id, s);
    }
    s.removed = false;
    s.kind = kindOf(id);
    s.row = sessionRow(s);
    placeRow(s);
    return s;
  }

  function sessionRow(s) {
    var row = document.createElement('div');
    row.className = 'srow';
    row.dataset.id = s.id;
    var sid = document.createElement('span');
    sid.className = 'sid';
    sid.textContent = s.id;
    sid.title = s.id;
    var count = document.createElement('span');
    count.className = 'scount';
    var state = document.createElement('span');
    state.className = 'sstate';
    row.appendChild(sid);
    row.appendChild(count);
    row.appendChild(state);
    row.addEventListener('click', function () { select(s.id); });
    return row;
  }

  function placeRow(s) {
    if (s.kind === 'noid' || s.kind === 'shared') {
      sharedBlock.el.hidden = false;
      // default first, then the configured shared sandboxes; both are long-lived, so the order is stable.
      if (s.kind === 'noid') sharedBlock.body.insertBefore(s.row, sharedBlock.body.firstChild);
      else sharedBlock.body.appendChild(s.row);
      return;
    }
    sessionsBlock.el.hidden = false;
    if (s.kind === 'single') { sessionsBlock.body.appendChild(s.row); return; }
    var key = Core.groupKey(s.id);
    var g = groups.get(key);
    if (!g) {
      g = { key: key, el: document.createElement('div'), head: document.createElement('div'), members: document.createElement('div'), count: document.createElement('span') };
      g.el.className = 'group';
      g.head.className = 'group-head';
      g.members.className = 'group-members';
      var name = document.createElement('span');
      name.textContent = key + '-…';
      g.count.className = 'gcount';
      g.head.appendChild(name);
      g.head.appendChild(g.count);
      g.head.addEventListener('click', function () { g.el.classList.toggle('open'); });
      g.el.appendChild(g.head);
      g.el.appendChild(g.members);
      sessionsBlock.body.appendChild(g.el);
      groups.set(key, g);
    }
    s.row.classList.add('member');
    g.members.appendChild(s.row);
    updateGroup(key);
  }

  function updateGroup(key) {
    var g = groups.get(key);
    if (!g) return;
    var live = 0, ended = 0;
    sessions.forEach(function (s) {
      if (s.removed || s.kind !== 'member' || Core.groupKey(s.id) !== key) return;
      if (s.live) live++; else ended++;
    });
    g.count.textContent = live + ' live · ' + ended + ' ended';
  }

  function stateText(s) {
    if (!s.live) return s.endedAt ? 'ended ' + Core.clockTime(s.endedAt).slice(0, 8) : 'ended';
    var sum = s.summary || {};
    var ls = sum.lock_status;
    if (ls && ls.waiting_on_lock) return 'waiting on lock' + (ls.blocker_test_id ? ' · blocked by ' + ls.blocker_test_id : '');
    if (sum.running) return 'running';
    if (sum.in_transaction) return 'in transaction';
    return sum.last_query ? sum.last_query.replace(/\s+/g, ' ').slice(0, 120) : 'idle';
  }

  function updateSessionRow(s) {
    if (!s.row) return;
    s.row.classList.toggle('ended', !s.live);
    var n = store.seqs(s.id).length;
    s.row.querySelector('.scount').textContent = n ? String(n) : '';
    var state = s.row.querySelector('.sstate');
    var text = stateText(s);
    if (state.textContent !== text) state.textContent = text;
    var ls = s.summary && s.summary.lock_status;
    state.className = 'sstate' + (s.live && ls && ls.waiting_on_lock ? ' state-blocked' : s.live && s.summary && s.summary.in_transaction ? ' state-tx' : '');
    if (s.kind === 'noid' && !s.row.querySelector('.tag')) {
      var tag = document.createElement('span');
      tag.className = 'tag noid';
      tag.textContent = 'no identifier';
      s.row.insertBefore(tag, s.row.querySelector('.scount'));
      s.row.style.gridTemplateColumns = '1fr auto auto';
    }
    if (s.kind === 'member') updateGroup(Core.groupKey(s.id));
    if (s.id === selectedId) { renderDetailHead(); refreshRunningRows(s.id); }
  }

  function applySnapshot(list) {
    var liveNow = new Set();
    list.forEach(function (sum) {
      liveNow.add(sum.test_id);
      var s = ensureSession(sum.test_id);
      s.summary = sum;
      if (!s.live) { s.live = true; s.endedAt = null; }
      updateSessionRow(s);
    });
    sessions.forEach(function (s) {
      if (s.live && !liveNow.has(s.id)) {
        s.live = false;
        s.endedAt = new Date().toISOString();
        updateSessionRow(s);
      }
    });
    updateHideEnded();
    updateAttention();
  }

  function applySessionUpdate(sum) {
    var s = ensureSession(sum.test_id);
    s.summary = sum;
    s.live = true;
    s.endedAt = null;
    updateSessionRow(s);
    updateAttention();
  }

  function updateHideEnded() {
    var n = 0;
    sessions.forEach(function (s) { if (!s.removed && !s.live && (s.kind === 'member' || s.kind === 'single') && s.id !== selectedId) n++; });
    var btn = $('hideEndedBtn');
    btn.hidden = n === 0;
    btn.textContent = 'Hide ' + n + ' ended';
  }

  // Ended rows leave the list only when the user asks, never under the pointer.
  $('hideEndedBtn').addEventListener('click', function () {
    sessions.forEach(function (s) {
      if (s.removed || s.live || s.id === selectedId || (s.kind !== 'member' && s.kind !== 'single')) return;
      s.row.remove();
      s.removed = true;
    });
    groups.forEach(function (g, key) { updateGroup(key); });
    updateHideEnded();
  });

  $('sessionFilter').addEventListener('input', function () {
    var q = this.value.trim().toLowerCase();
    sessions.forEach(function (s) { if (s.row) s.row.hidden = q !== '' && s.id.toLowerCase().indexOf(q) < 0; });
    groups.forEach(function (g) { if (q) g.el.classList.add('open'); });
  });

  // ---------- detail ----------

  function select(id) {
    if (selectedId && sessions.get(selectedId) && sessions.get(selectedId).row) sessions.get(selectedId).row.classList.remove('selected');
    selectedId = id;
    var s = sessions.get(id);
    if (s && s.row) {
      s.row.classList.add('selected');
      if (s.kind === 'member') groups.get(Core.groupKey(id)).el.classList.add('open');
    }
    $('detailEmpty').hidden = true;
    $('detailHead').hidden = false;
    renderDetailHead();
    renderHistory();
    updateHideEnded();
  }

  function renderDetailHead() {
    var s = sessions.get(selectedId);
    if (!s) return;
    $('detailId').textContent = s.id;
    var tag = $('detailTag');
    tag.hidden = s.kind !== 'noid' && s.kind !== 'shared';
    tag.className = 'tag' + (s.kind === 'noid' ? ' noid' : '');
    tag.textContent = s.kind === 'noid' ? 'no identifier' : 'shared';
    var state = $('detailState');
    state.textContent = s.live ? stateText(s) : (s.endedAt ? 'ended ' + Core.clockTime(s.endedAt).slice(0, 8) + ', history kept' : 'ended, history kept');
    $('rollbackOneBtn').hidden = !s.live;
    var conns = new Map();
    store.seqs(s.id).slice(-200).forEach(function (seq) {
      var e = store.get(seq);
      if (e && e.conn) conns.set(e.conn, e);
    });
    var parts = [];
    conns.forEach(function (e) { parts.push('#' + e.conn + ' ' + (e.remote_addr || '')); });
    var lock = s.summary && s.summary.lock_status;
    var n = store.seqs(s.id).length;
    var sub = n + (n === 1 ? ' query' : ' queries');
    if (parts.length) sub += ' · connections ' + parts.slice(-4).join(', ') + (parts.length > 4 ? ' and ' + (parts.length - 4) + ' more' : '');
    if (s.live && lock && lock.waiting_on_lock) {
      sub += ' · waiting on ' + (lock.lock_mode || 'lock') + (lock.locked_relation ? ' on ' + lock.locked_relation : '') + (lock.blocker_pid ? ', blocker PID ' + lock.blocker_pid : '');
    }
    $('detailSub').textContent = sub;
  }

  function queryRow(e) {
    var row = document.createElement('div');
    row.className = 'q';
    row.dataset.seq = e.seq;
    var meta = document.createElement('div');
    meta.className = 'q-meta';
    var t = document.createElement('time');
    t.textContent = Core.clockTime(e.at);
    t.title = 'seq ' + e.seq;
    var dur = document.createElement('span');
    var split = document.createElement('span');
    split.className = 'split';
    var origin = document.createElement('span');
    origin.className = 'origin';
    origin.textContent = originText(e);
    var copy = document.createElement('button');
    copy.type = 'button';
    copy.className = 'copy';
    copy.textContent = Core.hasPlaceholders(e.query) ? 'Copy SQL (with $n, values not kept)' : 'Copy SQL';
    copy.title = Core.hasPlaceholders(e.query) ? 'The parameters of this query were not recorded' : 'Values are inlined: ready to run in psql';
    copy.addEventListener('click', function () { copyText(e.query, copy); });
    meta.appendChild(t);
    meta.appendChild(dur);
    meta.appendChild(split);
    meta.appendChild(origin);
    meta.appendChild(copy);
    var pre = document.createElement('pre');
    pre.className = 'sql';
    pre.textContent = Core.prettySql(e.query);
    row.appendChild(meta);
    row.appendChild(pre);
    fillDuration(row, e);
    return row;
  }

  function originText(e) {
    var s = sessions.get(e.test_id);
    var text = 'conn ' + e.conn + (e.remote_addr ? ' · ' + e.remote_addr : '');
    // A named session's application_name is its own name; only "default" can receive different ones.
    if (s && s.kind === 'noid') text += e.app_name ? ' · application_name ' + e.app_name : ' · no application_name';
    return text;
  }

  function fillDuration(row, e) {
    var dur = row.querySelector('.q-meta > span');
    var split = row.querySelector('.split');
    var lock = e.running ? waitingLock(e.test_id) : null;
    row.classList.toggle('is-blocked', !!lock);
    var lockLine = row.querySelector('.q-lock');
    if (lock && !lockLine) {
      lockLine = document.createElement('div');
      lockLine.className = 'q-lock';
      row.insertBefore(lockLine, row.querySelector('.sql'));
    }
    if (lockLine && !lock) lockLine.remove();
    if (lock) lockLine.textContent = lockText(lock);
    if (e.running) {
      dur.className = 'dur running';
      dur.dataset.start = String(new Date(e.at).getTime());
      dur.dataset.label = lock ? 'waiting on lock' : 'running';
      tickDuration(dur, Date.now());
      split.textContent = '';
      row.classList.remove('is-slow');
      return;
    }
    delete dur.dataset.start;
    var ms = Core.durationToMs(e.duration);
    var speed = Core.speedOf(ms, speedPreset);
    dur.className = 'dur' + (speed === 'fast' ? '' : ' ' + speed);
    dur.textContent = Core.formatMs(ms) + (speed === 'very-slow' ? ' · very slow' : speed === 'slow' ? ' · slow' : '');
    row.classList.toggle('is-slow', speed !== 'fast');
    split.textContent = e.db_duration ? 'db ' + Core.formatMs(Core.durationToMs(e.db_duration)) + ' · proxy ' + Core.formatMs(Core.durationToMs(e.proxy_duration)) : '';
  }

  // The lock status is per sandbox: its backend runs one query at a time, so the sandbox's running
  // queries are the ones held up (the one PostgreSQL blocks and any queued behind it).
  function waitingLock(testID) {
    var s = sessions.get(testID);
    var ls = s && s.live && s.summary && s.summary.lock_status;
    return ls && ls.waiting_on_lock ? ls : null;
  }

  function lockText(ls) {
    var who = ls.blocker_test_id ? 'sandbox ' + ls.blocker_test_id : ls.blocker_application_name ? ls.blocker_application_name : '';
    return 'Waiting for ' + (ls.lock_mode || 'a lock') + (ls.locked_relation ? ' on ' + ls.locked_relation : '') +
      (who || ls.blocker_pid ? ', held by ' + (who || 'PID ' + ls.blocker_pid) + (who && ls.blocker_pid ? ' (PID ' + ls.blocker_pid + ')' : '') : '');
  }

  function tickDuration(el, now) {
    var ms = now - Number(el.dataset.start);
    var label = el.dataset.label || 'running';
    el.textContent = ms < 1000 ? label : label + ' ' + Core.formatMs(ms);
  }

  // A lock status change repaints the running rows of that sandbox on screen.
  function refreshRunningRows(testID) {
    if (testID !== selectedId) return;
    store.seqs(testID).forEach(function (seq) {
      var e = store.get(seq);
      var row = rowBySeq.get(seq);
      if (e && row && (e.running || row.classList.contains('is-blocked'))) fillDuration(row, e);
    });
  }

  function copyText(text, btn) {
    var done = function () {
      var old = btn.textContent;
      btn.textContent = 'Copied';
      setTimeout(function () { btn.textContent = old; }, 1200);
    };
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(done, function () {});
    }
  }

  function renderHistory() {
    rowBySeq.clear();
    historyEl.textContent = '';
    pending = 0;
    pillEl.hidden = true;
    var seqs = store.seqs(selectedId);
    firstShownIndex = Math.max(0, seqs.length - SOFT_ROWS);
    renderEarlierButton();
    for (var i = firstShownIndex; i < seqs.length; i++) appendRow(store.get(seqs[i]));
    historyEl.scrollTop = historyEl.scrollHeight;
  }

  function renderEarlierButton() {
    var old = historyEl.querySelector('.history-note');
    if (old) old.remove();
    if (firstShownIndex === 0) return;
    var note = document.createElement('div');
    note.className = 'history-note';
    var btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'link';
    btn.textContent = 'Show ' + Math.min(firstShownIndex, SOFT_ROWS) + ' earlier';
    btn.addEventListener('click', showEarlier);
    note.appendChild(document.createTextNode(firstShownIndex + ' earlier queries are not on screen. '));
    note.appendChild(btn);
    historyEl.insertBefore(note, historyEl.firstChild);
  }

  function showEarlier() {
    var seqs = store.seqs(selectedId);
    var from = Math.max(0, firstShownIndex - SOFT_ROWS);
    var anchor = historyEl.querySelector('.q');
    var before = historyEl.scrollHeight;
    for (var i = from; i < firstShownIndex; i++) {
      var e = store.get(seqs[i]);
      var row = queryRow(e);
      rowBySeq.set(e.seq, row);
      historyEl.insertBefore(row, anchor);
    }
    firstShownIndex = from;
    renderEarlierButton();
    historyEl.scrollTop += historyEl.scrollHeight - before;
  }

  function appendRow(e) {
    var row = queryRow(e);
    rowBySeq.set(e.seq, row);
    // Seqs can arrive out of order (events from two goroutines): insert before the next newer row.
    var next = null;
    for (var probe = e.seq + 1, n = 0; n < 8 && !next; probe++, n++) next = rowBySeq.get(probe) || null;
    if (next && next.parentNode === historyEl) historyEl.insertBefore(row, next);
    else historyEl.appendChild(row);
  }

  function atBottom() { return historyEl.scrollHeight - historyEl.scrollTop - historyEl.clientHeight < 24; }

  function readingSomething() {
    if (mouseDownInHistory) return true;
    var sel = window.getSelection && window.getSelection();
    return !!(sel && !sel.isCollapsed && sel.anchorNode && historyEl.contains(sel.anchorNode));
  }

  function onNewEntryForSelected(e) {
    var follow = atBottom() && !readingSomething();
    appendRow(e);
    if (follow) {
      trimRows(SOFT_ROWS);
      historyEl.scrollTop = historyEl.scrollHeight;
    } else {
      pending++;
      pillEl.textContent = pending + ' new ↓';
      pillEl.hidden = false;
      trimRows(HARD_ROWS);
    }
  }

  // Drops the oldest rows above max, keeping what the user is looking at in place.
  function trimRows(max) {
    var rows = historyEl.querySelectorAll('.q');
    var extra = rows.length - max;
    if (extra <= 0) return;
    var removedHeight = 0;
    for (var i = 0; i < extra; i++) {
      removedHeight += rows[i].offsetHeight;
      rowBySeq.delete(Number(rows[i].dataset.seq));
      rows[i].remove();
    }
    firstShownIndex += extra;
    renderEarlierButton();
    if (max === HARD_ROWS) historyEl.scrollTop = Math.max(0, historyEl.scrollTop - removedHeight);
  }

  historyEl.addEventListener('mousedown', function () { mouseDownInHistory = true; });
  window.addEventListener('mouseup', function () { mouseDownInHistory = false; });
  historyEl.addEventListener('scroll', function () {
    if (atBottom() && pending) { pending = 0; pillEl.hidden = true; }
  });
  pillEl.addEventListener('click', function () {
    historyEl.scrollTop = historyEl.scrollHeight;
    pending = 0;
    pillEl.hidden = true;
  });

  function toggleSlowOnly(force) {
    var on = typeof force === 'boolean' ? force : !historyEl.classList.contains('slow-only');
    historyEl.classList.toggle('slow-only', on);
    $('slowOnlyBtn').setAttribute('aria-pressed', on ? 'true' : 'false');
  }
  $('slowOnlyBtn').addEventListener('click', function () { toggleSlowOnly(); });

  // ---------- history events ----------

  function ingest(e) {
    var before = store.get(e.seq);
    var wasSlow = before && !before.running && Core.speedOf(Core.durationToMs(before.duration), speedPreset) !== 'fast';
    var r = store.ingest(e);
    var isSlow = !e.running && Core.speedOf(Core.durationToMs(e.duration), speedPreset) !== 'fast';
    slowCount += (isSlow ? 1 : 0) - (wasSlow ? 1 : 0);
    var s = sessions.get(e.test_id);
    if (!s || s.removed) s = ensureSession(e.test_id);
    if (r.isNew) {
      updateSessionRow(s);
      if (e.test_id === selectedId) onNewEntryForSelected(e);
    } else {
      var row = rowBySeq.get(e.seq);
      if (row) fillDuration(row, e);
    }
    if (r.gapFrom !== null) fetchSince(r.gapFrom);
    scheduleAttention();
  }

  var fetching = null;
  function fetchSince(seq) {
    if (fetching !== null && fetching <= seq) return;
    fetching = seq;
    fetch(API_BASE + '/history?since_seq=' + seq + '&limit=5000').then(function (r) { return r.json(); }).then(function (page) {
      fetching = null;
      (page.entries || []).forEach(ingest);
      if (page.more && page.entries.length) fetchSince(page.entries[page.entries.length - 1].seq);
    }).catch(function () { fetching = null; });
  }

  // The first snapshot waits for the history: rows are placed once, after the shared sandboxes
  // are known, in the order the sessions started.
  function initialLoad(lastSeq, liveSessions) {
    fetch(API_BASE + '/history?since_seq=' + Math.max(0, lastSeq - 5000) + '&limit=5000').then(function (r) { return r.json(); }).then(function (page) {
      if (page.shared_sessions) sharedIds = page.shared_sessions;
      applySnapshot(liveSessions);
      // Sessions that only exist in the history (ended before the page opened), oldest first.
      (page.entries || []).forEach(function (e) {
        if (!sessions.has(e.test_id)) {
          var s = ensureSession(e.test_id);
          s.endedAt = null;
        }
      });
      (page.entries || []).forEach(ingest);
      store.synced = true;
      flushEarly();
      sessions.forEach(updateSessionRow);
      updateHideEnded();
      if (!selectedId) {
        var first = null;
        sessions.forEach(function (s) { if (!first && (s.kind === 'noid' || s.kind === 'shared')) first = s; });
        if (first) select(first.id);
      }
    }).catch(function () { applySnapshot(liveSessions); store.synced = true; flushEarly(); });
  }

  // ---------- attention bar ----------

  var attentionTimer = 0;
  function scheduleAttention() {
    if (attentionTimer) return;
    attentionTimer = setTimeout(function () { attentionTimer = 0; updateAttention(); }, 250);
  }

  function updateAttention() {
    var noid = store.seqs('default').length;
    var locked = 0;
    sessions.forEach(function (s) { var ls = s.summary && s.summary.lock_status; if (s.live && ls && ls.waiting_on_lock) locked++; });
    setAtt($('attDefault'), noid, 'on');
    setAtt($('attLock'), locked, 'on');
    setAtt($('attSlow'), slowCount, 'on-slow');
  }

  function setAtt(btn, n, onClass) {
    btn.querySelector('b').textContent = String(n);
    btn.classList.toggle(onClass, n > 0);
  }

  $('attDefault').addEventListener('click', function () { if (sessions.has('default')) select('default'); });
  $('attLock').addEventListener('click', function () {
    var target = null;
    sessions.forEach(function (s) { var ls = s.summary && s.summary.lock_status; if (!target && s.live && ls && ls.waiting_on_lock) target = s.id; });
    if (target) select(target);
  });
  $('attSlow').addEventListener('click', function () { toggleSlowOnly(); });

  // ---------- stream ----------

  function connect() {
    var es = new EventSource(API_BASE + '/sessions/stream');
    var first = true;
    es.addEventListener('open', function () { setStream('live', false); });
    es.addEventListener('snapshot', function (ev) {
      var data = JSON.parse(ev.data);
      if (first) { first = false; initialLoad(data.last_seq || 0, data.sessions || []); return; }
      applySnapshot(data.sessions || []);
      if (store.synced && (data.last_seq || 0) > store.maxSeq) fetchSince(store.maxSeq);
    });
    es.addEventListener('session_update', function (ev) { whenLoaded(applySessionUpdate, JSON.parse(ev.data).session); });
    es.addEventListener('history_append', function (ev) { whenLoaded(ingest, JSON.parse(ev.data).entry); });
    es.addEventListener('history_finish', function (ev) { whenLoaded(ingest, JSON.parse(ev.data).entry); });
    es.onerror = function () { setStream('reconnecting…', true); };
  }

  // Events that arrive while the initial history is loading are applied right after it.
  var early = [];
  function whenLoaded(fn, arg) {
    if (store.synced) fn(arg);
    else early.push([fn, arg]);
  }
  function flushEarly() {
    var queued = early;
    early = [];
    queued.forEach(function (q) { q[0](q[1]); });
  }

  function setStream(text, down) {
    var el = $('streamState');
    el.textContent = text;
    el.classList.toggle('down', down);
  }

  // Running queries tick here; nothing else on screen changes without an event.
  setInterval(function () {
    var now = Date.now();
    historyEl.querySelectorAll('.dur.running[data-start]').forEach(function (el) { tickDuration(el, now); });
  }, 1000);

  // ---------- actions ----------

  $('rollbackAllBtn').addEventListener('click', function () {
    var live = [], shared = [];
    sessions.forEach(function (s) { if (s.live) { live.push(s.id); if (s.kind === 'noid' || s.kind === 'shared') shared.push(s.id); } });
    var msg = 'Roll back and disconnect ' + live.length + ' sandbox' + (live.length === 1 ? '' : 'es') +
      (shared.length ? ', including the shared ' + shared.join(', ') : '') + '? Everything they wrote is undone.';
    if (!confirm(msg)) return;
    fetch(API_BASE + '/sessions/rollback-all', { method: 'POST' }).then(function (r) {
      if (!r.ok) r.text().then(function (t) { alert(t); });
    });
  });

  $('rollbackOneBtn').addEventListener('click', function () {
    var id = selectedId;
    if (!id || !confirm('Roll back and disconnect the sandbox "' + id + '"? Everything it wrote is undone.')) return;
    fetch(API_BASE + '/sessions/close', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ test_id: id }) })
      .then(function (r) { if (!r.ok) r.text().then(function (t) { alert(t); }); });
  });

  // ---------- settings ----------

  function applyConfigMeta(data) {
    var px = (data && data.config && data.config.proxy) || {};
    $('proxy_conn_line').textContent = (px.listen_host || '?') + ':' + (px.listen_port || '?');
    $('backend_conn_masked').textContent = (data && data.postgres_connection_string_masked) || '';
  }

  function loadConfig() {
    return fetch(API_BASE + '/config').then(function (r) { return r.json(); }).then(function (data) {
      if (data && !data.error) applyConfigMeta(data);
      return data;
    });
  }

  // ---------- sandbox groups ----------

  // application_names seen in the history, for the "matches" preview of each rule.
  function knownAppNames() {
    var names = [];
    store.entries.forEach(function (e) { if (e.app_name && names.indexOf(e.app_name) < 0) names.push(e.app_name); });
    return names;
  }

  // The preview uses JavaScript regexps; the server checks the pattern as a Go regexp on save.
  function previewMatches(pattern) {
    if (!pattern) return '';
    var re;
    try { re = new RegExp(pattern); } catch (e) { return 'invalid pattern'; }
    var hits = knownAppNames().filter(function (n) { return re.test(n); });
    return hits.length ? 'matches ' + hits.join(', ') : 'no recent connection matches';
  }

  function groupRow(g) {
    var row = document.createElement('div');
    row.className = 'grow';
    row.builtin = !!g.builtin;
    var on = document.createElement('input');
    on.type = 'checkbox';
    on.checked = !!g.enabled;
    on.title = 'Enabled';
    var name = document.createElement('input');
    name.type = 'text';
    name.value = g.name || '';
    name.placeholder = 'sandbox';
    var pattern = document.createElement('input');
    pattern.type = 'text';
    pattern.value = g.pattern || '';
    pattern.placeholder = '^My tool ';
    var hint = document.createElement('span');
    hint.className = 'ghint';
    var refresh = function () { hint.textContent = previewMatches(pattern.value); };
    pattern.addEventListener('input', refresh);
    row.appendChild(on);
    row.appendChild(name);
    row.appendChild(pattern);
    if (g.builtin) {
      name.readOnly = pattern.readOnly = true;
      row.appendChild(document.createElement('span'));
    } else {
      var del = document.createElement('button');
      del.type = 'button';
      del.className = 'quiet';
      del.textContent = 'Remove';
      del.addEventListener('click', function () { row.remove(); });
      row.appendChild(del);
    }
    row.appendChild(hint);
    row.read = function () { return { name: name.value.trim(), pattern: pattern.value, enabled: on.checked, builtin: row.builtin }; };
    refresh();
    return row;
  }

  function renderGroups(groups) {
    var box = $('groupRows');
    box.textContent = '';
    // Known tools first on screen; the server keeps custom rules first when matching.
    groups.filter(function (g) { return g.builtin; }).concat(groups.filter(function (g) { return !g.builtin; }))
      .forEach(function (g) { box.appendChild(groupRow(g)); });
  }

  function readGroups() {
    return Array.prototype.map.call($('groupRows').children, function (row) { return row.read(); })
      .filter(function (g) { return g.builtin || g.name || g.pattern; });
  }

  $('groupAdd').addEventListener('click', function () {
    var row = groupRow({ enabled: true });
    $('groupRows').appendChild(row);
    row.querySelector('input[type=text]').focus();
  });

  var dialog = $('settingsDialog');
  $('settingsBtn').addEventListener('click', function () {
    loadedConfig = null;
    $('settingsSave').disabled = true;
    $('speedPreset').value = speedPreset;
    dialog.showModal();
    loadConfig().then(function (data) {
      if (data.error) { alert(data.error); return; }
      var c = data.config || {};
      loadedConfig = c;
      var p = c.postgres || {}, px = c.proxy || {}, l = c.logging || {}, t = c.test || {};
      $('cfg_config_path').value = data.config_path || '';
      $('cfg_postgres_host').value = p.host || '';
      $('cfg_postgres_port').value = p.port || '';
      $('cfg_postgres_database').value = p.database || '';
      $('cfg_postgres_user').value = p.user || '';
      $('cfg_postgres_password').value = '';
      $('cfg_postgres_session_timeout').value = p.session_timeout || '';
      $('cfg_proxy_listen_host').value = px.listen_host || '';
      $('cfg_proxy_listen_port').value = px.listen_port || '';
      $('cfg_proxy_timeout_sec').value = px.timeout ? Math.round(px.timeout / 1e9) : '';
      $('cfg_proxy_keepalive_interval').value = px.keepalive_interval || '';
      $('cfg_logging_level').value = (l.level || 'info').toLowerCase();
      $('cfg_logging_file').value = l.file || '';
      $('cfg_test_schema').value = t.schema || '';
      $('cfg_test_context_timeout').value = t.context_timeout || '';
      $('cfg_test_query_timeout').value = t.query_timeout || '';
      $('cfg_test_ping_timeout').value = t.ping_timeout || '';
      renderGroups(c.sandbox_groups || []);
      $('settingsSave').disabled = false;
    }).catch(function (e) { alert('Could not read the config: ' + e.message); });
  });
  $('settingsCancel').addEventListener('click', function () { dialog.close(); });

  $('settingsForm').addEventListener('submit', function (ev) {
    ev.preventDefault();
    var preset = $('speedPreset').value;
    if (preset !== speedPreset) {
      speedPreset = preset;
      try { localStorage.setItem(SPEED_KEY, preset); } catch (e) {}
      slowCount = 0;
      store.entries.forEach(function (e) { if (!e.running && Core.speedOf(Core.durationToMs(e.duration), speedPreset) !== 'fast') slowCount++; });
      rowBySeq.forEach(function (row, seq) { fillDuration(row, store.get(seq)); });
      updateAttention();
    }
    if (!loadedConfig) return;
    var pw = $('cfg_postgres_password').value;
    // Start from the loaded config so settings this form does not show (e.g. history) are kept.
    var base = loadedConfig;
    var merged = Object.assign({}, base, {
      postgres: Object.assign({}, base.postgres, {
        host: $('cfg_postgres_host').value,
        port: parseInt($('cfg_postgres_port').value, 10) || 0,
        database: $('cfg_postgres_database').value,
        user: $('cfg_postgres_user').value,
        password: pw === '' ? PASSWORD_MASK : pw,
        session_timeout: $('cfg_postgres_session_timeout').value
      }),
      proxy: Object.assign({}, base.proxy, {
        listen_host: $('cfg_proxy_listen_host').value,
        listen_port: parseInt($('cfg_proxy_listen_port').value, 10) || 0,
        timeout: Math.round(parseFloat($('cfg_proxy_timeout_sec').value) || 0) * 1e9,
        keepalive_interval: $('cfg_proxy_keepalive_interval').value
      }),
      logging: Object.assign({}, base.logging, { level: $('cfg_logging_level').value, file: $('cfg_logging_file').value }),
      test: Object.assign({}, base.test, {
        schema: $('cfg_test_schema').value,
        context_timeout: $('cfg_test_context_timeout').value,
        query_timeout: $('cfg_test_query_timeout').value,
        ping_timeout: $('cfg_test_ping_timeout').value
      }),
      sandbox_groups: readGroups()
    });
    fetch(API_BASE + '/config/save', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ config: merged, config_path: $('cfg_config_path').value })
    }).then(function (r) {
      if (!r.ok) { r.text().then(function (t) { alert(t); }); return; }
      dialog.close();
      loadConfig();
      // Sandboxes of newly enabled groups go to the Shared block when their first query arrives.
      merged.sandbox_groups.forEach(function (g) { if (g.enabled && sharedIds.indexOf(g.name) < 0) sharedIds.push(g.name); });
    }).catch(function (e) { alert('Save failed: ' + e.message); });
  });

  loadConfig().catch(function () {});
  connect();
}
