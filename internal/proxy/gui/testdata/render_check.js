'use strict';

// Runs the page's real <script> (extracted from HTML() by ui_render_test.go) under Node. Without a
// document the page view does not start, so a syntax error anywhere in the script still fails here,
// and the assertions below exercise Core: the part that decides what the page shows.

function assert(cond, msg) {
  if (!cond) throw new Error('ASSERTION FAILED: ' + msg);
}

/*__PGROLLBACK_SCRIPT__*/

function entry(seq, testID, extra) {
  return Object.assign({ seq: seq, test_id: testID, query: 'SELECT ' + seq, at: '2026-11-27T17:00:00Z', running: false, duration: '1ms' }, extra || {});
}

// Ingest: new entries are kept per session in seq order, repeats (a query's finish) update in place.
(function () {
  var s = new Core.Store();
  assert(s.ingest(entry(1, 'a')).isNew, 'first entry is new');
  assert(s.ingest(entry(2, 'b')).isNew, 'second entry is new');
  var again = s.ingest(entry(1, 'a', { duration: '5ms' }));
  assert(!again.isNew && s.get(1).duration === '5ms', 'a finish updates the entry it belongs to');
  s.ingest(entry(4, 'a'));
  s.ingest(entry(3, 'a'));
  assert(s.seqs('a').join(',') === '1,3,4', 'out-of-order seqs are kept in order: ' + s.seqs('a'));
})();

// Gap: once synced, a seq beyond maxSeq+1 means events were dropped; the page reads from maxSeq.
(function () {
  var s = new Core.Store();
  s.ingest(entry(1, 'a'));
  assert(s.ingest(entry(5, 'a')).gapFrom === null, 'no gap is reported before the initial load (synced)');
  s.synced = true;
  assert(s.ingest(entry(6, 'a')).gapFrom === null, 'consecutive seq is no gap');
  assert(s.ingest(entry(9, 'b')).gapFrom === 6, 'skipped seqs 7..8 are reported from 6');
})();

// Prune: the page keeps a bounded number of entries, dropping the oldest from every session.
(function () {
  var s = new Core.Store(10);
  for (var i = 1; i <= 11; i++) s.ingest(entry(i, i % 2 ? 'odd' : 'even'));
  assert(s.entries.size === 8, 'prune keeps 80% of the cap, got ' + s.entries.size);
  assert(!s.get(1) && s.get(11), 'the oldest go first');
  assert(s.seqs('odd')[0] === 5 && s.seqs('even')[0] === 4, 'session lists drop the pruned seqs: ' + s.seqs('odd') + ' / ' + s.seqs('even'));
})();

assert(Core.groupKey('phpunit-0ddcefbcf361e0d1') === 'phpunit', 'phpunit sandboxes group by prefix');
assert(Core.groupKey('parque-cafeeiro') === null, 'a named session is not grouped');
assert(Core.durationToMs('1.5ms') === 1.5 && Core.durationToMs('142µs') === 0.142 && Core.durationToMs('1m2.5s') === 62500, 'Go durations parse');
assert(Core.speedOf(1500, 'full') === 'slow' && Core.speedOf(1500, 'optimized') === 'slow' && Core.speedOf(300, 'optimized') === 'slow' && Core.speedOf(300, 'full') === 'fast', 'speed presets');
assert(Core.speedOf(12000, 'full') === 'very-slow', 'very slow above the second threshold');
assert(Core.hasPlaceholders('SELECT $1') && !Core.hasPlaceholders("SELECT '1'"), 'Copy label tells when parameters were not kept');
assert(Core.prettySql('SELECT a FROM t WHERE x = 1') === 'SELECT a\nFROM t\nWHERE x = 1', 'clauses on their own line');

console.log('OK');
