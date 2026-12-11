// Generates doc/what-it-does.svg, the animated infographic at the top of the README: node doc/what-it-does.mjs
// Times are in seconds on one loop of T seconds.
import { writeFileSync } from 'node:fs';

const T = 22;
const pct = t => `${Math.min(100, Math.max(0, (t / T) * 100)).toFixed(2)}%`;
let css = '';
let n = 0;

// pts: [{t, o, x, y}]; a value missing in a point repeats the previous one.
function track(pts) {
  const name = `k${n++}`;
  let prev = {};
  const frames = pts.map(p => (prev = { ...prev, ...p }));
  if (frames[0].t > 0) frames.unshift({ ...frames[0], t: 0 });
  if (frames.at(-1).t < T) frames.push({ ...frames.at(-1), t: T });
  const body = frames.map(f => `${pct(f.t)}{opacity:${f.o ?? 1}${f.x !== undefined ? `;transform:translate(${f.x}px,${f.y}px)` : ''}}`).join('');
  css += `@keyframes ${name}{${body}}\n`;
  return `class="a" style="animation-name:${name}"`;
}
// Visible from `on` to `off`, fading over f seconds.
const shown = (on, off, f = 0.25) => track([{ t: 0, o: on <= 0 ? 1 : 0 },
  ...(on > 0 ? [{ t: on - f, o: 0 }, { t: on, o: 1 }] : []),
  ...(off >= T ? [] : [{ t: off, o: 1 }, { t: off + f, o: 0 }])]);
const hidden = (on, off, f = 0.25) => track([{ t: 0, o: 1 }, { t: on - f, o: 1 }, { t: on, o: 0 }, { t: off, o: 0 }, { t: off + f, o: 1 }]);

// Story, in seconds.
const BEGIN_AT = 2.6, TYPE_AT = 4.3, ADD_CLICK = 5.4, INSERT_AT = 5.8, SAVED_AT = 6.6;
const TICK_CLICK = 9.4, UPDATE_AT = 9.8;
const ALTER_AT = 12.4;
const END_AT = 15.2, UNDO = [16.2, 17.0, 17.8], RELOAD_AT = 18.5, CLEAN_AT = 19.2, LOOP_END = 21.7;   // UNDO: column, update, insert

const caption = (num, html, on, off) =>
  `<g ${shown(on, off, 0.15)}><text x="36" y="463" class="cap"><tspan class="b">${num} · </tspan>${html}</text></g>`;

// pgrollback's log: what the app sends and what PostgreSQL runs instead.
const LOG = [
  { at: BEGIN_AT, sent: 'first connection', runs: 'BEGIN', color: '#0969da' },
  { at: INSERT_AT - 0.3, sent: 'BEGIN', runs: 'SAVEPOINT', color: '#9a6700' },
  { at: INSERT_AT, sent: 'INSERT …', runs: 'INSERT …', undo: UNDO[2] },
  { at: SAVED_AT - 0.2, sent: 'COMMIT', runs: 'RELEASE SAVEPOINT', color: '#9a6700' },
  { at: UPDATE_AT, sent: 'UPDATE …', runs: 'UPDATE …', undo: UNDO[1] },
  { at: ALTER_AT, sent: 'ALTER TABLE …', runs: 'ALTER TABLE …', undo: UNDO[0] },
  { at: END_AT, sent: 'test ends', runs: 'ROLLBACK', color: '#cf222e' },
];
const logRows = LOG.map((r, i) => {
  const y = 178 + i * 30;
  return `<g ${shown(r.at, LOOP_END)}>
  <g ${shown(r.at, r.at + 1.4, 0.3)}><rect x="360" y="${y - 18}" width="280" height="26" rx="5" fill="#fff8c5"/></g>
  <text x="368" y="${y}" class="mono">${r.sent}</text><text x="487" y="${y}" class="mono s">→</text>
  <text x="503" y="${y}" class="mono b" style="fill:${r.color ?? '#1f2328'}">${r.runs}</text>
  ${r.undo ? `<g ${shown(r.undo - 0.3, LOOP_END)}><line x1="366" y1="${y - 4}" x2="606" y2="${y - 4}" stroke="#cf222e" stroke-width="2"/><text x="632" y="${y}" text-anchor="end" font-size="15" class="b" style="fill:#cf222e">↺</text></g>` : ''}</g>`;
}).join('\n');

// Mouse pointer path over the site.
const cursor = track([
  { t: 0, o: 0, x: 250, y: 380 }, { t: TYPE_AT - 0.9, o: 0 }, { t: TYPE_AT - 0.6, o: 1 }, { t: TYPE_AT - 0.1, x: 120, y: 152 },
  { t: ADD_CLICK - 0.4, x: 120, y: 152 }, { t: ADD_CLICK, x: 262, y: 152 },
  { t: TICK_CLICK - 0.8, x: 262, y: 152 }, { t: TICK_CLICK, x: 44, y: 192 },
  { t: TICK_CLICK + 0.9, x: 44, y: 192 }, { t: TICK_CLICK + 1.6, o: 1, x: 250, y: 380 }, { t: TICK_CLICK + 1.9, o: 0 }]);
const click = (x, y, at) => `<g ${shown(at, at + 0.35, 0.1)}><circle cx="${x}" cy="${y}" r="11" fill="none" stroke="#0969da" stroke-width="2.5"/></g>`;

// Red outline and an undo arrow on a change, just before the rollback removes it.
const flash = (x, y, w, h, at) => `<g ${shown(at - 0.45, at + 0.05, 0.1)}><rect x="${x}" y="${y}" width="${w}" height="${h}" fill="#ffebe9" fill-opacity=".6" stroke="#cf222e" stroke-width="2.5"/><text x="${x + w - 4}" y="${y + 17}" text-anchor="end" font-size="15" class="b" style="fill:#cf222e">↺</text></g>`;

const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 490" width="1000" height="490" role="img" aria-labelledby="t d">
<title id="t">What pgrollback does</title>
<desc id="d">Animated infographic. A todo site is connected to PostgreSQL through pgrollback. The first connection opens one transaction. On the site a todo is added (INSERT) and another is ticked done (UPDATE); a test also alters the table. pgrollback shows what the app sends and what PostgreSQL runs: the app's BEGIN and COMMIT become savepoints, so nothing is committed. When the test ends pgrollback sends ROLLBACK: the new row, the change and the new column disappear, and the site and the database are exactly as before.</desc>
<style>
text { font-family: -apple-system, "Segoe UI", Helvetica, Arial, sans-serif; fill: #1f2328; }
.b { font-weight: 600; }
.s { fill: #59636e; }
.sm { font-size: 13px; }
.mono { font-family: ui-monospace, SFMono-Regular, Consolas, Menlo, monospace; font-size: 12.5px; }
.cap { font-size: 17px; }
.cell { fill: #f6f8fa; stroke: #d0d7de; }
.a { animation-duration: ${T}s; animation-iteration-count: infinite; animation-timing-function: ease-in-out; }
.flow { stroke-dasharray: 6 6; animation: flow 1s linear infinite; }
@keyframes flow { to { stroke-dashoffset: -12; } }
${'__CSS__'}</style>
<defs><clipPath id="typed"><rect ${track([{ t: 0, x: -150, y: 0 }, { t: TYPE_AT, x: -150, y: 0 }, { t: TYPE_AT + 0.9, x: 0, y: 0 }])} x="40" y="138" width="150" height="28"/></clipPath></defs>

<rect x="1" y="1" width="998" height="488" rx="12" fill="#fff" stroke="#d0d7de"/>

<!-- connections: site -> pgrollback -> PostgreSQL -->
<line class="flow" x1="300" y1="250" x2="350" y2="250" stroke="#0969da" stroke-width="3"/>
<line class="flow" x1="650" y1="250" x2="700" y2="250" stroke="#0969da" stroke-width="3"/>

<!-- the site -->
<text x="160" y="36" text-anchor="middle" class="b sm s">YOUR SITE (an E2E test clicks it)</text>
<rect x="20" y="48" width="280" height="352" rx="10" fill="#fff" stroke="#d0d7de" stroke-width="1.5"/>
<path d="M20,58 a10,10 0 0 1 10,-10 h260 a10,10 0 0 1 10,10 v22 h-280 z" fill="#f6f8fa"/>
<circle cx="36" cy="64" r="4" fill="#ff5f57"/><circle cx="49" cy="64" r="4" fill="#febc2e"/><circle cx="62" cy="64" r="4" fill="#28c840"/>
<rect x="76" y="55" width="210" height="18" rx="9" fill="#fff" stroke="#d0d7de"/><text x="88" y="68" font-size="11" class="s">localhost:3000</text>
<g ${shown(RELOAD_AT, RELOAD_AT + 0.6, 0.15)}><text x="276" y="68" text-anchor="end" font-size="12" class="b" style="fill:#0969da">↻</text></g>
<text x="40" y="118" font-size="22" class="b">Todos</text>
<rect x="40" y="138" width="190" height="28" rx="5" fill="#fff" stroke="#d0d7de"/>
<g ${hidden(TYPE_AT, RELOAD_AT)}><text x="50" y="157" class="sm" style="fill:#8c959f">What needs doing?</text></g>
<g ${shown(TYPE_AT, RELOAD_AT, 0.05)}><text x="50" y="157" class="sm" clip-path="url(#typed)">Buy coffee</text></g>
<rect x="238" y="138" width="48" height="28" rx="5" fill="#0969da"/><text x="262" y="157" text-anchor="middle" class="sm b" style="fill:#fff">Add</text>
${[['Buy milk', false], ['Write the report', false], ['Call the plumber', true]].map(([title, done], i) => {
  const y = 192 + i * 32;
  return `<rect x="36" y="${y - 8}" width="16" height="16" rx="3" fill="${done ? '#1a7f37' : '#fff'}" stroke="${done ? '#1a7f37' : '#8c959f'}" stroke-width="1.5"/>${done ? `<path d="M39,${y} l3,3 l6,-6" fill="none" stroke="#fff" stroke-width="2"/>` : ''}<text x="62" y="${y + 5}" class="sm"${done ? ' style="fill:#8c959f"' : ''}>${title}</text>`;
}).join('')}
<g ${shown(TICK_CLICK + 0.6, RELOAD_AT, 0.2)}><rect x="36" y="184" width="16" height="16" rx="3" fill="#1a7f37" stroke="#1a7f37" stroke-width="1.5"/><path d="M39,192 l3,3 l6,-6" fill="none" stroke="#fff" stroke-width="2"/></g>
<g ${shown(SAVED_AT + 0.2, RELOAD_AT, 0.2)}><rect x="36" y="280" width="16" height="16" rx="3" fill="#fff" stroke="#8c959f" stroke-width="1.5"/><text x="62" y="293" class="sm">Buy coffee</text><text x="284" y="293" text-anchor="end" font-size="11" class="b" style="fill:#1a7f37">new</text></g>
${click(120, 152, TYPE_AT - 0.1)}${click(262, 152, ADD_CLICK)}${click(44, 192, TICK_CLICK)}
<g ${cursor}><path d="M0,0 L0,17 L4.5,13 L8,20 L11,18.5 L7.5,12 L13,12 Z" fill="#1f2328" stroke="#fff" stroke-width="1.2"/></g>
<text x="160" y="380" text-anchor="middle" font-size="12" class="s">DATABASE_URL = …localhost<tspan class="b" style="fill:#0969da">:5433</tspan></text>

<!-- pgrollback -->
<text x="500" y="36" text-anchor="middle" class="b sm s">PGROLLBACK (the proxy in between)</text>
<rect x="350" y="48" width="300" height="352" rx="10" fill="#ddf4ff" stroke="#0969da" stroke-width="2"/>
<text x="500" y="84" text-anchor="middle" font-size="20" class="b">pgrollback <tspan font-size="14" class="s">:5433</tspan></text>
<rect x="360" y="98" width="280" height="292" rx="6" fill="#fff" stroke="#b6e3ff"/>
<text x="368" y="122" font-size="11" class="b s">YOUR APP SENDS</text><text x="503" y="122" font-size="11" class="b s">POSTGRESQL RUNS</text>
<line x1="360" y1="132" x2="640" y2="132" stroke="#d0d7de"/>
${logRows}

<!-- PostgreSQL -->
<text x="840" y="36" text-anchor="middle" class="b sm s">YOUR DEV DATABASE</text>
<rect x="700" y="48" width="280" height="352" rx="10" fill="#fff" stroke="#d0d7de" stroke-width="1.5"/>
<g transform="translate(728,82)"><ellipse cx="0" cy="-9" rx="13" ry="5" fill="#ddf4ff" stroke="#1f2328" stroke-width="2"/><path d="M-13,-9 V9 A13,5 0 0 0 13,9 V-9" fill="#ddf4ff" stroke="#1f2328" stroke-width="2"/><path d="M-13,0 A13,5 0 0 0 13,0" fill="none" stroke="#1f2328" stroke-width="1.5"/></g>
<text x="750" y="88" font-size="18" class="b">PostgreSQL <tspan font-size="14" class="s">:5432</tspan></text>
<text x="716" y="132" font-size="12" class="b s">todos</text>
<text x="722" y="156" font-size="11" class="b s">title</text><text x="862" y="156" font-size="11" class="b s">done</text>
${[['Buy milk', '—'], ['Write the report', '—'], ['Call the plumber', '✓']].map(([title, done], i) => {
  const y = 164 + i * 28;
  return `<rect class="cell" x="714" y="${y}" width="140" height="24"/><rect class="cell" x="854" y="${y}" width="44" height="24"/><text x="722" y="${y + 17}" font-size="12.5">${title}</text><text x="876" y="${y + 17}" text-anchor="middle" font-size="12.5"${done === '✓' ? ' style="fill:#1a7f37"' : ''}>${done}</text>`;
}).join('')}
<g ${shown(UPDATE_AT + 0.3, UNDO[1])}><rect x="854" y="164" width="44" height="24" fill="#fff8c5" stroke="#9a6700"/><text x="876" y="181" text-anchor="middle" font-size="12.5" class="b" style="fill:#1a7f37">✓</text></g>
<g ${shown(INSERT_AT + 0.3, UNDO[2])}><rect x="714" y="248" width="140" height="24" fill="#dafbe1" stroke="#1a7f37"/><rect x="854" y="248" width="44" height="24" fill="#dafbe1" stroke="#1a7f37"/><text x="722" y="265" font-size="12.5">Buy coffee</text><text x="876" y="265" text-anchor="middle" font-size="12.5">—</text></g>
<g ${shown(ALTER_AT + 0.3, UNDO[0])}><text x="904" y="156" font-size="11" class="b" style="fill:#8250df">priority</text>
  ${[164, 192, 220].map(y => `<rect x="898" y="${y}" width="66" height="24" fill="#fbefff" stroke="#8250df"/><text x="931" y="${y + 17}" text-anchor="middle" font-size="11" style="fill:#8250df">null</text>`).join('')}
  <g ${shown(INSERT_AT + 0.3, UNDO[2])}><rect x="898" y="248" width="66" height="24" fill="#fbefff" stroke="#8250df"/><text x="931" y="265" text-anchor="middle" font-size="11" style="fill:#8250df">null</text></g></g>

${flash(854, 164, 44, 24, UNDO[1])}${flash(714, 248, 250, 24, UNDO[2])}${flash(898, 144, 66, 104, UNDO[0])}
<g ${shown(BEGIN_AT + 0.3, CLEAN_AT - 0.4, 0.3)}>
  <rect x="708" y="112" width="264" height="172" rx="8" fill="#fff1e5" fill-opacity=".3" stroke="#bc4c00" stroke-width="2" stroke-dasharray="8 5"/>
  <text x="840" y="306" text-anchor="middle" font-size="14" class="b" style="fill:#bc4c00">open transaction</text>
  <text x="840" y="325" text-anchor="middle" font-size="12" style="fill:#bc4c00">changes are visible to the site,</text>
  <text x="840" y="341" text-anchor="middle" font-size="12" style="fill:#bc4c00">never committed</text>
</g>
<g ${shown(END_AT + 0.4, CLEAN_AT - 0.4, 0.2)}><text x="840" y="372" text-anchor="middle" font-size="15" class="b" style="fill:#cf222e">↺ ROLLBACK</text></g>
<g ${shown(CLEAN_AT, LOOP_END)}>
  <circle cx="752" cy="318" r="17" fill="#1a7f37"/><path d="M744,318 l6,6 l11,-12" fill="none" stroke="#fff" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round"/>
  <text x="778" y="314" font-size="15" class="b" style="fill:#1a7f37">exactly as before</text>
  <text x="778" y="333" font-size="12" style="fill:#1a7f37">no cleanup script needed</text>
</g>

<!-- captions -->
<rect x="16" y="420" width="968" height="56" rx="8" fill="#f6f8fa"/>
${caption(1, 'Your site connects to pgrollback (port 5433) instead of straight to PostgreSQL.', 0, BEGIN_AT)}
${caption(2, 'The first connection opens one transaction. Everything after happens inside it.', BEGIN_AT, TYPE_AT - 0.6)}
${caption(3, 'Add a todo: the app commits, but pgrollback turns COMMIT into a savepoint.', TYPE_AT - 0.6, TICK_CLICK - 0.8)}
${caption(4, 'Tick a todo: the UPDATE also stays inside the transaction.', TICK_CLICK - 0.8, ALTER_AT - 0.3)}
${caption(5, 'Schema changes too: ALTER TABLE, CREATE TABLE…', ALTER_AT - 0.3, END_AT)}
${caption(6, 'The test ends: pgrollback sends ROLLBACK and undoes every change, one by one.', END_AT, RELOAD_AT)}
${caption(7, 'Reload the site: it is back to the original data.', RELOAD_AT, CLEAN_AT)}
${caption(8, 'Site and database are exactly as before. Run the tests again, no reset.', CLEAN_AT, LOOP_END + 0.2)}
</svg>
`;

const out = svg.replace('__CSS__', css);
writeFileSync(new URL('./what-it-does.svg', import.meta.url), out);
console.log(`what-it-does.svg written (${out.length} bytes)`);
