(() => {
'use strict';

const OPS = [['gt', 'is above'], ['gte', 'is at least'], ['lt', 'is below'], ['lte', 'is at most'], ['crosses_above', 'crosses above'], ['crosses_below', 'crosses below']];
const OP_TEXT = Object.fromEntries(OPS);
const INTERVALS = ['1min', '5min', '15min', '30min', '1h', '2h', '4h', '1day'];
const INDICATORS = ['rsi', 'sma', 'ema', 'macd', 'bbands', 'roc', 'adx', 'atr', 'cci', 'stoch', 'willr', 'obv', 'mfi'];
const OUTPUTS = { macd: ['macd', 'macd_signal', 'macd_hist'], bbands: ['upper_band', 'middle_band', 'lower_band'] };
const DEFAULT_PERIOD = { rsi: 14, sma: 20, ema: 20, roc: 9, bbands: 20, adx: 14, atr: 14, cci: 20, willr: 14, mfi: 14 };
const DAILY_INTERVALS = new Set(['1day', '1week', '1month']);

const $ = (s, r = document) => r.querySelector(s);

function h(tag, props = {}, ...kids) {
  const e = document.createElement(tag);
  let value;
  for (const [k, v] of Object.entries(props)) {
    if (v == null || v === false) continue;
    if (k === 'class') e.className = v;
    else if (k === 'value') value = v;
    else if (k.startsWith('on')) e.addEventListener(k.slice(2), v);
    else if (v === true) e.setAttribute(k, '');
    else e.setAttribute(k, v);
  }
  for (const c of kids.flat(Infinity)) {
    if (c == null || c === false) continue;
    e.append(c.nodeType ? c : document.createTextNode(c));
  }
  if (value !== undefined) e.value = value;
  return e;
}

const opt = (value, label, selected) => h('option', { value, selected: selected }, label ?? value);

const newPrice = () => ({ kind: 'price' });
const newValue = (v = '') => ({ kind: 'value', v: String(v) });
const newInd = (name = 'rsi', interval = '5min', period = '') => ({ kind: 'indicator', name, interval, period: String(period || DEFAULT_PERIOD[name] || ''), output: '' });
const newField = (path = '') => ({ kind: 'field', path });
const newNews = (contains = '') => ({ kind: 'news', contains });
const cmp = (left, op, right) => ({ type: 'cmp', left, op, right });
const group = (mode, children) => ({ type: 'group', mode, children });

const state = {
  user: localStorage.getItem('alerts-user') || 'trader-1',
  symbols: [],
  root: null,
  jsonMode: false,
  rules: [],
  alerts: [],
  seen: new Set(),
  fired: new Map(),
  cursor: new Date(Date.now() - 24 * 3600 * 1000).toISOString(),
  first: true,
};

// [group, label, condition]: the template picker shows them grouped.
const TEMPLATES = [
  ['Price', 'Price crosses above a level', () => group('all', [cmp(newPrice(), 'crosses_above', newValue())])],
  ['Price', 'Price crosses above SMA 20', () => group('all', [cmp(newPrice(), 'crosses_above', newInd('sma', '5min'))])],
  ['Price', 'Dip with weak momentum', () => group('all', [cmp(newPrice(), 'crosses_below', newValue()), cmp(newInd('rsi', '5min'), 'lt', newValue(40))])],
  ['Indicators', 'RSI oversold on 5min', () => group('all', [cmp(newInd('rsi', '5min'), 'lt', newValue(30))])],
  ['Indicators', 'Below the lower Bollinger band', () => group('all', [cmp(newPrice(), 'crosses_below', Object.assign(newInd('bbands', '1h'), { output: 'lower_band' }))])],
  ['Daily', 'Golden cross on daily', () => group('all', [cmp(newInd('sma', '1day', 50), 'crosses_above', newInd('sma', '1day', 200))])],
  ['News and fundamentals', 'Fresh news', () => group('all', [cmp(newNews(), 'gt', newValue(0))])],
  ['News and fundamentals', 'Earnings beat', () => group('all', [cmp(newField('earnings.earnings.0.surprise_prc'), 'gt', newValue(5))])],
];

function operandJSON(o, lenient) {
  switch (o.kind) {
    case 'price': return { price: {} };
    case 'value': {
      if (o.v === '' || Number.isNaN(Number(o.v))) {
        if (lenient) return { value: o.v === '' ? '' : o.v };
        throw new Error('Enter a number for every value, or pick another operand.');
      }
      return { value: Number(o.v) };
    }
    case 'indicator': {
      const i = { name: o.name.trim().toLowerCase(), interval: o.interval };
      if (o.period !== '') i.time_period = Number(o.period);
      if (o.output && OUTPUTS[i.name]) i.output = o.output;
      return { indicator: i };
    }
    case 'field':
      if (!o.path.trim() && !lenient) throw new Error('Enter a field path such as earnings.earnings.0.surprise_prc.');
      return { field: o.path.trim() };
    case 'news':
      return { news: o.contains.trim() ? { contains: o.contains.trim() } : {} };
  }
  throw new Error('Unknown operand');
}

function nodeJSON(n, lenient) {
  if (n.type === 'group') return { [n.mode]: n.children.map(c => nodeJSON(c, lenient)) };
  return { left: operandJSON(n.left, lenient), op: n.op, right: operandJSON(n.right, lenient) };
}

function conditionJSON(lenient) {
  const r = state.root;
  if (r.children.length === 1 && r.children[0].type === 'cmp') return nodeJSON(r.children[0], lenient);
  return nodeJSON(r, lenient);
}

function operandFromJSON(o) {
  if ('price' in o) return newPrice();
  if ('value' in o) return newValue(o.value);
  if ('indicator' in o) {
    const i = o.indicator;
    return { kind: 'indicator', name: i.name, interval: i.interval, period: i.time_period == null ? '' : String(i.time_period), output: i.output || '' };
  }
  if ('field' in o) return newField(o.field);
  if ('news' in o) return newNews((o.news && o.news.contains) || '');
  throw new Error('Unknown operand: expected one of value, price, indicator, field, news.');
}

function nodeFromJSON(c) {
  if (c && (c.all || c.any)) {
    const mode = c.all ? 'all' : 'any';
    return group(mode, c[mode].map(nodeFromJSON));
  }
  if (c && c.op) return cmp(operandFromJSON(c.left), c.op, operandFromJSON(c.right));
  throw new Error('Condition must contain all, any or left/op/right.');
}

function rootFromJSON(c) {
  const n = nodeFromJSON(c);
  return n.type === 'group' ? n : group('all', [n]);
}

function isDailyCond(c) {
  let daily = false, intraday = false, news = false, crossing = false;
  (function walk(n) {
    if (n.all || n.any) return (n.all || n.any).forEach(walk);
    if (/^crosses/.test(n.op)) crossing = true;
    for (const o of [n.left, n.right]) {
      if (!o) continue;
      if (o.news) news = true;
      if (o.field != null) daily = true;
      if (o.indicator) (DAILY_INTERVALS.has(o.indicator.interval) ? (daily = true) : (intraday = true));
    }
  })(c);
  return { daily, intraday, news, crossing };
}

function operandNodes(o) {
  if (o.price) return h('span', { class: 'tok' }, 'price');
  if ('value' in o) return o.value === '' || o.value == null ? h('span', { class: 'tok empty' }, 'a number') : h('span', { class: 'tok' }, String(o.value));
  if (o.indicator) {
    const i = o.indicator;
    const label = [i.name.toUpperCase(), i.time_period, i.output ? '(' + i.output.replace(/_/g, ' ') + ')' : ''].filter(Boolean).join(' ');
    return h('span', { class: 'tok' }, `${label} on ${i.interval}`);
  }
  if (o.field != null) return h('span', { class: 'tok' }, o.field || 'a field');
  if (o.news) return h('span', { class: 'tok' }, o.news.contains ? `fresh news mentioning "${o.news.contains}"` : 'fresh news');
  return h('span', { class: 'tok empty' }, '?');
}

function condNodes(c, nested) {
  if (c.all || c.any) {
    const key = c.all ? 'all' : 'any';
    const parts = c[key].map(x => condNodes(x, true));
    const out = [];
    parts.forEach((p, i) => { if (i) out.push(` ${key === 'all' ? 'and' : 'or'} `); out.push(...p); });
    return nested && parts.length > 1 ? ['(', ...out, ')'] : out;
  }
  if (c.left && c.left.news && ((c.op === 'gt' && c.right && c.right.value === 0) || (c.op === 'gte' && c.right && c.right.value === 1))) {
    return ['there is ', operandNodes(c.left)];
  }
  const dir = /above|gt/.test(c.op) ? 'dir-up' : 'dir-down';
  return [operandNodes(c.left), ' ', h('span', { class: `tok op ${dir}` }, OP_TEXT[c.op] || c.op), ' ', operandNodes(c.right)];
}

function sentenceNodes(cond, symbols) {
  const syms = symbols.length ? symbols.flatMap((s, i) => [i ? ', ' : '', h('span', { class: 'tok sym' }, s)]) : [h('span', { class: 'tok empty' }, 'pick a symbol')];
  return ['Alert me when ', ...condNodes(cond, false), ' for ', ...syms, '.'];
}

function conditionText(cond) {
  const d = document.createElement('div');
  d.append(...condNodes(cond, false));
  return d.textContent;
}

function modeHint(cond) {
  const m = isDailyCond(cond);
  if (m.news && m.intraday) return { text: 'News rules use daily data only: pick interval 1day or create a separate stream rule.', bad: true };
  if (m.news && m.crossing) return { text: 'News rules are checked once per news item: use above/below instead of crosses.', bad: true };
  if (m.news) return { text: 'Checked once for every news item published after the rule is created (polled every few minutes).' };
  if (m.daily && m.intraday) return { text: 'This mixes intraday and daily data. Split it into two rules.', bad: true };
  if (m.daily) return { text: 'Checked once per daily close.' };
  return { text: 'Checked on every tick.' };
}

function updatePreview() {
  let cond;
  try { cond = conditionJSON(true); } catch (e) { return; }
  $('#sentence').replaceChildren(...sentenceNodes(cond, state.symbols));
  const hint = modeHint(cond);
  const el = $('#mode-hint');
  el.textContent = hint.text;
  el.className = 'small mt-2 ' + (hint.bad ? 'text-danger' : 'text-secondary');
  if (state.jsonMode) return;
}

function renderChips() {
  const box = $('#chips');
  const input = $('#symbols-input');
  box.querySelectorAll('.chip').forEach(c => c.remove());
  state.symbols.forEach((s, i) => {
    box.insertBefore(h('span', { class: 'chip' }, s, h('button', { type: 'button', 'aria-label': `Remove ${s}`, onclick: () => { state.symbols.splice(i, 1); renderChips(); updatePreview(); } }, '×')), input);
  });
}

function addSymbols(text) {
  for (const s of text.split(/[\s,]+/)) {
    const v = s.trim().toUpperCase();
    if (v && !state.symbols.includes(v)) state.symbols.push(v);
  }
  renderChips();
  updatePreview();
}

function operandEditor(o) {
  const kind = h('select', { class: 'form-select form-select-sm kind', 'aria-label': 'Operand type', value: o.kind, onchange: e => { setKind(o, e.target.value); renderBuilder(); } },
    opt('price', 'Price'), opt('value', 'Number'), opt('indicator', 'Indicator'), opt('field', 'Fundamental field'), opt('news', 'News'));
  const wrap = h('div', { class: 'operand' }, kind);
  if (o.kind === 'value') {
    wrap.append(h('input', { class: 'form-control form-control-sm', type: 'number', step: 'any', placeholder: 'e.g. 1.085', 'aria-label': 'Number', value: o.v, oninput: e => { o.v = e.target.value; updatePreview(); } }));
  } else if (o.kind === 'indicator') {
    wrap.append(...[
      h('input', { class: 'form-control form-control-sm', list: 'ind-names', 'aria-label': 'Indicator', value: o.name, onchange: e => { o.name = e.target.value.trim().toLowerCase(); if (!o.period && DEFAULT_PERIOD[o.name]) o.period = String(DEFAULT_PERIOD[o.name]); if (!OUTPUTS[o.name]) o.output = ''; else if (!o.output) o.output = OUTPUTS[o.name][0]; renderBuilder(); } }),
      h('select', { class: 'form-select form-select-sm', 'aria-label': 'Interval', value: o.interval, onchange: e => { o.interval = e.target.value; updatePreview(); } }, INTERVALS.map(i => opt(i))),
      h('input', { class: 'form-control form-control-sm', type: 'number', min: 1, placeholder: 'period', 'aria-label': 'Period', value: o.period, oninput: e => { o.period = e.target.value; updatePreview(); } }),
      OUTPUTS[o.name] ? h('select', { class: 'form-select form-select-sm', 'aria-label': 'Output', value: o.output || OUTPUTS[o.name][0], onchange: e => { o.output = e.target.value; updatePreview(); } }, OUTPUTS[o.name].map(x => opt(x, x.replace(/_/g, ' ')))) : null].filter(Boolean));
    if (OUTPUTS[o.name] && !o.output) o.output = OUTPUTS[o.name][0];
  } else if (o.kind === 'field') {
    wrap.append(h('input', { class: 'form-control form-control-sm font-monospace', placeholder: 'earnings.earnings.0.surprise_prc', 'aria-label': 'Field path', value: o.path, oninput: e => { o.path = e.target.value; updatePreview(); } }));
  } else if (o.kind === 'news') {
    wrap.append(h('input', { class: 'form-control form-control-sm', placeholder: 'title contains (optional), e.g. dividend', 'aria-label': 'News title contains', value: o.contains, oninput: e => { o.contains = e.target.value; updatePreview(); } }));
  }
  return wrap;
}

function setKind(o, kind) {
  const fresh = { price: newPrice, value: newValue, indicator: () => newInd(), field: newField, news: () => newNews() }[kind]();
  for (const k of Object.keys(o)) delete o[k];
  Object.assign(o, fresh);
}

function renderGroup(g, parent, depth) {
  const el = h('div', { class: `group ${g.mode}` });
  const head = h('div', { class: 'd-flex align-items-center gap-2 mb-2' },
    h('select', { class: 'form-select form-select-sm w-auto fw-semibold', 'aria-label': 'Combine conditions', value: g.mode, onchange: e => { g.mode = e.target.value; renderBuilder(); } },
      opt('all', 'All of these must be true'), opt('any', 'Any one of these is enough')),
    depth > 0 ? h('button', { type: 'button', class: 'btn btn-sm btn-quiet ms-auto', onclick: () => { parent.children.splice(parent.children.indexOf(g), 1); renderBuilder(); } }, 'Remove group') : null);
  el.append(head);
  g.children.forEach(c => {
    if (c.type === 'group') { el.append(renderGroup(c, g, depth + 1)); return; }
    const canRemove = g.children.length > 1 || depth > 0;
    el.append(h('div', { class: 'cmp' },
      operandEditor(c.left),
      h('select', { class: 'form-select form-select-sm', 'aria-label': 'Operator', value: c.op, onchange: e => { c.op = e.target.value; updatePreview(); } }, OPS.map(([v, l]) => opt(v, l))),
      operandEditor(c.right),
      h('button', { type: 'button', class: 'btn btn-sm btn-icon remove', 'aria-label': 'Remove condition', title: 'Remove condition', disabled: !canRemove, onclick: () => { g.children.splice(g.children.indexOf(c), 1); renderBuilder(); } }, '×')));
  });
  el.append(h('div', { class: 'd-flex gap-1 mt-2' },
    h('button', { type: 'button', class: 'btn btn-sm btn-add', onclick: () => { g.children.push(cmp(newPrice(), 'gt', newValue())); renderBuilder(); } }, '+ Add condition'),
    depth < 3 ? h('button', { type: 'button', class: 'btn btn-sm btn-quiet', onclick: () => { g.children.push(group(g.mode === 'all' ? 'any' : 'all', [cmp(newPrice(), 'gt', newValue())])); renderBuilder(); } }, '+ Add group') : null));
  return el;
}

function renderBuilder() {
  $('#builder').replaceChildren(renderGroup(state.root, null, 0));
  updatePreview();
}

function renderTemplates() {
  const groups = new Map();
  TEMPLATES.forEach(([g, label], i) => {
    if (!groups.has(g)) groups.set(g, h('optgroup', { label: g }));
    groups.get(g).append(opt(String(i), label));
  });
  const sel = $('#template');
  sel.replaceChildren(opt('', 'Blank condition'), ...groups.values());
  sel.addEventListener('change', () => {
    state.root = sel.value === '' ? blankRoot() : TEMPLATES[+sel.value][2]();
    setJsonMode(false, true);
    renderBuilder();
    $('#form-error').classList.add('d-none');
  });
}

const blankRoot = () => group('all', [cmp(newPrice(), 'crosses_above', newValue())]);

function resetForm() {
  state.root = blankRoot(); state.symbols = [];
  $('#name').value = ''; $('#template').value = ''; $('#symbols-input').value = '';
  $('#form-error').classList.add('d-none');
  setJsonMode(false, true);
  renderChips(); renderBuilder();
}

function openCompose() {
  $('#compose').showModal();
  $('#symbols-input').focus();
}

function setJsonMode(on, silent) {
  if (on === state.jsonMode) return;
  if (on) {
    try { $('#json').value = JSON.stringify(conditionJSON(true), null, 2); } catch (e) { return fail(e.message); }
  } else if (!silent) {
    try { state.root = rootFromJSON(JSON.parse($('#json').value)); } catch (e) { $('#mode-json').checked = true; return fail('The JSON cannot be shown in the builder: ' + e.message); }
  }
  state.jsonMode = on;
  $('#mode-build').checked = !on;
  $('#mode-json').checked = on;
  $('#builder').classList.toggle('d-none', on);
  $('#json-pane').classList.toggle('d-none', !on);
  if (!on) renderBuilder();
}

function fail(msg) {
  const el = $('#form-error');
  el.textContent = msg;
  el.classList.remove('d-none');
}

let toastTimer;
function toast(msg, kind = 'dark') {
  const t = $('#toast');
  t.className = `toast show align-items-center border-0 text-bg-${kind}`;
  $('#toast-body').textContent = msg;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => t.classList.remove('show'), 2800);
}

const userPath = () => `/users/${encodeURIComponent(state.user)}`;

async function api(method, path, body) {
  const res = await fetch(userPath() + path, { method, headers: body ? { 'Content-Type': 'application/json' } : undefined, body: body ? JSON.stringify(body) : undefined });
  let data = null;
  try { data = await res.json(); } catch (e) { /* empty body */ }
  return { ok: res.ok, status: res.status, data };
}

async function createRule() {
  $('#form-error').classList.add('d-none');
  let condition;
  try {
    condition = state.jsonMode ? JSON.parse($('#json').value) : conditionJSON(false);
  } catch (e) { return fail(e.message); }
  if (!state.symbols.length) { const v = $('#symbols-input').value.trim(); if (v) addSymbols(v); }
  if (!state.symbols.length) return fail('Add at least one symbol, for example EUR/USD.');
  const name = $('#name').value.trim();
  const btn = $('#create');
  btn.disabled = true;
  try {
    const r = await api('POST', '/rules', { name, symbols: state.symbols, condition });
    if (!r.ok) return fail((r.data && r.data.error) || `The engine answered ${r.status}.`);
    toast('Rule created', 'success');
    $('#compose').close();
    resetForm();
    await loadRules(r.data && r.data.rule_id);
  } catch (e) {
    fail('Cannot reach the engine. Check that it is running and try again.');
  } finally { btn.disabled = false; }
}

function ruleCard(r) {
  const cond = r.condition;
  const m = isDailyCond(cond);
  const fired = state.fired.get(r.rule_id) || 0;
  const out = h('div', { class: 'backtest-out d-none' });
  const card = h('article', { class: 'rule-card', id: 'rule-' + r.rule_id },
    h('div', { class: 'rule-head' },
      h('div', { class: 'me-auto' },
        r.name ? h('div', { class: 'rule-name' }, r.name) : null,
        h('div', { class: 'meta' }, `${m.news ? 'Checks each fresh news item' : m.daily ? 'Checks the daily close' : 'Checks every tick'}, created ${fmtTime(r.created_at)}`)),
      h('span', { class: fired ? 'fired' : 'fired none' }, fired ? `Fired ${fired}×` : 'Not fired yet')),
    h('div', { class: 'rule-sentence' }, ...sentenceNodes(cond, r.symbols)),
    h('div', { class: 'rule-actions' },
        h('button', { type: 'button', class: 'btn btn-sm btn-quiet', disabled: m.intraday || m.news, title: m.news ? 'News rules fire only on news published after they are created.' : m.intraday ? 'Backtests use daily candles; this rule needs intraday data.' : 'Replay this rule over the last 30 trading days', onclick: () => backtest(r, out) }, 'Backtest 30 days'),
        deleteButton(r)),
    out);
  return card;
}

function deleteButton(r) {
  let armed = false, timer;
  const b = h('button', { type: 'button', class: 'btn btn-sm btn-quiet danger ms-auto' }, 'Delete');
  b.addEventListener('click', async () => {
    if (!armed) {
      armed = true;
      b.textContent = 'Click again to delete';
      b.classList.add('armed');
      timer = setTimeout(() => { armed = false; b.textContent = 'Delete'; b.classList.remove('armed'); }, 3000);
      return;
    }
    clearTimeout(timer);
    const res = await api('DELETE', `/rules/${encodeURIComponent(r.rule_id)}`);
    if (res.ok) { toast('Rule deleted'); loadRules(); } else toast((res.data && res.data.error) || 'Could not delete the rule', 'danger');
  });
  return b;
}

async function backtest(r, out) {
  out.classList.remove('d-none');
  out.replaceChildren(h('span', { class: 'text-secondary' }, 'Replaying the last 30 trading days…'));
  try {
    const res = await api('GET', `/rules/${encodeURIComponent(r.rule_id)}/backtest?days=30`);
    if (!res.ok) { out.replaceChildren(h('div', { class: 'text-danger' }, (res.data && res.data.error) || `Backtest failed (${res.status}).`)); return; }
    const alerts = res.data.alerts || [];
    if (!alerts.length) { out.replaceChildren(h('div', { class: 'text-secondary' }, 'It would not have fired in the last 30 trading days.')); return; }
    out.replaceChildren(
      h('div', { class: 'mb-1 fw-semibold' }, `It would have fired ${alerts.length} time${alerts.length > 1 ? 's' : ''}:`),
      h('table', { class: 'table table-sm mb-0' }, h('tbody', {}, alerts.map(a => h('tr', {}, h('td', {}, String(a.triggered_at).slice(0, 10)), h('td', { class: 'fw-semibold' }, a.symbol), h('td', { class: 'text-end' }, fmtValues(a.values)))))));
  } catch (e) { out.replaceChildren(h('div', { class: 'text-danger' }, 'Cannot reach the engine.')); }
}

function fmtNum(x) { return String(+x.toPrecision(8)); }

function fmtValues(v) {
  if (!v) return '';
  return Object.entries(v).map(([k, x]) => `${k} ${typeof x === 'number' ? fmtNum(x) : x}`).join(', ');
}

function fmtTime(iso) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const today = new Date().toDateString() === d.toDateString();
  return today ? d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : d.toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
}

function renderRules(flashId) {
  $('#rules-count').textContent = state.rules.length;
  if (!state.rules.length) {
    $('#rules').replaceChildren(h('div', { class: 'empty-state' },
      h('p', { class: 'mb-3' }, 'No rules yet. A rule watches symbols and fires an alert when its condition becomes true.'),
      h('button', { type: 'button', class: 'btn btn-primary btn-sm', onclick: openCompose }, 'Create a rule')));
    return;
  }
  const cards = state.rules.slice().reverse().map(ruleCard);
  $('#rules').replaceChildren(...cards);
  if (flashId) { const c = document.getElementById('rule-' + flashId); if (c) c.classList.add('fresh'); }
}

async function loadRules(flashId) {
  const res = await api('GET', '/rules');
  if (res.ok) { state.rules = res.data.rules || []; renderRules(flashId); }
}

function renderFeed(freshIds) {
  $('#alerts-count').textContent = state.alerts.length;
  if (!state.alerts.length) {
    $('#feed').replaceChildren(h('div', { class: 'empty-state' }, 'Nothing has fired yet. Alerts appear here the moment a rule triggers.'));
    return;
  }
  const names = new Map(state.rules.map(r => [r.rule_id, r.name || conditionText(r.condition)]));
  $('#feed').replaceChildren(...state.alerts.map(a => {
    const v = a.values || {};
    const main = typeof v.price === 'number' ? fmtNum(v.price) : '';
    const rest = Object.entries(v).filter(([k]) => !(k === 'price' && main)).map(([k, x]) => `${k} ${typeof x === 'number' ? fmtNum(x) : x}`).join(', ');
    return h('div', { class: 'alert-item' + (freshIds.has(a.alert_id) ? ' fresh' : '') },
      h('div', { class: 'who' },
        h('div', { class: 'sym' }, a.symbol),
        h('div', { class: 'rule' }, names.get(a.rule_id) || 'Deleted rule'),
        rest ? h('div', { class: 'vals' }, rest) : null),
      h('div', { class: 'when' },
        main ? h('div', { class: 'price' }, main) : null,
        h('time', { datetime: a.triggered_at }, fmtTime(a.triggered_at))));
  }));
}

let lastRuleFlash = null;
async function pollAlerts() {
  try {
    // Ask again for the last 10 s: detected_at is stamped before the commit, so
    // an alert can become visible after a later one; seen ids drop the repeats.
    const since = new Date(Date.parse(state.cursor) - 10000).toISOString();
    const res = await api('GET', `/alerts?since=${encodeURIComponent(since)}`);
    setConn(res.ok);
    if (!res.ok) return;
    const fresh = new Set();
    for (const a of res.data.alerts || []) {
      if (state.seen.has(a.alert_id)) continue;
      state.seen.add(a.alert_id);
      state.alerts.unshift(a);
      state.fired.set(a.rule_id, (state.fired.get(a.rule_id) || 0) + 1);
      if (!state.first) { fresh.add(a.alert_id); lastRuleFlash = a.rule_id; }
      if (a.detected_at > state.cursor) state.cursor = a.detected_at;
    }
    if (fresh.size || state.first) {
      state.alerts.sort((x, y) => (y.detected_at > x.detected_at ? 1 : -1));
      state.alerts.length = Math.min(state.alerts.length, 200);
      renderFeed(fresh);
      renderRules(lastRuleFlash);
      if (fresh.size && !state.first) toast(`${fresh.size} new alert${fresh.size > 1 ? 's' : ''}`, 'warning');
    }
    state.first = false;
  } catch (e) { setConn(false); }
}

function setConn(ok) {
  const c = $('#conn');
  c.className = 'conn ' + (ok ? 'ok' : 'bad');
  $('#conn-text').textContent = ok ? 'live' : 'offline';
}

function resetUser() {
  state.alerts = []; state.seen = new Set(); state.fired = new Map(); state.first = true;
  state.cursor = new Date(Date.now() - 24 * 3600 * 1000).toISOString();
  renderFeed(new Set());
  loadRules().then(pollAlerts);
}

function init() {
  document.body.append(h('datalist', { id: 'ind-names' }, INDICATORS.map(i => h('option', { value: i }))));
  $('#user').value = state.user;
  $('#user').addEventListener('change', e => {
    state.user = e.target.value.trim() || 'trader-1';
    e.target.value = state.user;
    localStorage.setItem('alerts-user', state.user);
    resetUser();
  });
  const input = $('#symbols-input');
  input.addEventListener('keydown', e => {
    if (e.key === 'Enter' || e.key === ',' || e.key === ' ') { if (input.value.trim()) { e.preventDefault(); addSymbols(input.value); input.value = ''; } else if (e.key === 'Enter') { e.preventDefault(); } }
    else if (e.key === 'Backspace' && !input.value && state.symbols.length) { state.symbols.pop(); renderChips(); updatePreview(); }
  });
  input.addEventListener('change', () => { if (input.value.trim()) { addSymbols(input.value); input.value = ''; } });
  $('#chips').addEventListener('click', () => input.focus());
  $('#mode-build').addEventListener('change', () => setJsonMode(false));
  $('#mode-json').addEventListener('change', () => setJsonMode(true));
  $('#json').addEventListener('input', () => { try { const c = JSON.parse($('#json').value); $('#sentence').replaceChildren(...sentenceNodes(c, state.symbols)); const hint = modeHint(c); $('#mode-hint').textContent = hint.text; } catch (e) { /* keep the last sentence while typing */ } });
  $('#create').addEventListener('click', createRule);
  $('#reset').addEventListener('click', resetForm);
  $('#open-new').addEventListener('click', openCompose);
  const dlg = $('#compose');
  dlg.querySelectorAll('[data-close]').forEach(b => b.addEventListener('click', () => dlg.close()));
  // A click on the backdrop lands on the dialog element itself.
  dlg.addEventListener('click', e => { if (e.target === dlg) dlg.close(); });
  $('#compose-form').addEventListener('submit', e => e.preventDefault());
  state.root = blankRoot();
  renderTemplates();
  renderChips();
  renderBuilder();
  renderFeed(new Set());
  renderRules();
  loadRules().then(pollAlerts);
  setInterval(pollAlerts, 1500);
  setInterval(loadRules, 15000);
}

init();
})();
