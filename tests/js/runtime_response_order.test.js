const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const { QuizFlowGuard } = require('../../miniapp/flow_guard.js');

function boot() {
  const elements = new Map();
  function element() {
    const classes = new Set();
    return {
      children: [], dataset: {}, style: {}, disabled: false,
      classList: {
        add: (...names) => names.forEach((name) => classes.add(name)),
        remove: (...names) => names.forEach((name) => classes.delete(name)),
        contains: (name) => classes.has(name),
        toggle(name, force) { if (force) classes.add(name); else classes.delete(name); },
      },
      set textContent(value) { this.text = value; this.children = []; },
      get textContent() { return this.text || ''; },
      replaceChildren() { this.children = []; this.text = ''; },
      append(...nodes) { this.children.push(...nodes); },
      appendChild(node) { this.children.push(node); },
      addEventListener() {},
      click() { return this.onclick?.(); },
    };
  }
  function get(selector) {
    if (!elements.has(selector)) elements.set(selector, element());
    return elements.get(selector);
  }
  const tabs = ['general', 'hard', 'context'].map((name) => {
    const node = element(); node.dataset.tab = name; return node;
  });
  const screens = ['home', 'leaderboard', 'quiz', 'result'].map((id) => get('#screen-' + id));
  const options = [element(), element()];
  const document = {
    querySelector: (selector) => selector === '.tab[data-tab="general"]' ? tabs[0] : get(selector),
    querySelectorAll: (selector) => selector === '.tab' ? tabs : selector === '.screen' ? screens : selector === '.opt' ? options : [],
    createElement: element,
    addEventListener() {},
  };
  const pending = [];
  const clock = { setTimeout: () => 1, clearTimeout() {} };
  const window = { QuizFlowGuard: class extends QuizFlowGuard { constructor() { super(clock); } },
    CourseCatalog: {}, scrollTo() {}, setTimeout: clock.setTimeout };
  const context = vm.createContext({ window, document, console, clearInterval() {},
    fetch(url, request) { return new Promise((resolve) => pending.push({url, request, resolve})); } });
  const source = fs.readFileSync(path.join(__dirname, '../../miniapp/app.js'), 'utf8');
  assert.match(source, /void bootstrapMiniApp\(\);/);
  vm.runInContext(source.replace('void bootstrapMiniApp();', ''), context);
  return { tabs, options, pending, get, run: (code) => vm.runInContext(code, context) };
}

async function reply(request, body) {
  request.resolve({ ok: true, json: async () => body });
  await new Promise(setImmediate);
}

function names(env) {
  return env.get('#lbList').children.map((row) => row.children[1]?.children[0]?.textContent);
}

test('older leaderboard response cannot overwrite selected category', async () => {
  const env = boot();
  env.run('openLeaderboard()');
  const hard = env.tabs[1].click();
  await reply(env.pending[1], {users: [{first_name: 'Hard', rank: 1}]});
  await hard;
  await reply(env.pending[0], {users: [{first_name: 'General', rank: 1}]});
  assert.deepEqual(names(env), ['Hard']);
});

test('older profile response cannot overwrite leaderboard after navigation', async () => {
  const env = boot();
  const stats = env.run('openStats()');
  env.run("showScreen('home'); openLeaderboard()");
  await reply(env.pending[1], {users: [{first_name: 'General', rank: 1}]});
  await reply(env.pending[0], {entry: {total_points: 10}, history: []});
  await stats;
  assert.deepEqual(names(env), ['General']);
});

test('answer recovery renders the committed server choice rather than a conflicting retry', async () => {
  const env = boot();
  env.run("showScreen('quiz'); state.sessionId = 's'; state.question = {id:'q', question:'Q', options:['A','B']}; state.total = 1;");
  const answer = env.run('submitAnswer(1, false)');
  await reply(env.pending[0], {chosen: 0, ok: true, timed_out: false, correct_index: 0, score: 1, finished: true});
  await answer;
  assert.equal(env.run('state.answers[0].chosen'), 0);
  assert.equal(env.options[1].classList.contains('wrong'), false);
});

test('local timeout hint cannot override server confirmed replay result', async () => {
  const env = boot();
  env.run("showScreen('quiz'); state.sessionId = 's'; state.question = {id:'q', question:'Q', options:['A','B']}; state.total = 1;");
  const answer = env.run('submitAnswer(-1, true)');
  await reply(env.pending[0], {chosen: 0, ok: true, timed_out: false, correct_index: 0, score: 1, finished: true});
  await answer;
  assert.equal(env.run('state.answers[0].timedOut'), false);
});
