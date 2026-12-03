'use strict';
// admin_console.js: a reply that isn't JSON (a proxy error page, or the HTML offline
// page Traefik serves in place of a 503) makes r.json() reject. The run button must
// recover instead of sitting on "Dispatching…", and live polling must keep going.
const test = require('node:test');
const assert = require('node:assert');
const { loadScript } = require('./load');

// Minimal DOM: elements register themselves by id, and document.querySelector('#id')
// returns (or lazily creates) the element with that id.
function fakeDom() {
    const byId = {};
    function makeEl(tag) {
        const listeners = {};
        let id = '';
        const e = {
            tagName: tag, children: [], hidden: false, disabled: false, checked: false,
            dataset: {}, style: {}, className: '', value: '', innerHTML: '', textContent: '',
            scrollTop: 0, scrollHeight: 0,
            get id() { return id; },
            set id(v) { id = v; byId[v] = e; },
            classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
            appendChild(c) { e.children.push(c); return c; },
            addEventListener(t, fn) { (listeners[t] = listeners[t] || []).push(fn); },
            fire(t, ev) { (listeners[t] || []).forEach((fn) => fn(ev || { target: e, stopPropagation() {} })); },
            querySelector: () => null,
            querySelectorAll: () => [],
            closest: () => null,
            contains: () => false,
            scrollIntoView() {},
        };
        return e;
    }
    const get = (id) => byId[id] || (() => { const n = makeEl('div'); n.id = id; return n; })();
    const document = {
        createElement: makeEl,
        querySelector: (sel) => (sel[0] === '#' ? get(sel.slice(1)) : null),
        getElementById: get,
        addEventListener() {},
    };
    return { document, get };
}

const jsonReply = (status, data) => ({ ok: status < 400, status, json: () => Promise.resolve(data) });
const htmlReply = (status) => ({
    ok: status < 400, status,
    json: () => Promise.reject(new SyntaxError('Unexpected token < in JSON')),
});

const flush = async () => { for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r)); };

function boot(routes) {
    const { document, get } = fakeDom();
    const timers = [];
    const window = { ADMIN_CONSOLE: { base: '/ac/', csrfToken: 't' }, alert() {} };
    const fetches = [];
    loadScript('admin_console.js', {
        window, document, URLSearchParams,
        setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; },
        clearTimeout() {},
        fetch: (url) => {
            fetches.push(url);
            const route = routes.find(([re]) => re.test(url));
            // .then() turns a throwing route into a rejected fetch, like a network error.
            return Promise.resolve().then(() => (route ? route[1](url) : jsonReply(404, { error: 'no route' })));
        },
    });
    return {
        get, timers, fetches,
        async openCommand(name) {
            get('ac-sidebar').fire('click', { target: { closest: () => ({ dataset: { command: name } }) } });
            await flush();
        },
        runTimers(ms) {
            const due = timers.splice(0).filter((t) => ms == null || t.ms === ms);
            due.forEach((t) => t.fn());
        },
        logLines: () => get('ac-log-body').children.map((c) => c.textContent),
    };
}

const DETAIL = { name: 'demo', category: 'misc', runnable: true, fields: [], recent_runs: [] };

test('run button recovers when the run reply is not JSON', async () => {
    const page = boot([
        [/command\/demo\/run\/$/, () => htmlReply(503)],
        [/command\/demo\/$/, () => jsonReply(200, DETAIL)],
        [/build\/$/, () => jsonReply(200, { valid: true, command_line: 'manage.py demo' })],
    ]);
    await page.openCommand('demo');
    const btn = page.get('ac-execute');
    const idle = btn.innerHTML;
    assert.match(idle, /Execute/);

    btn.fire('click');
    assert.match(btn.innerHTML, /Dispatching/);
    await flush();

    assert.strictEqual(btn.innerHTML, idle);
    assert.strictEqual(btn.disabled, false);
    assert.deepStrictEqual(page.logLines(), ['[ERROR] Could not reach the server.\n']);
    assert.strictEqual(page.get('ac-log-status').textContent, 'failed');
});

test('run button recovers when the request itself fails', async () => {
    const page = boot([
        [/command\/demo\/run\/$/, () => { throw new TypeError('Failed to fetch'); }],
        [/command\/demo\/$/, () => jsonReply(200, DETAIL)],
        [/build\/$/, () => jsonReply(200, { valid: true, command_line: 'x' })],
    ]);
    await page.openCommand('demo');
    const btn = page.get('ac-execute');
    const idle = btn.innerHTML;
    btn.fire('click');
    await flush();
    assert.strictEqual(btn.innerHTML, idle);
    assert.deepStrictEqual(page.logLines(), ['[ERROR] Could not reach the server.\n']);
    assert.strictEqual(page.get('ac-log-status').textContent, 'failed');
});

test('polling keeps going after a non-JSON poll reply', async () => {
    let polls = 0;
    const page = boot([
        [/command\/demo\/run\/$/, () => jsonReply(200, { run_id: 7 })],
        [/run\/7\/poll\//, () => (++polls === 1 ? htmlReply(503)
            : jsonReply(200, { status: 'completed', chunk: 'data: hi\n\n', offset: 10 }))],
        [/command\/demo\/$/, () => jsonReply(200, DETAIL)],
        [/build\/$/, () => jsonReply(200, { valid: true, command_line: 'x' })],
    ]);
    await page.openCommand('demo');
    page.get('ac-execute').fire('click');
    await flush();
    assert.strictEqual(polls, 1);

    page.runTimers(3000); // the retry scheduled by the .catch
    await flush();
    assert.strictEqual(polls, 2);
    assert.strictEqual(page.get('ac-log-status').textContent, 'completed');
    assert.ok(page.logLines().includes('hi\n'));
});
