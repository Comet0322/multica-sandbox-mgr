// Run with node --test internal/manager/dispatch_refresh_test.cjs (Node 22+).
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const { setImmediate: flush } = require("node:timers/promises");
const script = fs.readFileSync(__dirname + "/dispatch.html", "utf8").split("<script>")[1].split("</script>")[0];

// Run the page's actual poller. Even an aborted request can deliver here,
// so the tests exercise completion checks independently of cancellation.
function page(t) {
	t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1 });
	const requests = [], nodes = {}, events = {};
	const context = {
		Date, performance: { now: Date.now }, setTimeout, clearTimeout, AbortController,
		setInterval() {},
		window: { matchMedia: () => ({ addEventListener() {} }), addEventListener() {} },
		document: {
			getElementById: id => nodes[id] ??= { style: {}, addEventListener() {} },
			addEventListener: (name, fn) => events[name] = fn,
		},
		fetch: (_, { signal }) => new Promise((resolve, reject) => requests.push({
			signal, reject, reply: body => resolve({ ok: true, json: () => body }),
		})),
	};
	vm.runInNewContext(script + "\nrender = v => { window.view = v; };", context);
	return { requests, nodes, events, refresh: context.refresh, window: context.window };
}

const two = { at: 10, pod_display: { by_uid: { a: "one", b: "two" } } };
const one = { at: 20, pod_display: { by_uid: { b: "two" } } };

for (const late of ["success", "error"]) {
	test("late " + late + " cannot replace a newer success", async t => {
		const p = page(t);
		const newer = p.refresh();
		p.requests[1].reply(one);
		await newer;
		if (late === "success") p.requests[0].reply(two);
		else p.requests[0].reject(new Error("offline"));
		await flush();
		assert.equal(p.window.view, one);
		assert.equal(p.nodes.status.className, "status");
	});
}

test("late success cannot clear a newer failure", async t => {
	const p = page(t);
	const newer = p.refresh();
	p.requests[1].reject(new Error("offline"));
	await newer;
	p.requests[0].reply(two);
	await flush();
	assert.equal(p.window.view, undefined);
	assert.equal(p.nodes.status.className, "status stale");
});

test("stalled body expires the grid, keeps logical data and recovers", async t => {
	const p = page(t);
	p.requests[0].reply(two);
	await flush();
	const stalled = p.refresh();
	const body = Promise.withResolvers();
	p.requests[1].reply(body.promise);
	await flush();
	t.mock.timers.tick(10000);
	assert.ok(p.requests[1].signal.aborted);
	assert.equal(p.nodes.status.className, "status stale");
	assert.equal(p.window.view.at, two.at);
	assert.equal(p.window.view.pod_display, undefined);
	body.resolve(two);
	await stalled;
	assert.equal(p.window.view.pod_display, undefined);
	const fresh = p.refresh();
	p.requests[2].reply(one);
	await fresh;
	assert.equal(p.window.view, one);
});

test("resume after sleep expires the display and rejects delayed delivery before timers fire", async t => {
	const p = page(t);
	p.requests[0].reply(two);
	await flush();
	const delayed = p.refresh();
	t.mock.timers.setTime(30000);
	p.events.visibilitychange();
	assert.equal(p.window.view.pod_display, undefined);
	p.requests[1].reply(two);
	await delayed;
	assert.equal(p.nodes.status.className, "status stale");
	assert.equal(p.window.view.pod_display, undefined);
});

test("no new poll leaves the last reading visibly expired", async t => {
	const p = page(t);
	p.requests[0].reply(two);
	await flush();
	t.mock.timers.tick(20000);
	assert.equal(p.nodes.status.className, "status stale");
	assert.equal(p.window.view.pod_display, undefined);
});
