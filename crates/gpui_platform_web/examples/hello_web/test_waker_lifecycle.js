const state = {
    pending: 0,
    maximumPending: 0,
    timers: 0,
    idleTimeouts: [],
};
window.wakerLifecycleTest = state;
const waitAsync = Atomics.waitAsync;
Atomics.waitAsync = function (view, index, value, timeout) {
    const result = waitAsync.call(this, view, index, value, timeout);
    if (result.async) {
        state.pending++;
        state.maximumPending = Math.max(state.maximumPending, state.pending);
        result.value.then(
            () => state.pending--,
            () => state.pending--,
        );
    }
    return result;
};
// The dispatcher looks these up on `window`, so it gets the counting
// versions while this script keeps calling the originals.
const setTimeoutOriginal = window.setTimeout;
window.setTimeout = function (...args) {
    state.timers++;
    return setTimeoutOriginal.apply(this, args);
};
const requestIdleCallbackOriginal = window.requestIdleCallback;
window.requestIdleCallback = function (callback, options) {
    state.idleTimeouts.push(options?.timeout);
    return requestIdleCallbackOriginal.call(this, callback, options);
};
const tick = () => new Promise(resolve => setTimeoutOriginal(resolve, 0));
const check = (condition, message) => {
    if (!condition) throw new Error(message);
};
const until = async predicate => {
    const deadline = performance.now() + 15000;
    while (!predicate()) {
        if (performance.now() >= deadline) throw new Error("Foreground wake deadline expired");
        await tick();
    }
};

try {
    const bindings = await import("./waker-lifecycle-test.js");
    await bindings.default();
    for (const restoreImmediately of [false, true]) {
        const disposable = new bindings.WakerLifecycle();
        await until(() => state.pending > 0);
        check(state.pending === 1, `Expected one native wait, got ${state.pending}`);
        disposable.free();
        if (restoreImmediately) {
            dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true }));
            dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
        }
        await until(() => state.pending === 0);
    }

    const fixture = new bindings.WakerLifecycle();
    const settled = target => fixture.submitted() === target &&
        fixture.delivered() === target && state.pending === 1;
    // A turn that a worker asks for runs when its request reaches the window
    // thread. It must not wait for a timer on top of that, which a hidden tab
    // would throttle.
    const timersBefore = state.timers;
    fixture.post(64);
    await until(() => settled(64));
    check(
        state.timers === timersBefore,
        `Worker wakes armed ${state.timers - timersBefore} timers`,
    );

    // The browser reads a timeout of 0 as no timeout, so idle work that is
    // less than a millisecond from its deadline, or past it, must still ask
    // for one.
    fixture.spawn_when_idle(500);
    fixture.spawn_when_idle(0);
    await until(() => fixture.idle_delivered() === 2);
    check(
        state.idleTimeouts.length > 0 && state.idleTimeouts.every(timeout => timeout >= 1),
        `Idle callbacks were requested with timeouts ${JSON.stringify(state.idleTimeouts)}`,
    );

    dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true }));
    await until(() => state.pending === 0);
    fixture.post(64);
    await until(() => fixture.submitted() === 128);
    check(fixture.delivered() === 64 && state.pending === 0, "Hidden document drained foreground work");

    dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
    dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
    await until(() => settled(128));
    fixture.post(64);
    await until(() => settled(192));

    // No await between hide/show: pageshow finds the old loop still running.
    // Its notified continuation must keep serving work, not lose a wake or
    // race a second loop into registering another native waiter.
    fixture.post(64);
    dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true }));
    dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
    dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
    await until(() => settled(256));
    check(state.maximumPending === 1, "More than one dispatcher waiter was active");
    state.result = { delivered: fixture.delivered(), pending: state.pending };
    fixture.free();
    await until(() => state.pending === 0);
} catch (error) {
    state.error = String(error);
    console.error(error);
} finally {
    Atomics.waitAsync = waitAsync;
    window.setTimeout = setTimeoutOriginal;
    window.requestIdleCallback = requestIdleCallbackOriginal;
}
