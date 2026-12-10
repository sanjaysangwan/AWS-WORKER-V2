const { readFile, rename, writeFile } = require("node:fs/promises");

const historyLimit = 50;
const journalLimit = 1000;
const staleAfter = 120;
const continuousFeeds = { brti: "BRTI", bbo: "Best bid and offer", orderbook: "Order book" };

function journalEvents(stdout) {
    const events = [];
    for (const line of stdout.trim().split("\n")) {
        if (!line) continue;
        const entry = JSON.parse(line);
        if (typeof entry.MESSAGE !== "string") continue;
        const message = entry.MESSAGE.replace(/\s+/g, " ").slice(0, 500);
        const serviceTransition = entry._PID === "1" &&
            /^(?:Starting|Started|Stopping|Stopped|Failed|Scheduled restart|Deactivated)|(?:Main process exited|Failed with result)/i.test(message);
        const diagnostic = (entry.PRIORITY != null && Number(entry.PRIORITY) <= 4) ||
            /\b(?:error|exception|failed|failure|rejected|interrupted|reconnect(?:ing)?|timed out|traceback|gap|unavailable)\b/i.test(message);
        const time = Number(entry.__REALTIME_TIMESTAMP) / 1000;
        if ((!serviceTransition && !diagnostic) || !Number.isFinite(time)) continue;
        const type = serviceTransition ? "Service" : "Recorder";
        events.push({ id: entry.__CURSOR || time + message, time, type, message });
    }
    return events;
}

function currentAlerts(status) {
    const alerts = [];
    if (status.service !== "active") alerts.push("Collector service is " + (status.service || "unknown") + ".");
    if (status.mount !== "ready") alerts.push("The Lightsail data disk is not mounted.");
    if (status.service === "active" && status.mount === "ready") {
        for (const [key, label] of Object.entries(continuousFeeds)) {
            if (!status[key] || Number(status.remote_time) - Number(status[key]) > staleAfter) {
                alerts.push(label + " has no completed file in the last " + staleAfter + " seconds.");
            }
        }
    }
    return alerts;
}

function createMonitor({ status, sshCommand, statePath, errorText }) {
    let state;
    let pending;

    async function sample(clearHistory) {
        if (!state) {
            try {
                state = JSON.parse(await readFile(statePath, "utf8"));
            } catch (error) {
                if (error.code !== "ENOENT") console.error("Monitor state could not be read:", error.message);
                state = { events: [], alerts: [], offline: false, lastOnline: null, journalThrough: null };
            }
        }
        let monitor;
        let journalWarning = null;
        let historyWarning = null;
        const newEvents = [];
        function observed(type, message) {
            const time = Date.now();
            newEvents.push({ id: type + time + message, time, type, message });
        }
        try {
            monitor = await status();
            if (state.offline) observed("SSH", "Connection to Lightsail restored.");
            state.offline = false;
            state.lastOnline = Date.now();
        } catch (error) {
            monitor = { error: errorText(error) };
            if (!state.offline) observed("SSH", "Connection to Lightsail lost. Collector status is unknown.");
            state.offline = true;
        }

        const alerts = monitor.error ? ["Collector status is unknown while SSH is unavailable."] :
            currentAlerts(monitor);
        if (!monitor.error) {
            for (const alert of alerts) {
                if (!state.alerts.includes(alert)) observed("Health", alert);
            }
            if (state.alerts.length && !alerts.length) {
                observed("Health", "Collector is active and BRTI, quotes, and order book are updating.");
            }
            state.alerts = alerts;
            const until = Number(monitor.remote_time);
            if (Number.isSafeInteger(until) && until > 0) {
                const previous = state.journalThrough;
                const from = Number.isSafeInteger(previous) && previous <= until ?
                    previous : Math.max(0, until - 24 * 3600);
                try {
                    const { stdout, stderr } = await sshCommand(
                        "LC_ALL=C journalctl -u kalshi-recorder.service --no-pager -o json " +
                        "--since=@" + from + " --until=@" + until + " -n " + journalLimit
                    );
                    if (/not seeing messages|insufficient permissions|permission denied|no journal files/i.test(stderr)) {
                        throw new Error("Your Lightsail SSH user cannot read the full service journal.");
                    }
                    newEvents.push(...journalEvents(stdout).filter(event =>
                        event.time > (state.clearedThrough || 0)
                    ));
                    if (stdout.trim().split("\n").length >= journalLimit) {
                        observed("Journal", "Journal limit reached. Older entries in this interval may be missing.");
                    }
                    state.journalThrough = until;
                } catch (error) {
                    journalWarning = errorText(error);
                }
            } else {
                journalWarning = "Lightsail did not report its clock, so journal history could not be checked.";
            }
        }

        state.events = [...new Map([...state.events, ...newEvents].map(event => [event.id, event])).values()]
            .sort((first, second) => second.time - first.time).slice(0, historyLimit);
        const previousState = state;
        if (clearHistory) {
            const remoteTime = Number(monitor.remote_time);
            if (monitor.error || !Number.isSafeInteger(remoteTime) || remoteTime <= 0) {
                throw new Error("Connect to Lightsail before clearing history.");
            }
            state = { ...state, events: [], clearedThrough: remoteTime * 1000 };
        }
        try {
            await writeFile(statePath + ".tmp", JSON.stringify(state), { mode: 0o600 });
            await rename(statePath + ".tmp", statePath);
        } catch (error) {
            historyWarning = "Local history could not be saved. " + errorText(error);
            if (clearHistory) {
                state = previousState;
                throw new Error(historyWarning);
            }
        }
        return { ...monitor, alerts, events: state.events, lastOnline: state.lastOnline,
            journalThrough: state.journalThrough, clearedThrough: state.clearedThrough, journalWarning, historyWarning };
    }

    return function check(clearHistory = false) {
        if (pending && clearHistory) return pending.then(() => check(true));
        pending ||= sample(clearHistory).finally(() => { pending = null; });
        return pending;
    };
}

module.exports = { createMonitor };
