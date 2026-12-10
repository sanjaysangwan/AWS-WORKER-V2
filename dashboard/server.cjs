const { execFile, spawn } = require("node:child_process");
const { randomBytes, timingSafeEqual } = require("node:crypto");
const { readdirSync } = require("node:fs");
const { mkdir, readFile } = require("node:fs/promises");
const { createServer } = require("node:http");
const { join, resolve } = require("node:path");
const { promisify } = require("node:util");
const { createMonitor } = require("./monitor.cjs");

const run = promisify(execFile);
const host = "127.0.0.1";
const port = Number(process.env.PORT || 8765);
const checkout = resolve(__dirname, "..");
const backupFolder = "Kalshi-Parquet-Backup";
const existingBackup = readdirSync(checkout, { withFileTypes: true }).find(entry =>
    entry.isDirectory() && entry.name.toLowerCase() === backupFolder.toLowerCase()
);
const destination = resolve(process.env.KALSHI_BACKUP_DIR ||
    join(checkout, existingBackup?.name || backupFolder));
const ssh = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=5"];
const remote = "kalshi-collector";
const token = randomBytes(32).toString("hex");
const page = readFile(join(__dirname, "index.html"), "utf8");

const statusCommand = `
set -eu
export LC_ALL=C
printf 'remote_time=%s\\n' "$(date +%s)"
printf 'service=%s\\n' "$(systemctl is-active kalshi-recorder.service || true)"
if ! mountpoint -q /mnt/kalshi; then
    printf 'mount=missing\\n'
    exit 0
fi
printf 'mount=ready\\n'
df -hP /mnt/kalshi | awk 'NR==2 {print "disk=" $4 " available · " $5 " used"}'
today=$(date -u +%F)
yesterday=$(date -u -d yesterday +%F)
for feed in brti bbo trades orderbook markets; do
    latest=$(
        for day in "$today" "$yesterday"; do
            dir="/mnt/kalshi/data/$feed/date=$day"
            if [ -d "$dir" ]; then
                find "$dir" -maxdepth 1 -type f -name '*.parquet' -printf '%T@\\n'
            fi
        done | awk '$1 > newest {newest=$1} END {if (newest) printf "%.3f", newest}'
    )
    printf '%s=%s\\n' "$feed" "$latest"
done
`;

let copy = { running: false, phase: "Ready", message: "Ready to copy completed Parquet files." };

async function status() {
    const { stdout } = await run("ssh", [...ssh, remote, statusCommand], { timeout: 20000 });
    return Object.fromEntries(stdout.split("\n").filter(line => line.includes("=")).map(line => {
        const separator = line.indexOf("=");
        return [line.slice(0, separator), line.slice(separator + 1)];
    }));
}

function errorText(error) {
    return String(error.stderr || error.message).trim().slice(-650);
}

const monitorCollector = createMonitor({
    status,
    errorText,
    statePath: join(checkout, ".dashboard-history.json"),
    sshCommand: command => run("ssh", [...ssh, remote, command], {
        timeout: 20000, maxBuffer: 8 * 1024 * 1024,
    }),
});

function copyFiles() {
    return new Promise((resolve, reject) => {
        const child = spawn("rsync", [
            "-rt", "--omit-dir-times", "--ignore-existing", "--partial-dir=.rsync-partial",
            "--include=*/", "--include=*.parquet", "--exclude=*",
            "--progress", "--out-format=Completed %n %b",
            "-e", ["ssh", ...ssh].join(" "), remote + ":/mnt/kalshi/data/", destination + "/",
        ], { timeout: 4 * 60 * 60 * 1000, env: { ...process.env, LC_ALL: "C" } });
        let pending = "";
        let errors = "";
        function update(line) {
            const completed = line.match(/^Completed (.+\.parquet) ([0-9,]+)$/);
            if (completed) {
                copy.files += 1;
                copy.lastFile = completed[1];
                copy.percent = null;
                return;
            }
            const progress = line.match(/^\s*[0-9,]+\s+(\d{1,3})%/);
            if (progress) copy.percent = Number(progress[1]);
        }
        child.stdout.setEncoding("utf8").on("data", chunk => {
            const lines = (pending + chunk).split(/[\r\n]/);
            pending = lines.pop();
            for (const line of lines) update(line);
        });
        child.stderr.setEncoding("utf8").on("data", chunk => {
            errors = (errors + chunk).slice(-650);
        });
        child.once("error", reject);
        child.once("close", (code, signal) => {
            update(pending);
            if (code === 0) resolve();
            else reject(new Error(errors.trim() || "rsync stopped: " + (signal || code)));
        });
    });
}

async function startCopy() {
    copy = { running: true, phase: "Copying", files: 0, percent: null, startedAt: Date.now(),
        message: "Checking the Lightsail data disk…" };
    try {
        if ((await status()).mount !== "ready") {
            throw new Error("The Lightsail data disk is not mounted.");
        }
        await mkdir(destination, { recursive: true });
        copy.message = "Scanning and copying new files…";
        await copyFiles();
        copy.phase = "Complete";
        const count = copy.files;
        copy.message = count === 0 ? "Copy complete. No new files copied." :
            "Copy complete. " + count.toLocaleString() + (count === 1 ? " file copied." : " files copied.");
    } catch (error) {
        copy.phase = "Failed";
        copy.message = "Copy failed. " + errorText(error);
    } finally {
        copy.running = false;
        copy.percent = null;
    }
}

function send(response, code, body, type = "application/json") {
    response.writeHead(code, {
        "Content-Type": type + "; charset=utf-8",
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
        "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'",
    });
    response.end(type === "application/json" ? JSON.stringify(body) : body);
}

function validToken(request) {
    const received = Buffer.from(request.headers["x-dashboard-token"] || "");
    const expected = Buffer.from(token);
    return received.length === expected.length && timingSafeEqual(received, expected);
}

const server = createServer(async (request, response) => {
    const authority = request.headers.host;
    if (![host + ":" + server.address().port, "localhost:" + server.address().port].includes(authority)) {
        send(response, 403, { error: "Use the local dashboard address." });
        return;
    }
    if (request.method === "GET" && request.url === "/") {
        send(response, 200, (await page).replace("__SESSION_TOKEN__", token), "text/html");
    } else if (request.method === "GET" && request.url === "/api/status") {
        let monitor;
        try {
            monitor = await monitorCollector();
        } catch (error) {
            monitor = { error: errorText(error) };
        }
        send(response, 200, { monitor, copy, destination });
    } else if (request.method === "GET" && request.url === "/api/copy") {
        send(response, 200, copy);
    } else if (request.method === "POST" && request.url === "/api/history/clear") {
        if (!validToken(request)) {
            send(response, 403, { error: "Reload the dashboard before clearing its history." });
            return;
        }
        try {
            send(response, 200, await monitorCollector(true));
        } catch (error) {
            send(response, 503, { error: errorText(error) });
        }
    } else if (request.method === "POST" && request.url === "/api/copy") {
        if (!validToken(request)) {
            send(response, 403, { error: "Reload the dashboard before starting a copy." });
        } else if (copy.running) {
            send(response, 409, { error: "A copy is already running." });
        } else {
            void startCopy();
            send(response, 202, copy);
        }
    } else {
        send(response, 404, { error: "Page not found." });
    }
});

server.listen(port, host, () => {
    console.log("Kalshi Collector dashboard: http://" + host + ":" + server.address().port);
});
