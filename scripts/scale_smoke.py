"""Linux Docker smoke benchmark with isolated stores and loopback-only APIs."""

import json
import os
import secrets
import shlex
import socket
import subprocess as sp
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path
from urllib.request import urlopen


def command(*args):
    return sp.check_output(args, text=True).strip()


def container(stack, port, *args):
    cid = command("docker", "run", "--rm", "-d", "-p", f"127.0.0.1::{port}", *args)
    stack.callback(command, "docker", "stop", cid)
    return cid, command("docker", "port", cid, f"{port}/tcp")


def ready(url, proc):
    for _ in range(100):
        if proc.poll() is not None:
            break
        try:
            with urlopen(url + "/readyz", timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("decision API startup failed")


def stop(proc):
    proc.terminate()
    proc.wait(timeout=30)


def metrics(url):
    try:
        with urlopen(url + "/metrics", timeout=2) as response:
            return response.read().decode()
    except OSError as exc:
        return f"# scrape failed: {exc}\n"


def run_k6(script, token, urls, rate, remote):
    args = [
        "docker",
        "run",
        "--rm",
        "--network",
        "host",
        "-i",
        "-e",
        "TOKEN=" + token,
        "-e",
        "BASE_URLS=" + ",".join(urls),
        "-e",
        f"RATE={rate}",
        "-e",
        "MAX_VUS=650",
        "-e",
        "DURATION=10s",
        "grafana/k6:0.50.0",
        "run",
        "-q",
        "--summary-trend-stats=med,p(95),p(99)",
        "-",
    ]
    payload = (
        script
        + "\nexport function handleSummary(data) {return {stdout:JSON.stringify(data.metrics)}}"
    )
    if remote:
        # The remote host needs Docker and network access to the API host.
        remote_command = " ".join(shlex.quote(part) for part in args)
        args = ["ssh", remote, remote_command]
    return sp.run(args, input=payload, stdout=sp.PIPE, text=True)


def main():
    remote = os.environ.get("K6_SSH_TARGET", "")
    public_host = os.environ.get("SCALE_PUBLIC_HOST", "127.0.0.1")
    api_bind = "0.0.0.0" if remote else "127.0.0.1"
    evidence = {
        "generator": "ssh:" + remote if remote else "local Docker",
        "api_host": public_host,
        "trials": [],
    }
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        for name in ["decision-api", "dev-token"]:
            sp.run(
                ["go", "build", "-buildvcs=false", "-o", root / name, "./cmd/" + name], check=True
            )
        pw = secrets.token_hex(24)
        pg, addr = container(
            stack, 5432, "-e", "POSTGRES_PASSWORD=" + pw, "postgres:16.4-alpine3.20"
        )
        _, redis = container(stack, 6379, "redis:7.4-alpine")
        for _ in range(60):
            if (
                sp.call(
                    ["docker", "exec", pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                    stdout=sp.DEVNULL,
                )
                == 0
            ):
                break
            time.sleep(0.5)
        migrations = b"\n".join(p.read_bytes() for p in sorted(Path("migrations").glob("*.up.sql")))
        sp.run(
            ["docker", "exec", "-i", pg, "psql", "-q", "-U", "postgres", "-v", "ON_ERROR_STOP=1"],
            input=migrations,
            check=True,
        )
        env = dict(
            PATH=os.environ["PATH"],
            JWT_SECRET=secrets.token_hex(32),
            REDIS_ADDR=redis,
            DATABASE_URL=f"postgres://postgres:{pw}@{addr}/postgres?sslmode=disable",
            LOG_LEVEL="error",
            GOMAXPROCS="4",
        )
        token = sp.check_output([root / "dev-token"], env=env, text=True).strip()
        urls = []
        results = []
        for i in range(3):
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            host = api_bind + ":" + str(port)
            urls.append("http://" + public_host + ":" + str(port))
            env.update(
                HTTP_ADDR=host,
                SPOOL_DIR=str(root / f"spool{i}"),
                AUDIT_CHECKPOINT_DIR=str(root / f"audit{i}"),
            )
            proc = sp.Popen([root / "decision-api"], env=env, stdout=sp.DEVNULL)
            stack.callback(stop, proc)
            ready("http://127.0.0.1:" + str(port), proc)
        for count, rate in [(1, 1000), (3, 1000), (3, 3000), (3, 10000)]:
            with open("bench/k6/s1-steady.js", "rb") as script:
                targets = urls[:count]
                before = [metrics(url) for url in targets]
                run = run_k6(script.read().decode(), token, targets, rate, remote)
                after = [metrics(url) for url in targets]
            if run.returncode not in (0, 99):
                raise RuntimeError(run.returncode)
            m = {k: v["values"] for k, v in json.loads(run.stdout).items()}
            row = dict(
                replicas=count,
                target=rate,
                requests=m["http_reqs"]["count"],
                rps=m["http_reqs"]["rate"],
                p99_ms=m["http_req_duration"]["p(99)"],
                dropped=m.get("dropped_iterations", {}).get("count", 0),
                errors=m["http_req_failed"]["rate"],
                degraded=m["degraded_decisions"]["rate"],
            )
            print(row, flush=True)
            results.append(row)
            evidence["trials"].append(
                {"result": row, "api_metrics_before": before, "api_metrics_after": after}
            )
            time.sleep(2)
        Path("scale-smoke.json").write_text(json.dumps(results, indent=2) + "\n")
        Path("scale-smoke-evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")


if __name__ == "__main__":
    main()
