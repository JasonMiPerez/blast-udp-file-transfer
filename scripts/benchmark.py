#!/usr/bin/env python3
"""Measure the real sender and receiver on loopback; keep every attempted trial."""

import argparse
import contextlib
import csv
from datetime import datetime
import hashlib
import html
import json
import math
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
MIB = 1024 * 1024
FIELDS = [
    "trial", "size_bytes", "rec_size", "m", "loss", "repeat", "sender_seed", "receiver_seed",
    "timeout_ms", "blast_timeout_ms", "session_timeout_ms", "linger_ms", "success",
    "sender_exit", "receiver_exit", "sender_result", "receiver_result", "sender_confirmed",
    "file_finalized", "sha256_match", "elapsed_s", "throughput_mbps", "sender_reported_mbps",
    "sender_pkts_attempted", "sender_pkts_sent", "sender_pkts_dropped",
    "receiver_pkts_attempted", "receiver_pkts_sent", "receiver_pkts_dropped",
    "wall_seconds", "failure_reason",
]


def parse_list(text, cast):
    return [cast(item.strip()) for item in text.split(",") if item.strip()]


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes-mib", default="1", help="comma-separated sizes in MiB (default: 1)")
    parser.add_argument("--records", default="256,512,1024", help="record sizes (default: 256,512,1024)")
    parser.add_argument("--losses", default="0,0.1,0.2,0.3,0.4", help="loss probabilities at BOTH endpoints")
    parser.add_argument("--repeats", type=int, default=3, help="attempts per setting (default: 3)")
    parser.add_argument("--m", type=int, default=1000, help="records per blast (default: 1000)")
    parser.add_argument("--seed", type=int, default=100, help="starting seed; each endpoint/trial gets its own seed")
    parser.add_argument("--timeout", type=int, default=500, help="sender request timeout in ms")
    parser.add_argument("--blast-timeout", type=int, default=60000, help="absolute blast limit in ms")
    parser.add_argument("--session-timeout", type=int, default=300000, help="absolute transfer limit in ms")
    parser.add_argument("--linger", type=int, default=20000, help="receiver completion linger in ms")
    parser.add_argument("--process-timeout", type=float, help="hard trial lifetime in seconds; default: session + linger + 10 s")
    parser.add_argument("--sender", type=Path, default=ROOT / "bin/sender")
    parser.add_argument("--receiver", type=Path, default=ROOT / "bin/receiver")
    parser.add_argument("--output", type=Path, help="new results directory (default: results/benchmark-TIMESTAMP)")
    parser.add_argument("--keep-files", action="store_true", help="retain input and received/partial files; can use substantial disk space")
    args = parser.parse_args()
    try:
        sizes = parse_list(args.sizes_mib, float)
        args.sizes = list(dict.fromkeys(round(size * MIB) for size in sizes))
        args.records = list(dict.fromkeys(parse_list(args.records, int)))
        args.losses = list(dict.fromkeys(parse_list(args.losses, float)))
    except (ValueError, OverflowError):
        parser.error("sizes, records, and losses must be comma-separated numbers")
    if not args.sizes or any(size < 1 for size in args.sizes):
        parser.error("every file size must round to at least one byte")
    if not args.records or any(rec not in (256, 512, 1024) for rec in args.records):
        parser.error("record sizes must be 256, 512, or 1024")
    if not args.losses or any(not 0 <= loss < 1 for loss in args.losses):
        parser.error("loss probabilities must satisfy 0 <= p < 1")
    if not 200 <= args.m <= 10000 or args.repeats < 1 or not 0 <= args.seed <= 0xFFFFFFFF:
        parser.error("M must be 200..10000, repeats positive, and seed a 32-bit unsigned integer")
    if not 1 <= args.timeout <= 60000:
        parser.error("request timeout must be 1..60000 ms")
    if any(not 1 <= value <= 3600000 for value in (args.blast_timeout, args.session_timeout, args.linger)):
        parser.error("blast/session/linger limits must be 1..3600000 ms")
    if args.linger < 31 * args.timeout + 100:
        parser.error("linger must cover 31 request attempts plus at least 100 ms margin")
    if args.process_timeout is None:
        args.process_timeout = (args.session_timeout + args.linger) / 1000 + 10
    if not math.isfinite(args.process_timeout) or args.process_timeout <= 0:
        parser.error("process timeout must be a positive finite number")
    for name in ("sender", "receiver"):
        path = getattr(args, name).resolve()
        if not path.is_file():
            parser.error(f"{name} not found: {path}; run make first")
        setattr(args, name, path)
    args.output = (args.output or ROOT / "results" / datetime.now().strftime("benchmark-%Y%m%d-%H%M%S")).resolve()
    if args.output.exists():
        parser.error(f"results directory already exists; choose a new --output: {args.output}")
    return args


def make_input(path, size):
    digest = hashlib.sha256()
    with path.open("wb") as stream:
        for offset in range(0, size, 65536):
            block = hashlib.shake_256(f"BLAST input {size} {offset}".encode()).digest(min(65536, size - offset))
            stream.write(block)
            digest.update(block)
    return digest.hexdigest()


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def stop_process(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=2)


def wait_until(process, deadline):
    while process.poll() is None and time.monotonic() < deadline:
        time.sleep(0.02)
    return process.poll() is not None


def ready_port(process, log, deadline):
    while time.monotonic() < deadline:
        match = re.search(r"receiver listening on (\d+)", log.read_text(errors="replace"))
        if match:
            return int(match[1])
        if process.poll() is not None:
            break
        time.sleep(0.02)
    raise RuntimeError("receiver did not announce a listening port; see its log")


def read_result(path):
    if not path.is_file():
        return {}
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    return rows[-1] if rows else {}


def run_trial(args, trial, source, expected_hash, rec, loss, repeat, received):
    sender_seed = (args.seed + 2 * (trial - 1)) & 0xFFFFFFFF
    receiver_seed = (sender_seed + 1) & 0xFFFFFFFF
    row = dict.fromkeys(FIELDS, "")
    row.update(trial=trial, size_bytes=source.stat().st_size, rec_size=rec, m=args.m,
               loss=loss, repeat=repeat, sender_seed=sender_seed, receiver_seed=receiver_seed,
               timeout_ms=args.timeout, blast_timeout_ms=args.blast_timeout,
               session_timeout_ms=args.session_timeout, linger_ms=args.linger,
               success=0, file_finalized=0, sha256_match=0, throughput_mbps=0)
    prefix = args.output / "runs" / f"trial-{trial:04}"
    sender_csv, receiver_csv = Path(f"{prefix}-sender.csv"), Path(f"{prefix}-receiver.csv")
    sender_log, receiver_log = Path(f"{prefix}-sender.log"), Path(f"{prefix}-receiver.log")
    sender = receiver = None
    reason = []
    started = time.monotonic()
    deadline = started + args.process_timeout
    try:
        with sender_log.open("wb") as sout, receiver_log.open("wb") as rout:
            receiver = subprocess.Popen([
                str(args.receiver), "0", str(received), "--bind", "127.0.0.1", "--m", str(args.m),
                "--loss", str(loss), "--seed", str(receiver_seed), "--listen-timeout", "10000",
                "--blast-timeout", str(args.blast_timeout), "--session-timeout", str(args.session_timeout),
                "--linger", str(args.linger), "--csv", str(receiver_csv), "--quiet",
            ], stdout=rout, stderr=subprocess.STDOUT)
            port = ready_port(receiver, receiver_log, min(deadline, started + 5))
            sender = subprocess.Popen([
                str(args.sender), "127.0.0.1", str(port), str(source), "--rec", str(rec), "--m", str(args.m),
                "--loss", str(loss), "--seed", str(sender_seed), "--timeout", str(args.timeout),
                "--blast-timeout", str(args.blast_timeout), "--session-timeout", str(args.session_timeout),
                "--csv", str(sender_csv), "--quiet",
            ], stdout=sout, stderr=subprocess.STDOUT)
            if not wait_until(sender, deadline):
                reason.append("sender exceeded the harness process deadline")
                stop_process(sender)
            receiver_deadline = min(deadline, time.monotonic() + args.linger / 1000 + 3)
            if not wait_until(receiver, receiver_deadline):
                reason.append("receiver exceeded the harness completion/linger deadline")
                stop_process(receiver)
    except KeyboardInterrupt:
        reason.append("interrupted")
    except (OSError, RuntimeError) as error:
        reason.append(str(error))
    finally:
        stop_process(sender)
        stop_process(receiver)
    row["wall_seconds"] = round(time.monotonic() - started, 6)
    row["sender_exit"] = sender.returncode if sender is not None else ""
    row["receiver_exit"] = receiver.returncode if receiver is not None else ""
    try:
        sent, received_result = read_result(sender_csv), read_result(receiver_csv)
        row["sender_result"] = sent.get("result", "missing")
        row["receiver_result"] = received_result.get("result", "missing")
        row["sender_confirmed"] = received_result.get("sender_confirmed", "")
        row["elapsed_s"] = sent.get("elapsed_s", "")
        row["sender_reported_mbps"] = sent.get("throughput_mbps", "")
        for who, result in (("sender", sent), ("receiver", received_result)):
            for metric in ("pkts_attempted", "pkts_sent", "pkts_dropped"):
                row[f"{who}_{metric}"] = result.get(metric, "")
            if result.get("result") != "ok":
                reason.append(f"{who}: {result.get('failure_reason') or result.get('result') or 'missing result row'}")
        final = received / source.name
        row["file_finalized"] = int(received_result.get("result") == "ok" and final.is_file())
        if row["file_finalized"]:
            row["sha256_match"] = int(final.stat().st_size == row["size_bytes"] and file_hash(final) == expected_hash)
        if not row["sha256_match"]:
            reason.append("no finalized matching output")
        if row["sender_exit"] != 0 or row["receiver_exit"] != 0:
            reason.append("one or both processes did not exit successfully")
        if not reason:
            elapsed = float(sent["elapsed_s"])
            if elapsed <= 0 or not math.isfinite(elapsed):
                raise ValueError("invalid sender elapsed time")
            row["success"] = 1
            row["throughput_mbps"] = row["size_bytes"] * 8 / elapsed / 1_000_000
    except KeyboardInterrupt:
        reason.append("interrupted")
    except (OSError, ValueError, KeyError, csv.Error) as error:
        reason.append(f"result validation: {error}")
    row["failure_reason"] = "; ".join(reason)
    return row


def summaries(rows):
    groups = {}
    for row in rows:
        key = (row["size_bytes"], row["rec_size"], row["m"], row["loss"])
        groups.setdefault(key, []).append(row)
    result = []
    for (size, rec, m, loss), group in sorted(groups.items()):
        successful = [r for r in group if r["success"]]
        total = sum(r["throughput_mbps"] for r in group)
        result.append(dict(size_bytes=size, rec_size=rec, m=m, loss=loss, attempts=len(group),
                           successes=len(successful), failures=len(group) - len(successful),
                           success_rate=len(successful) / len(group),
                           mean_all_mbps=total / len(group),
                           mean_success_mbps=total / len(successful) if successful else ""))
    return result


def write_chart(path, rows):
    series_count = len({(row["size_bytes"], row["rec_size"]) for row in rows})
    width, height = 850, max(560, 515 + 23 * math.ceil(series_count / 3))
    left, right, top, bottom = 90, 810, 85, 420
    xmax = max(0.4, max(row["loss"] for row in rows))
    maximum = max(row["mean_all_mbps"] for row in rows)
    scale = 10 ** math.floor(math.log10(maximum)) if maximum > 0 else 1
    ymax = math.ceil(maximum / scale) * scale if maximum > 0 else 1
    x = lambda loss: left + loss / xmax * (right - left)
    y = lambda speed: bottom - speed / ymax * (bottom - top)
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
           '<rect width="100%" height="100%" fill="white"/>',
           '<g font-family="sans-serif" font-size="12" fill="#243447">',
           '<text x="90" y="30" font-size="22">Local BLAST throughput versus packet loss</text>',
           '<text x="90" y="53">Mean over every attempted trial; failed trials contribute zero throughput.</text>']
    for i in range(6):
        xp, yp = left + i * (right - left) / 5, bottom - i * (bottom - top) / 5
        svg.extend([f'<path d="M {left} {yp} H {right}" stroke="#dce3ea"/>',
                    f'<text x="{left - 12}" y="{yp + 4}" text-anchor="end">{ymax * i / 5:.2g}</text>',
                    f'<text x="{xp}" y="{bottom + 22}" text-anchor="middle">{xmax * i / 5 * 100:.0f}%</text>'])
    svg.extend([f'<path d="M {left} {top} V {bottom} H {right}" fill="none" stroke="#243447"/>',
                '<text x="450" y="465" text-anchor="middle">Configured outgoing loss at each endpoint</text>',
                '<text transform="translate(25 255) rotate(-90)" text-anchor="middle">Average goodput (Mbps)</text>'])
    groups = {}
    for row in rows:
        groups.setdefault((row["size_bytes"], row["rec_size"]), []).append(row)
    colors = ["#215e98", "#17866b", "#c05c24", "#8559a5", "#b63f55", "#65751d"]
    for i, ((size, rec), points) in enumerate(sorted(groups.items())):
        color = colors[i % len(colors)]
        points.sort(key=lambda r: r["loss"])
        coords = " ".join(f'{x(r["loss"]):.2f},{y(r["mean_all_mbps"]):.2f}' for r in points)
        svg.append(f'<polyline points="{coords}" fill="none" stroke="{color}" stroke-width="2"/>')
        for row in points:
            label = html.escape(f'{row["successes"]}/{row["attempts"]} successful trials')
            svg.append(f'<circle cx="{x(row["loss"]):.2f}" cy="{y(row["mean_all_mbps"]):.2f}" r="4" fill="{color}"><title>{label}</title></circle>')
        lx, ly = left + (i % 3) * 240, 495 + (i // 3) * 23
        svg.extend([f'<path d="M {lx} {ly} h 22" stroke="{color}" stroke-width="3"/>',
                    f'<text x="{lx + 30}" y="{ly + 4}">{size / MIB:g} MiB / {rec}-byte records</text>'])
    svg.append('</g></svg>')
    path.write_text("\n".join(svg))


def save_reports(args, rows):
    summary = summaries(rows)
    if summary:
        with (args.output / "summary.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=summary[0].keys())
            writer.writeheader()
            writer.writerows(summary)
        write_chart(args.output / "throughput.svg", summary)


def main():
    args = arguments()
    args.output.mkdir(parents=True)
    (args.output / "runs").mkdir()
    config = {key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()}
    config.update(platform=platform.platform(), python=platform.python_version(), network="IPv4 loopback")
    try:
        config["git_commit"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        config["working_tree_dirty"] = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip())
    except (OSError, subprocess.CalledProcessError):
        config["git_commit"] = "unavailable"
    (args.output / "configuration.json").write_text(json.dumps(config, indent=2) + "\n")
    total = len(args.sizes) * len(args.records) * len(args.losses) * args.repeats
    print(f"Running {total} local trials; results: {args.output}", flush=True)
    rows = []
    if args.keep_files:
        work = args.output / "transfer-files"
        work.mkdir()
        workspace = contextlib.nullcontext(str(work))
    else:
        (ROOT / "data").mkdir(exist_ok=True)
        workspace = tempfile.TemporaryDirectory(prefix="blast-benchmark-", dir=ROOT / "data")
    try:
        with workspace as folder, (args.output / "trials.csv").open("w", newline="") as stream:
            work = Path(folder)
            writer = csv.DictWriter(stream, fieldnames=FIELDS)
            writer.writeheader()
            stream.flush()
            for size in args.sizes:
                source = work / f"input-{size}.bin"
                expected_hash = make_input(source, size)
                for rec in args.records:
                    for loss in args.losses:
                        for repeat in range(1, args.repeats + 1):
                            trial = len(rows) + 1
                            received = work / f"received-{trial:04}"
                            received.mkdir()
                            row = run_trial(args, trial, source, expected_hash, rec, loss, repeat, received)
                            rows.append(row)
                            writer.writerow(row)
                            stream.flush()
                            status = f'{row["throughput_mbps"]:.3f} Mbps' if row["success"] else f'FAILED: {row["failure_reason"]}'
                            print(f'[{trial}/{total}] {size / MIB:g} MiB, rec={rec}, loss={loss:.0%}, repeat={repeat}: {status}', flush=True)
                            if not args.keep_files:
                                shutil.rmtree(received)
                            if "interrupted" in row["failure_reason"]:
                                raise KeyboardInterrupt
                if not args.keep_files:
                    source.unlink()
    except KeyboardInterrupt:
        save_reports(args, rows)
        print("Interrupted; attempted trials and summaries were preserved.", flush=True)
        return 130
    save_reports(args, rows)
    failures = sum(not row["success"] for row in rows)
    print(f"Finished: {len(rows) - failures}/{len(rows)} successful. See trials.csv, summary.csv, and throughput.svg.", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
