"""Phase 0 - Probe 3: Windows Async Docker + Non-Blocking Heartbeat + Timeout Kill + Bind-Mount Resume.

Verifies:
  3a. asyncio.create_subprocess_exec("docker", ...) does NOT block the asyncio event loop (heartbeat jitter).
  3b. Hardened container boundaries: uploads/ is read-only, workspace/ is writable, --network none.
  3c. Timeout strong kill (both in-container `timeout` and host-side `docker kill`) leaves 0 zombie containers.
  3d. Ephemeral compute + persistent host bind-mount enables lossless filesystem resume after hard kill.

Run:
    python scripts/probes/probe3_async_docker.py
"""

from __future__ import annotations

import asyncio
import itertools
import shutil
import time
from pathlib import Path

RUN_ID = "phase0-probe3"
RUN_ROOT = Path(__file__).resolve().parents[2] / ".runtime_data" / RUN_ID
IMAGE = "python:3.12-slim"


async def _run_docker(*args: str, timeout: float | None = None) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        "docker",
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        return proc.returncode or 0, out.decode("utf-8", errors="replace"), err.decode("utf-8", errors="replace")
    except (TimeoutError, asyncio.CancelledError):
        proc.kill()
        await proc.wait()
        raise


async def _start_container(run_root: Path) -> tuple[str, float]:
    t0 = time.perf_counter()
    uploads = str((run_root / "uploads").resolve())
    workspace = str((run_root / "workspace").resolve())
    outputs = str((run_root / "outputs").resolve())

    code, out, err = await _run_docker(
        "run", "-d", "--rm",
        "--label", "agent_runtime.managed=true",
        "--label", f"agent_runtime.run_id={RUN_ID}",
        "--network", "none",
        "--cpus", "1.0",
        "--memory", "256m",
        "--pids-limit", "64",
        "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges",
        "--read-only",
        "--tmpfs", "/tmp:rw,noexec,nosuid,size=64m",
        "-v", f"{uploads}:/sandbox/uploads:ro",
        "-v", f"{workspace}:/sandbox/workspace:rw",
        "-v", f"{outputs}:/sandbox/outputs:rw",
        "-w", "/sandbox/workspace",
        IMAGE,
        "sleep", "infinity",
    )
    if code != 0:
        raise RuntimeError(f"docker run failed: {err.strip()}")
    return out.strip(), (time.perf_counter() - t0) * 1000


async def _list_managed_containers() -> list[str]:
    _, out, _ = await _run_docker("ps", "-a", "-q", "--filter", f"label=agent_runtime.run_id={RUN_ID}")
    return [line.strip() for line in out.splitlines() if line.strip()]


async def _force_kill(cid: str) -> None:
    await _run_docker("rm", "-f", cid)


async def main() -> None:
    print("=== [Probe 3] Windows Async Docker, Non-Blocking Loop & Bind-Mount Resume ===")
    if RUN_ROOT.exists():
        shutil.rmtree(RUN_ROOT)
    for sub in ("uploads", "workspace", "outputs"):
        (RUN_ROOT / sub).mkdir(parents=True, exist_ok=True)
    (RUN_ROOT / "uploads" / "readonly.txt").write_text("do-not-modify", encoding="utf-8")

    cid1: str | None = None
    cid2: str | None = None
    try:
        # 1. Start container #1
        # <-- BREAKPOINT 1: Inspect hardened docker run flags and cold-start latency
        cid1, start_ms = await _start_container(RUN_ROOT)
        print(f"[3a] Container #1 started: {cid1[:12]} in {start_ms:.1f} ms")

        # 2. Measure asyncio event-loop heartbeat while executing a 1.5s command in Docker
        ticks: list[float] = []
        stop_hb = asyncio.Event()

        async def heartbeat() -> None:
            while not stop_hb.is_set():
                ticks.append(time.perf_counter())
                await asyncio.sleep(0.1)

        hb_task = asyncio.create_task(heartbeat())
        try:
            code_w, out_w, _ = await _run_docker(
                "exec", cid1, "sh", "-c",
                "sleep 1.2 && echo 'survived_crash_42' > /sandbox/workspace/checkpoint.txt && cat /sandbox/uploads/readonly.txt",
            )
            code_ro, _, err_ro = await _run_docker(
                "exec", cid1, "sh", "-c", "echo hack >> /sandbox/uploads/readonly.txt"
            )
        finally:
            stop_hb.set()
            await hb_task

        gaps_ms = [(b - a) * 1000 for a, b in itertools.pairwise(ticks)]
        max_gap = max(gaps_ms) if gaps_ms else 0.0
        print(f"[3a] Event loop heartbeat ticks={len(ticks)}, max_gap={max_gap:.1f} ms (expect ~100-140ms, NOT >1000ms)")
        print(f"[3b] Read uploads/ OK (code={code_w}, out={out_w.strip()!r}); Write uploads/ blocked (code={code_ro}, err={err_ro.strip()!r})")

        # 3. Timeout kill test: run sleep 60 with in-container `timeout 2s` + host kill of container #1
        # <-- BREAKPOINT 2: Observe in-container timeout (exit=124) + hard container removal
        host_timed_out = False
        timeout_exit_code = -1
        try:
            timeout_exit_code, _, _ = await _run_docker(
                "exec", cid1, "timeout", "-k", "1", "2", "sh", "-c", "sleep 60", timeout=5.0
            )
        except TimeoutError:
            host_timed_out = True
        print(
            f"[3c] Long command terminated: in_container_exit={timeout_exit_code} "
            f"(124=killed by timeout), host_timed_out={host_timed_out}; removing Container #1..."
        )
        await _force_kill(cid1)
        cid1 = None

        await asyncio.sleep(0.5)
        zombies_after_kill = await _list_managed_containers()
        print(f"[3c] Containers left after kill : {len(zombies_after_kill)} (target = 0)")

        # 4. Resume test: spin up brand-new Container #2 mounting same host workspace -> verify file intact
        # <-- BREAKPOINT 3: Fresh ephemeral container re-mounts persistent host workspace
        cid2, start_ms_2 = await _start_container(RUN_ROOT)
        code_res, out_res, _ = await _run_docker("exec", cid2, "cat", "/sandbox/workspace/checkpoint.txt")
        print(f"[3d] Container #2 started: {cid2[:12]} in {start_ms_2:.1f} ms")
        print(f"[3d] Resumed file content : {out_res.strip()!r} (code={code_res}) -> {'LOSSLESS RESUME OK' if out_res.strip() == 'survived_crash_42' else 'FAILED'}")
    finally:
        for cid in (cid1, cid2):
            if cid:
                await _force_kill(cid)
        await asyncio.sleep(0.3)
        remaining = await _list_managed_containers()
        print(f"\n[Cleanup] Final managed containers left: {len(remaining)} (target = 0)")


if __name__ == "__main__":
    asyncio.run(main())
