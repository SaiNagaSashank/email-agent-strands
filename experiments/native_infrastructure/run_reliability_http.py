"""Exercise cached reads and the actual Vite UI while Cognee indexes synthetic mail.

Run from the worktree root with PYTHONPATH=src. Use a disposable native SeaweedFS
instance, an existing Bedrock configuration file and an unused run ID.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import math
import os
import socket
import subprocess
import time
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import uvicorn
from fastapi.staticfiles import StaticFiles
from sqlalchemy import insert, update

import live_e2e_support as support
from app.api.main import create_app
from app.config import Settings
from app.db.orm import EmailMessageORM, EmailThreadORM, WorkspaceLeaseORM
from app.models.email import EmailSyncCheckpoint


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


async def wait_for_http(client: httpx.AsyncClient, url: str, *, timeout: float = 40) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with suppress(httpx.HTTPError):
            if (await client.get(url, timeout=1)).is_success:
                return
        await asyncio.sleep(0.25)
    raise RuntimeError("The isolated HTTP service did not become available")


def seed(container, count: int):
    user = container.accounts.create_user(display_name="Synthetic reliability exercise")
    account = container.accounts.connect_account(
        user_id=user.user_id, display_label="Reliability mailbox", provider="gmail",
        external_account_id="reliability@example.invalid", email="reliability@example.invalid",
        memory_provider="cognee",
    )
    latest = datetime(2026, 12, 22, 8, 0, tzinfo=timezone.utc)
    scope = {"user_id": user.user_id, "account_id": account.account_id, "provider": "gmail"}
    with container.db.session() as db:
        db.execute(insert(EmailThreadORM), [
            {**scope, "thread_id": f"thread-{i}", "external_thread_id": f"source-thread-{i}",
             "subject": f"Synthetic Cedar review {i}", "snippet": "Review of the synthetic Cedar plan",
             "participants_json": ["planner@example.invalid"], "message_count": 1,
             "last_message_at": latest + timedelta(minutes=i)} for i in range(count)
        ])
        db.execute(insert(EmailMessageORM), [
            {**scope, "email_id": f"email-{i}", "thread_id": f"thread-{i}",
             "external_message_id": f"source-message-{i}", "sender": "planner@example.invalid",
             "subject": f"Synthetic Cedar review {i}", "snippet": "Review of the synthetic Cedar plan",
             "body_text": "The synthetic Cedar review is Wednesday at 14:00 UTC.",
             "body_html": "<article><p>Synthetic Cedar review</p>" + "<p>Sample content.</p>" * 650 + "</article>",
             "sent_at": latest + timedelta(minutes=i)} for i in range(count)
        ])
        container.email_sync._repo.upsert_checkpoint(db, EmailSyncCheckpoint(
            **scope, stage="completed", status="synced", paused=True, emails_synced=count, progress_percent=100,
        ))
        # Synthetic fixtures only. The Gmail HTTP connector has no OAuth configuration.
        db.execute(update(WorkspaceLeaseORM).where(WorkspaceLeaseORM.user_id == user.user_id)
                   .values(bedrock_gmail_authorized=True))
    return user, account, container.auth_sessions.issue_token(user.user_id)


async def browser_check(client, chrome: Path, url: str, session, root: Path) -> dict[str, float]:
    # CDP avoids dependency on an installed Playwright browser or on the user's Chrome profile.
    from websockets.asyncio.client import connect

    port = free_port()
    browser = subprocess.Popen([
        str(chrome), "--headless=new", "--no-first-run", "--no-default-browser-check",
        "--window-size=1440,1000", f"--user-data-dir={root / 'chrome'}",
        f"--remote-debugging-port={port}", "about:blank",
    ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)
    try:
        target_url = f"http://127.0.0.1:{port}/json/list"
        await wait_for_http(client, target_url)
        targets = (await client.get(target_url)).json()
        target = next(item for item in targets if item["type"] == "page")
        async with connect(target["webSocketDebuggerUrl"], max_size=10_000_000) as ws:
            call_id = 0

            async def call(method, **params):
                nonlocal call_id
                call_id += 1
                await ws.send(json.dumps({"id": call_id, "method": method, "params": params}))
                while True:
                    reply = json.loads(await asyncio.wait_for(ws.recv(), 40))
                    if reply.get("id") == call_id:
                        if "error" in reply:
                            raise RuntimeError(f"Chrome command failed: {method}")
                        return reply.get("result", {})

            async def evaluate(expression):
                reply = await call("Runtime.evaluate", expression=expression, returnByValue=True)
                return reply.get("result", {}).get("value")

            async def wait_for(expression):
                for _ in range(260):
                    if await evaluate(expression):
                        return
                    await asyncio.sleep(0.1)
                raise AssertionError(f"Expected browser state did not appear: {expression}")

            session_storage = "localStorage.setItem('strands_auth_session', " + json.dumps(json.dumps(session)) + ")"
            await call("Page.enable")
            await call("Page.addScriptToEvaluateOnNewDocument", source=(
                "if (location.protocol === 'http:') " + session_storage + ";"
            ))
            start = time.perf_counter()
            await call("Page.navigate", url=url)
            await wait_for("location.protocol === 'http:'")
            expected_identity = json.dumps(session["user"]["user_id"])
            if not await evaluate("JSON.parse(localStorage.getItem('strands_auth_session') || '{}').user?.user_id === " + expected_identity):
                await evaluate(session_storage)
                await call("Page.reload", ignoreCache=True)
            await wait_for("document.body?.innerText.includes('Reliability mailbox')")
            startup = 1000 * (time.perf_counter() - start)
            await evaluate("Array.from(document.querySelectorAll('nav button')).find(b => b.textContent.trim() === 'Inbox')?.click()")
            start = time.perf_counter()
            await wait_for("!!document.querySelector('.thread')")
            inbox = 1000 * (time.perf_counter() - start)
            await evaluate("document.querySelector('.thread')?.click()")
            await wait_for("document.body.innerText.includes('Synthetic Cedar review') && !!document.querySelector('iframe')")
            image = await call("Page.captureScreenshot", format="png", captureBeyondViewport=False)
            (root / "inbox.png").write_bytes(base64.b64decode(image["data"]))
            return {"startup_ms": round(startup, 1), "inbox_ms": round(inbox, 1)}
    finally:
        browser.terminate()
        await asyncio.to_thread(browser.wait, 10)


async def exercise(args: argparse.Namespace) -> None:
    support.Settings = lambda: Settings(_env_file=args.env_file, gmail_client_id=None, gmail_client_secret=None)
    settings, root = support.load_live_settings(run_id=args.run_id, endpoint=args.endpoint, s3_config=args.s3_config)
    app = create_app(settings)
    if args.serve_built:
        app.mount("/", StaticFiles(directory="frontend/dist", html=True), name="built_frontend")
    lifespan = app.router.lifespan_context
    ready = asyncio.Event()
    fixture = {}

    @asynccontextmanager
    async def run(application):
        async with lifespan(application):
            c = application.state.container
            # The synthetic mailbox is inserted after scheduler startup. This
            # exercise has no Gmail credentials or real mailbox network calls.
            fixture.update(zip(("user", "account", "token"), seed(c, args.messages), strict=True))
            ready.set()
            yield

    app.router.lifespan_context = run
    api_port = free_port()
    api_url = f"http://127.0.0.1:{api_port}"
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=api_port, access_log=False))
    task = asyncio.create_task(server.serve())
    vite = None
    index = None
    try:
        await asyncio.wait_for(ready.wait(), 300)
        user, account, token = (fixture[key] for key in ("user", "account", "token"))
        headers = {"Authorization": f"Bearer {token}", "X-Account-Id": account.account_id}
        async with httpx.AsyncClient(timeout=8, trust_env=False) as client:
            await wait_for_http(client, api_url + "/health")
            frontend_url = api_url + "/"
            if args.chrome and not args.serve_built:
                vite_port = free_port()
                frontend = Path("frontend").resolve()
                vite_log = (root / "vite.log").open("wb")
                with vite_log:
                    vite = subprocess.Popen([
                        "node.exe", "node_modules/vite/bin/vite.js", "--host", "127.0.0.1",
                        "--port", str(vite_port), "--strictPort",
                    ], cwd=frontend, stdout=vite_log, stderr=vite_log,
                        env={**os.environ, "STRANDS_VITE_API_TARGET": api_url}, creationflags=subprocess.CREATE_NO_WINDOW)
                frontend_url = f"http://127.0.0.1:{vite_port}/"
                await wait_for_http(client, frontend_url)

            routes = {
                "inbox": "/api/v1/email/threads",
                "search": "/api/v1/email/messages?q=planner%40example.invalid",
                "open_email": f"/api/v1/email/threads/thread-{args.messages - 1}",
                "providers": "/api/v1/providers/status",
                "tasks": "/api/v1/tasks",
                "conversations": "/api/v1/sessions",
                "sync": "/api/v1/email/sync-status",
            }
            async def sample(samples):
                for label, path in routes.items():
                    start = time.perf_counter()
                    response = await client.get(api_url + path, headers=headers)
                    response.raise_for_status()
                    samples[label].append((time.perf_counter() - start) * 1000)

            def p95(samples):
                return {label: round(sorted(times)[math.ceil(len(times) * 0.95) - 1], 1)
                        for label, times in samples.items()}

            warmup_samples = {label: [] for label in routes}
            for _ in range(25):
                await sample(warmup_samples)
            support.print_result({"phase": "cached_reads", "messages": args.messages,
                                  "samples_per_route": 25, "p95_ms": p95(warmup_samples)})
            try:
                browser_report = await browser_check(client, args.chrome, frontend_url, {
                    "user": user.model_dump(mode="json"), "accessToken": token, "renewedAt": int(time.time() * 1000),
                }, root) if args.chrome else None
            except (AssertionError, TimeoutError) as exc:
                browser_report = {"error": type(exc).__name__, "detail": str(exc)}
            support.print_result({"phase": "browser", "measurements": browser_report})
            if args.cached_only:
                return

            await wait_for_http(client, api_url + "/health/ready", timeout=250)
            c = app.state.container
            index = asyncio.create_task(c.email_sync.backfill_provider(
                user_id=user.user_id, account_id=account.account_id, provider_name="cognee", max_batches=1, batch_size=1,
            ))
            worker = c.memory_registry.get("cognee")
            for _ in range(200):
                if worker.rpc_busy:
                    break
                if index.done():
                    await index
                await asyncio.sleep(0.025)
            else:
                raise AssertionError("No live Cognee indexing RPC was observed")
            samples = {label: [] for label in routes}
            during_index = 0
            index_browser_root = root / "browser-during-index"
            index_browser_root.mkdir()
            browser = asyncio.create_task(browser_check(client, args.chrome, frontend_url, {
                "user": user.model_dump(mode="json"), "accessToken": token, "renewedAt": int(time.time() * 1000),
            }, index_browser_root)) if args.chrome else None
            for _ in range(25):
                if not index.done():
                    during_index += 1
                await sample(samples)
            metrics = p95(samples)
            report = {"phase": "live_index", "messages": args.messages, "samples_per_route": 25, "rounds_during_indexing": during_index, "p95_ms": metrics,
                      "browser": None}
            support.print_result(report)
            if browser:
                try:
                    report["browser"] = await browser
                except (AssertionError, TimeoutError) as exc:
                    report["browser"] = {"error": type(exc).__name__, "detail": str(exc)}
            report["index"] = await index
            support.print_result(report)
            assert report["index"]["processed"] == 1
            assert all(metrics[label] < 1000 for label in ("inbox", "search", "providers"))
            assert not args.chrome or (report["browser"] and "error" not in report["browser"])
    finally:
        if vite:
            vite.terminate()
            await asyncio.to_thread(vite.wait, 10)
        if index and not index.done():
            index.cancel()
            await asyncio.gather(index, return_exceptions=True)
        server.should_exit = True
        await task


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--s3-config", type=Path, required=True)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--chrome", type=Path)
    parser.add_argument("--messages", type=int, default=2750)
    parser.add_argument("--cached-only", action="store_true", help="Measure cached reads during live provider startup only")
    parser.add_argument("--serve-built", action="store_true", help="Serve frontend/dist from the isolated API port")
    asyncio.run(exercise(parser.parse_args()))
