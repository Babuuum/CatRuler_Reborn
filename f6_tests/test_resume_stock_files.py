"""Filesystem tests also run as mapped root in the offline rootless namespace."""

import os
from contextlib import ExitStack
from pathlib import Path

import pytest

from app.publication_queue.deployment_resolver import read_protected_fd
from app.publication_queue.domain import digest
from app.publication_queue.runtime import RuntimeDeniedError
from tools import catruler_queue_install as installer
from tools import catruler_queue_supervisor as supervisor


@pytest.fixture
def mapped_root(tmp_path, monkeypatch):
    if os.geteuid() != 0:
        pytest.skip("requires rootless user namespace")
    # Replace the installed ancestors only. Production checks the opened parent,
    # directories, links, inodes and descriptors in the private fixture itself.
    monkeypatch.setattr(supervisor, "protected_path", lambda path: path)
    parent = tmp_path / "run"
    parent.mkdir(mode=0o755)
    monkeypatch.setattr(supervisor, "_RUN", parent)
    state = tmp_path / "durable"
    state.mkdir(mode=0o700)
    (state / "effect.lock").touch(mode=0o600)
    monkeypatch.setattr(supervisor, "BILLING_STATE", state)
    return parent


def test_preflight_separate_linked_readers_and_child(mapped_root):
    with ExitStack() as first, ExitStack() as second:
        first.enter_context(supervisor._effect_fence(shared=True))
        second.enter_context(supervisor._effect_fence(shared=True))
        a, b = supervisor._PreflightFiles(first), supervisor._PreflightFiles(second)
        fds = [a.record(name, name) for name in supervisor._RECORDS]
        b.record("spec.json", "other")
        with pytest.raises(BlockingIOError), supervisor._effect_fence():
            pass
        pid = os.fork()
        if pid == 0:
            try:
                os.setgroups([])
                os.setgid(1)
                os.setuid(1)
                ok = [read_protected_fd(fd, 100) for fd in fds] == [
                    b'"spec.json"',
                    b'"provision.json"',
                ]
            except BaseException:
                ok = False
            os._exit(0 if ok else 1)
        assert os.waitpid(pid, 0) == (pid, 0)
        first.close()
        assert {p.name for p in mapped_root.iterdir()} == {b.name}
        fd = b.records["spec.json"]
        os.unlink("spec.json", dir_fd=b.fd)
        with pytest.raises(ValueError, match="unprotected"):
            read_protected_fd(fd, 100)
        b.reap_unconfirmed = True
    with supervisor._effect_fence() as fence:
        supervisor.cleanup_stale_preflights(fence)
    assert list(mapped_root.iterdir()) == []


def test_preflight_parent_and_stale_cleanup(mapped_root, monkeypatch):
    mapped_root.chmod(0o777)
    with pytest.raises(RuntimeDeniedError), ExitStack() as stack:
        supervisor._PreflightFiles(stack)
    mapped_root.chmod(0o755)
    with ExitStack() as stack:
        residue = supervisor._PreflightFiles(stack)
        residue.record("spec.json", "benign")
        residue.reap_unconfirmed = True
        live = os.dup(residue.records["spec.json"])
    with supervisor._effect_fence() as fence:
        try:
            supervisor.cleanup_stale_preflights(fence)
            assert (mapped_root / residue.name / "spec.json").exists()
        finally:
            os.close(live)
        foreign = mapped_root / residue.name / "unrecognized"
        foreign.touch()
        supervisor.cleanup_stale_preflights(fence)
        assert foreign.exists()
        foreign.unlink()
        supervisor.cleanup_stale_preflights(fence)
        assert not (mapped_root / residue.name).exists()
    link = mapped_root.with_name("link")
    link.symlink_to(mapped_root)
    monkeypatch.setattr(supervisor, "_RUN", link)
    with pytest.raises(OSError), ExitStack() as stack:
        supervisor._PreflightFiles(stack)


def test_durable_exchange_reopen_and_torn_intent(mapped_root):
    live, staged, intent = (mapped_root / n for n in ("plan", "stage", "intent"))
    installer._persist(live, b"old")
    installer._persist(intent, b"stable-input")
    with pytest.raises(RuntimeDeniedError):
        installer._persist(intent, b"other-input")
    assert not installer._file_layout(live, staged, digest(b"old"), b"new", create=True)
    installer._exchange(live, staged)
    assert installer._file_layout(live, staged, digest(b"old"), b"new", create=True)
    assert staged.read_bytes() == b"old"
    staged.write_bytes(b"torn")
    with pytest.raises(RuntimeDeniedError):
        installer._file_layout(live, staged, digest(b"old"), b"new", create=True)


@pytest.mark.parametrize(
    "cut",
    [
        "native",
        "plan",
        "bundle",
        "grant",
        "release-fsync",
        "config-fsync",
        "start-intent",
        "start-ack",
        "helper",
        "receipt",
        "tree",
        "interpreter",
        "none",
    ],
)
def test_resume_owner_replay_after_each_exchange(mapped_root, monkeypatch, cut):
    import asyncio
    import json
    from dataclasses import replace
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from uuid import uuid4

    from app.publication_queue.stock_authority import canonical, grant_fields
    from f6_tests.test_marked_stock_scheduler import stock_spec

    operation = uuid4()
    config = mapped_root / "etc"
    config.mkdir()
    live = mapped_root / "release"
    stage = live.with_name(f"resume-stock-{operation}.release")
    monkeypatch.setattr(supervisor, "CONFIG", config)
    monkeypatch.setattr(supervisor, "BUNDLE", live)
    monkeypatch.setattr(supervisor, "USER", "daemon")
    worker = installer.pwd.getpwnam("daemon")
    binary = mapped_root / "fixture-executable"
    binary.write_bytes(Path("/usr/bin/true").read_bytes())
    binary.chmod(0o755)
    now = datetime.combine(
        datetime.now(UTC).date(), datetime.min.time(), UTC
    ) + timedelta(hours=12)
    old = stock_spec(now, group=209710041)
    unit = b"fixture unit"
    plan_inputs = []
    for path, spec in [
        (live, old),
        (
            stage,
            replace(
                old,
                due=now + timedelta(hours=1),
                deadline=now + timedelta(minutes=65),
                occurrence=uuid4(),
                identity_source_tree="f" * 40,
            ),
        ),
    ]:
        files = {
            "tools/catruler_queue_install.py": Path(installer.__file__).read_bytes(),
            "app/publication_queue/deployment_resolver.py": b"fixture",
            "tools/catruler_queue_run.py": b"fixture",
            "tools/catruler_queue_supervisor.py": spec.identity_source_tree.encode(),
            "deploy/catruler-queue/catruler-queue.service": unit,
        }
        meta = {}
        for name, raw in files.items():
            leaf = path / name
            leaf.parent.mkdir(parents=True, exist_ok=True)
            leaf.write_bytes(raw)
            leaf.chmod(0o640)
            os.chown(leaf, 0, worker.pw_gid)
            meta[name] = dict(bytes=len(raw), mode=0o640, sha256=digest(raw))
        link = path / "venv/bin/python"
        link.parent.mkdir(parents=True)
        link.symlink_to(binary)
        os.lchown(link, 0, worker.pw_gid)
        dirs = {}
        for root, _, _ in os.walk(path):
            root = Path(root)
            root.chmod(0o750)
            os.chown(root, 0, worker.pw_gid)
            dirs[root.relative_to(path).as_posix()] = dict(mode=0o750)
        manifest = canonical(
            dict(
                files=meta,
                directories=dirs,
                fixed_links={"venv/bin/python": dict(target=str(binary))},
                system_interpreter=dict(
                    path=str(binary), sha256=digest(binary.read_bytes())
                ),
                worker=dict(name="daemon", uid=worker.pw_uid, gid=worker.pw_gid),
            )
        )
        spec = replace(spec, image="sha256:" + digest(manifest))
        receipt = path / "native-stage-receipt.json"
        receipt.write_bytes(
            canonical(
                dict(
                    source=spec.source,
                    tree=spec.identity_source_tree,
                    native_content_id=spec.image,
                    native_manifest_sha256=digest(manifest),
                    stage_inode=[path.stat().st_dev, path.stat().st_ino],
                    worker_uid=worker.pw_uid,
                    worker_gid=worker.pw_gid,
                )
            )
        )
        receipt.chmod(0o640)
        os.chown(receipt, 0, worker.pw_gid)
        seal = canonical(
            dict(
                source=spec.source,
                source_tree=spec.identity_source_tree,
                image=spec.image,
                files={k: v["sha256"] for k, v in meta.items()},
            )
        )
        plan = json.dumps(
            dict(control=spec.protected_fields(), run=[]), default=str
        ).encode()
        plan_inputs.append((spec, manifest, seal, plan, digest(receipt.read_bytes())))
    (old, om, ob, op, orc), (new, nm, nb, np, nrc) = plan_inputs
    scope = SimpleNamespace(
        pool="synthetic",
        utc_day=now.date(),
        units="native",
        balance=5770,
        allocation_digest="b" * 64,
        coverage="isolated",
        caption_cost=730,
        image_cost=420,
        observed_at=old.prepare_at,
        allocation_expires=old.deadline,
        grant_expires=old.deadline,
    )
    old_grant = grant_fields(old, scope)
    evidence = {
        k: old_grant[k]
        for k in ("account", "provider", "pool", "balance", "day", "units")
    }
    evidence.update(
        spent=0,
        observed=old.deadline.isoformat(),
        expires=new.deadline.isoformat(),
        coverage="isolated",
    )
    admin = dict(
        database="vk_test", port=5432, host="/fixture", role="owner", marker="synthetic"
    )
    request = dict(
        operation_id=str(operation),
        activation="start-once",
        database="vk_test",
        database_oid=10001,
        old_plan_sha256=digest(op),
        old_bundle_sha256=digest(ob),
        old_grant_sha256=digest(canonical(old_grant)),
        old_grant=old_grant,
        evidence=evidence,
        old_receipt_sha256=orc,
        new_receipt_sha256=nrc,
    )
    for name, raw in [
        ("plan.json", op),
        ("stock-refresh.json", canonical(old_grant)),
        ("bundle.json", ob),
        ("local.json", canonical(dict(queue_marker=admin["marker"]))),
        ("roles.json", canonical(dict(queue_db=admin | dict(role=new.db_role)))),
    ]:
        installer._persist(config / name, raw)
    committed, starts = [], []

    async def transaction(
        engine, admin, old, new, grant, c, derived, *, write, oid, probe
    ):
        assert oid == request["database_oid"]
        if not committed:
            assert write
            committed.append(c)
        assert committed == [c]
        return True

    monkeypatch.setattr(installer, "_resume_transaction", transaction)
    monkeypatch.setattr(installer, "_stopped", lambda sup: digest(unit))
    monkeypatch.setattr(supervisor, "check_local", lambda *args: None)
    monkeypatch.setattr(
        installer.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(stdout=b"preflight_ok\n"),
    )

    final_syncs = []
    sync_cuts = {"release-fsync": "release", "config-fsync": "stock-refresh.json"}
    activation = supervisor.BILLING_STATE / f"resume-stock-{operation}.start"

    def systemctl(args):
        if args[1] == "start":
            assert final_syncs == [live.parent, config]
            assert activation.is_file()
            starts.append(args)
            if cut == "start-ack":
                raise TimeoutError
            return ""
        return "ActiveState=active\nMainPID=1\nUnitFileState=disabled\nNRestarts=0"

    monkeypatch.setattr(supervisor, "check_output", systemctl)
    exchange = installer._exchange
    interrupted = []
    points = {
        "release": "native",
        "plan.json": "plan",
        "bundle.json": "bundle",
        "stock-refresh.json": "grant",
    }

    def fail_fsync(fd):
        raise OSError("injected directory fsync failure")

    def interrupt(first, second):
        if sync_cuts.get(cut) == first.name and not interrupted:
            interrupted.append(cut)
            with monkeypatch.context() as patch:
                patch.setattr(os, "fsync", fail_fsync)
                exchange(first, second)
            return
        exchange(first, second)
        if points[first.name] == cut and not interrupted:
            interrupted.append(cut)
            raise InterruptedError

    monkeypatch.setattr(installer, "_exchange", interrupt)
    sync_directory = installer._fsync_directory
    fail_final_sync = False

    def track_final_sync(path):
        assert not activation.exists()
        if fail_final_sync and path == config:
            with monkeypatch.context() as patch:
                patch.setattr(os, "fsync", fail_fsync)
                sync_directory(path)
        else:
            sync_directory(path)
        final_syncs.append(path)

    monkeypatch.setattr(installer, "_fsync_directory", track_final_sync)
    original_start = installer._start_and_record
    with ExitStack() as stack:
        args = SimpleNamespace(operation_id=operation)
        for key, raw in [
            ("plan", op),
            ("successor", np),
            ("old_manifest", om),
            ("new_manifest", nm),
            ("resume", canonical(request)),
            ("bundle", nb),
        ]:
            leaf = mapped_root / key
            installer._persist(leaf, raw)
            setattr(args, key + "_fd", supervisor.open_fd(leaf, stack))

        def run():
            return asyncio.run(
                installer.resume_stock(
                    None, admin, installer.load_plan(args.plan_fd), args
                )
            )

        if cut in ("helper", "receipt", "tree", "interpreter"):
            if cut == "helper":
                (stage / "tools/catruler_queue_run.py").write_bytes(b"changed")
            if cut == "receipt":
                (stage / "native-stage-receipt.json").write_bytes(b"{}")
            if cut == "interpreter":
                binary.write_bytes(b"changed")
            if cut == "tree":
                bad = json.loads(nb) | dict(source_tree=old.identity_source_tree)
                path = mapped_root / "wrong-seal"
                installer._persist(path, canonical(bad))
                args.bundle_fd = supervisor.open_fd(path, stack)
            with pytest.raises(RuntimeDeniedError):
                run()
            assert (
                not committed
                and not starts
                and (config / "plan.json").read_bytes() == op
            )
            return
        if cut in points.values():
            with pytest.raises(InterruptedError):
                run()
        if cut in sync_cuts:
            staged_inode = stage.stat().st_ino
            with pytest.raises(OSError, match="injected directory fsync failure"):
                run()
            assert not activation.exists() and not starts and not final_syncs
            assert live.stat().st_ino == staged_inode
            if cut == "config-fsync":
                assert (config / "stock-refresh.json").read_bytes() != canonical(
                    old_grant
                )
            fail_final_sync = True
            with pytest.raises(OSError, match="injected directory fsync failure"):
                run()
            assert not activation.exists() and not starts
            assert final_syncs == [live.parent]
            final_syncs.clear()
            fail_final_sync = False
        if cut == "start-intent":

            def die(*args):
                raise InterruptedError

            monkeypatch.setattr(installer, "_start_and_record", die)
            with pytest.raises(InterruptedError):
                run()
            monkeypatch.setattr(installer, "_start_and_record", original_start)
        unknown = cut in ("start-intent", "start-ack")
        assert run() == (
            "resume_stock_activation_unknown" if unknown else "resume_stock_started"
        )
        assert run() == (
            "resume_stock_activation_unknown"
            if unknown
            else "resume_stock_previously_started"
        )
        assert len(committed) == 1 and len(starts) == int(cut != "start-intent")
        assert (config / "plan.json").read_bytes() == np
        assert (config / f"resume-stock-{operation}.plan.json").read_bytes() == op
        assert (stage / "native-stage-receipt.json").is_file()


def test_hard_kill_and_replaced_directory(mapped_root):
    import signal

    ready, signal_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(ready)
        try:
            with supervisor._effect_fence(shared=True), ExitStack() as stack:
                records = supervisor._PreflightFiles(stack)
                records.record("spec.json", "synthetic")
                os.write(signal_fd, b"1")
                signal.pause()
        finally:
            os._exit(1)
    os.close(signal_fd)
    try:
        assert os.read(ready, 1) == b"1"
        with pytest.raises(BlockingIOError), supervisor._effect_fence():
            pass
    finally:
        os.close(ready)
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    with supervisor._effect_fence() as fence:
        supervisor.cleanup_stale_preflights(fence)
    assert not list(mapped_root.iterdir())
    with ExitStack() as stack:
        records = supervisor._PreflightFiles(stack)
        original = mapped_root / records.name
        original.rename(mapped_root / "moved")
        original.mkdir(mode=0o700)
        with pytest.raises(RuntimeDeniedError):
            records.record("spec.json", "synthetic")
        records.reap_unconfirmed = True
    assert list(original.iterdir()) == []


def test_canonical_continuation_and_day_bounds():
    from dataclasses import replace
    from datetime import UTC, datetime, timedelta
    from uuid import UUID

    from f6_tests.test_marked_stock_scheduler import stock_spec

    due = datetime(2031, 5, 6, 12, tzinfo=UTC)
    old = replace(stock_spec(due, group=209710041), occurrence=UUID(int=3))
    new = replace(
        old,
        due=due + timedelta(hours=1),
        deadline=due + timedelta(minutes=65),
        occurrence=UUID(int=4),
        source="f" * 40,
        identity_source_tree="d" * 40,
        image="sha256:" + "e" * 64,
    )
    budget = dict(
        provider="cloudflare",
        account=old.generation_account,
        pool="fixture",
        day=due.date().isoformat(),
        units="native",
        balance=5770,
    )
    base = budget | dict(caption_cost=730, image_cost=420, allocation="a" * 64)
    evidence = budget | dict(
        spent=0,
        coverage="all_consumers",
        observed=old.deadline.isoformat(),
        expires=new.deadline.isoformat(),
    )

    def derive(successor=new, proof=None, inputs="0" * 64):
        return installer.continuation(
            old,
            successor,
            base,
            evidence if proof is None else proof,
            UUID(int=5),
            inputs,
        )

    record, grant = derive()
    assert (
        record["continuation_digest"]
        == "3ea6071963e78fcb5b62ff7b581e1235fa07bf445e9dcc5aad365be5c2293d3a"
    )
    assert (
        record["grant_digest"]
        == "1b8fcc9cd50dc978e4a84b9f329b9450f2a11bdbbec3c05faa40ffe269c238a3"
    )
    assert derive(inputs="1" * 64)[1] == grant
    for changes in (
        dict(spent=1),
        dict(pool="other"),
        dict(balance=5771),
        dict(account="f" * 32),
        dict(coverage="unknown"),
        dict(units="other"),
        dict(day="2031-05-07"),
        dict(expires=(new.deadline - timedelta(seconds=1)).isoformat()),
        dict(expires=(new.deadline + timedelta(days=1)).isoformat()),
    ):
        with pytest.raises(RuntimeDeniedError):
            derive(proof=evidence | changes)
    for successor in (
        replace(new, identity_source_tree=old.identity_source_tree),
        replace(new, image=old.image),
        replace(new, occurrence=old.occurrence),
        replace(
            new,
            due=new.due + timedelta(days=1),
            deadline=new.deadline + timedelta(days=1),
        ),
    ):
        with pytest.raises(RuntimeDeniedError):
            derive(successor)
