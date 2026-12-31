"""Fixed composition from a protected supervisor-provided FD; no ambient settings."""

import fcntl
import json
import os
import re
import socket
import stat
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath
from types import SimpleNamespace

from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.repositories.provider_account_billing_repo import (
    ProviderAccountBillingRepository,
)
from app.services.catruler_workers_free import DailyWorkersFreePolicy
from app.services.cloudflare_billing_evidence import MODE, SubscriptionEvidence

from .caption_fallback import caption_role
from .photo_broker import BrokerPhotoSource
from .photo_broker import binding as photo_binding
from .photo_grant_candidate import Active, Directory, Scope
from .prep_worker import DirectFreeAuthority
from .provider_wire_trace import Phase, journal_send, make_trace
from .runtime import (
    AdminPrepPhase,
    BillingEvidenceBlockedError,
    DeploymentProof,
    ProviderRole,
    RoleBindings,
    Runtime,
    require,
)
from .runtime_vk import (
    CandidatePhoto,
    PhotoRole,
    ScopedCommunity,
    VerifiedReadRole,
    VKPhotoVerifier,
    WallRead,
)

RESOLVER = "app.publication_queue.deployment_resolver:resolve_runtime"


def _pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate provisioning field")
    return result


def read_protected_fd(fd, maximum):
    if type(fd) not in (int,) or fd < 3:
        raise ValueError("invalid provisioned FD")
    before = os.fstat(fd)

    def stamp(info):
        return (
            info.st_uid,
            info.st_mode,
            info.st_nlink,
            info.st_size,
            info.st_dev,
            info.st_ino,
            info.st_ctime_ns,
            info.st_mtime_ns,
        )

    if (
        before.st_uid != 0
        or fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDONLY
        or before.st_mode not in (stat.S_IFREG | 0o400, stat.S_IFREG | 0o600)
        or before.st_nlink != 1
        or not 1 <= before.st_size <= maximum
    ):
        raise ValueError("unprotected provisioned FD")
    raw = os.pread(fd, before.st_size + 1, 0)
    if len(raw) != before.st_size or stamp(before) != stamp(os.fstat(fd)):
        raise ValueError("provisioned FD changed")
    return raw


def _secret(fd):
    raw = read_protected_fd(fd, 4096)
    if raw.endswith(b"\n"):
        raw = raw[:-1]
    require(bool(raw) and all(33 <= c < 127 for c in raw))
    return raw.decode("ascii")


def _provider_token(data, account):
    fields = _pairs(
        [
            tuple(line.split("=", 1))
            for line in data.decode("ascii").splitlines()
            if line and not line.startswith("#")
        ]
    )
    _object(fields, "CLOUDFLARE_API_TOKEN CLOUDFLARE_ACCOUNT_ID")
    token = fields["CLOUDFLARE_API_TOKEN"]
    require(
        fields["CLOUDFLARE_ACCOUNT_ID"] == account
        and re.fullmatch(r"[A-Za-z0-9_-]{16,256}", token)
    )
    return token


def _object(raw, names):
    require(type(raw) in (dict,) and set(raw) == set(names.split()))
    return raw


def _datetime(value):
    dt = datetime.fromisoformat(value)
    require(dt.utcoffset() == timedelta(0))
    return dt


def _db(raw, *, password_required=True):
    config = _object(raw, "host port database role password_fd marker")
    host = config["host"]
    require(type(host) in (str,) and (host == "127.0.0.1" or _absolute(host)))
    require(type(config["port"]) in (int,) and 1 <= config["port"] <= 65535)
    for name in ("database", "role"):
        require(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_-]{0,62}", config[name]))
    require(re.fullmatch(r"[a-zA-Z0-9_-]{16,128}", config["marker"]))
    fd = config["password_fd"]
    require(fd is None or type(fd) in (int,) and fd >= 3)
    require(not password_required or host != "127.0.0.1" or fd is not None)
    return config


def _engine(config):
    password = (
        _secret(config["password_fd"]) if config["password_fd"] is not None else ""
    )
    if config["host"] == "127.0.0.1":
        url = URL.create(
            "postgresql+asyncpg",
            username=config["role"],
            database=config["database"],
            host=config["host"],
            port=config["port"],
        )
    else:
        url = URL.create(
            "postgresql+asyncpg",
            username=config["role"],
            database=config["database"],
            query={"host": config["host"], "port": str(config["port"])},
        )
    # URL translation can discard a blank password. Pass the empty string at
    # the driver boundary: asyncpg reads PGPASSWORD/pgpass only for None.
    # This still permits Unix peer/trust, but cannot supply a password fallback.
    # Explicit local-only endpoint; no DSN, host list or ambient SSL override.
    return create_async_engine(
        url,
        hide_parameters=True,
        connect_args={"timeout": 3, "ssl": False, "password": password},
    )


async def _check_db(conn, config):
    current = (
        await conn.execute(
            text(
                """
        SELECT current_database(),current_user,session_user,pg_is_in_recovery(),
          shobj_description(d.oid,'pg_database')
        FROM pg_database d WHERE d.datname=current_database()
    """
            )
        )
    ).one()
    require(
        current
        == (config["database"], config["role"], config["role"], False, config["marker"])
    )


async def _check_scoped_app_acl(conn):
    # Check every role the authenticated principal can become, not only
    # immediately inherited grants. PostgreSQL's privilege functions include
    # PUBLIC, owners and column ACLs rather than inspecting grantees by name.
    await conn.execute(text("SET LOCAL statement_timeout='2s'"))
    result = await conn.execute(
        text(
            """
        WITH expected(schema_name, relation_name, kind) AS (
            VALUES ('public','channels','r'),
                   ('public','vk_channel_configs','r'),
                   ('public','tg_channel_configs','r'),
                   ('public','provider_account_billing','r'),
                   ('catruler_scope','vk_publication_channel','v'),
                   ('catruler_scope','cloudflare_billing_evidence','v')
        ), objects AS (
            SELECT c.oid,c.relowner,c.relkind,c.reloptions,e.kind
              FROM expected e
              JOIN pg_catalog.pg_namespace n ON n.nspname=e.schema_name
              JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid AND c.relname=e.relation_name
        ), reachable AS (
            SELECT oid,rolsuper,rolbypassrls,rolcreaterole,rolcreatedb,rolreplication
              FROM pg_catalog.pg_roles
              WHERE rolname=current_user OR pg_catalog.pg_has_role(oid,'MEMBER')
        )
        SELECT (SELECT count(*)=6 FROM objects)
          AND pg_catalog.has_schema_privilege('catruler_scope','USAGE')
          AND NOT EXISTS (
            SELECT 1 FROM reachable r
            WHERE r.rolsuper OR r.rolbypassrls OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication
              OR pg_catalog.has_database_privilege(r.oid,current_database(),'CREATE')
              OR pg_catalog.has_schema_privilege(r.oid,'catruler_scope','CREATE')
              OR pg_catalog.has_schema_privilege(r.oid,'public','CREATE')
          )
          AND NOT EXISTS (
            SELECT 1 FROM objects o WHERE o.relkind::text<>o.kind
              OR (o.kind='v' AND (
                NOT coalesce(o.reloptions @> ARRAY['security_barrier=true'],false)
                OR coalesce(o.reloptions @> ARRAY['security_invoker=true'],false)
                OR NOT pg_catalog.has_table_privilege(o.oid,'SELECT')
              ))
          )
          AND NOT EXISTS (
            SELECT 1 FROM objects o CROSS JOIN reachable r
            WHERE r.oid=o.relowner
              OR pg_catalog.has_table_privilege(r.oid,o.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
              OR pg_catalog.has_any_column_privilege(r.oid,o.oid,'INSERT,UPDATE,REFERENCES')
              OR (o.kind='r' AND (
                pg_catalog.has_table_privilege(r.oid,o.oid,'SELECT')
                OR pg_catalog.has_any_column_privilege(r.oid,o.oid,'SELECT')
              ))
          )
    """
        )
    )
    require(result.scalar_one() is True)


def _absolute(path):
    if type(path) not in (str,) or not path.startswith("/") or len(path) > 1024:
        return False
    parsed = PurePosixPath(path)
    return str(parsed) == path and len(parsed.parts) > 1 and ".." not in parsed.parts


def _photo_directory(config):
    path = config["path"]
    require(_absolute(path))
    require(
        all(type(config[n]) in (int,) and config[n] >= 0 for n in ("uid", "dev", "ino"))
    )

    def fresh():
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        fd = os.open("/", flags)
        try:
            for part in PurePosixPath(path).parts[1:]:
                child = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = child
            out, fd = fd, None
            return out
        finally:
            if fd is not None:
                os.close(fd)

    return Directory(fresh, config["uid"], config["dev"], config["ino"])


def _identity(spec, provision, now):
    require(
        provision["plan_hash"] == spec.plan_hash()
        and (provision["source"], provision["image"], provision["host"])
        == (spec.source, spec.image, spec.host)
        and provision.get("identity_source_tree") == spec.identity_source_tree
        and socket.gethostname() == spec.host
        and type(provision["restore_generation"]) in (int,)
        and provision["restore_generation"] >= spec.restore_floor
        and provision["old_publisher_disabled"] is True
        and provision["exclusive_authority"] is True
    )
    verified, expires = map(
        _datetime, (provision["verified_at"], provision["valid_until"])
    )
    require(verified <= now < expires <= verified + timedelta(minutes=5))
    return expires


async def resolve_runtime(
    spec,
    provisioning_fd,
    *,
    preflight=False,
    stock_authority=None,
    auth_preflight=False,
):
    """Only trusted explicit local provisioning. DB preflight is read-only."""
    require(spec.valid() and spec.stock() and spec.entry_source == RESOLVER)
    raw = json.loads(
        read_protected_fd(provisioning_fd, 16384), object_pairs_hook=_pairs
    )
    if auth_preflight:
        require(spec.marked_stock() and not preflight and stock_authority is None)
    fallback = type(raw) in (dict,) and "caption_fallback" in raw
    provision = _object(
        raw,
        "plan_hash source image host restore_generation old_publisher_disabled exclusive_authority verified_at valid_until queue_db app_db photo provider community_key_fd reader"
        + (" caption_fallback" if fallback else "")
        + (" identity_source_tree" if spec.identity_policy_version is not None else ""),
    )
    _identity(spec, provision, datetime.now(UTC))
    queue_db = _db(provision["queue_db"])
    app_db = _db(provision["app_db"], password_required=not preflight)
    require((queue_db["database"], queue_db["role"]) == (spec.database, spec.db_role))
    photo = provision["photo"]
    broker = None
    brokered = type(photo) in (dict,) and "broker_fd" in photo
    if brokered:
        _object(photo, "broker_fd ticket initial")
        require(
            not preflight
            and type(photo["broker_fd"]) in (int,)
            and photo["broker_fd"] > 2
            and type(photo["ticket"]) in (str,)
            and re.fullmatch(r"[a-f0-9]{32}", photo["ticket"])
        )
    else:
        _object(photo, "path uid dev ino initial")
    require(photo["initial"] is True)
    provider_fields = (
        "account token_fd direct_workers_ai hard_free_cap plan_change_controlled "
        "allow_unknown_headroom known_exhausted verified_at valid_until"
    )
    raw_provider = provision["provider"]
    if isinstance(raw_provider, dict) and "protected_dotenv" in raw_provider:
        provider_fields += " protected_dotenv"
        require(raw_provider["protected_dotenv"] is True)
    live_billing = isinstance(raw_provider, dict) and "billing_mode" in raw_provider
    if live_billing:
        provider_fields += " billing_mode billing_fd"
        require(
            raw_provider["billing_mode"] == MODE
            and raw_provider["account"] == spec.generation_account
            and (
                (raw_provider["billing_fd"] is None)
                or (
                    not preflight
                    and type(raw_provider["billing_fd"]) in (int,)
                    and raw_provider["billing_fd"] >= 3
                )
            )
        )
    provider = _object(raw_provider, provider_fields)
    if auth_preflight:
        require(not fallback and brokered and live_billing)
        require(
            provider
            == dict(
                account=spec.generation_account,
                token_fd=None,
                direct_workers_ai=False,
                hard_free_cap=None,
                plan_change_controlled=False,
                allow_unknown_headroom=False,
                known_exhausted=None,
                verified_at=provision["verified_at"],
                valid_until=provision["valid_until"],
                billing_mode=MODE,
                billing_fd=None,
            )
        )
    stock_prepare = stock_authority is not None and not preflight
    if stock_prepare:
        from .stock_authority import StockAuthorityClient

        require(
            type(stock_authority) is StockAuthorityClient
            and stock_authority.spec == spec
            and spec.marked_stock()
            and live_billing
            and provider["billing_fd"] is None
            and not provider.get("protected_dotenv")
            and not fallback
        )
    elif spec.marked_stock() and not preflight:
        require(brokered)
    raw_reader = provision["reader"]
    shared_photo = type(raw_reader) in (dict,) and "shared_photo" in raw_reader
    reader = _object(
        raw_reader,
        "group anchor source token_fd" + (" shared_photo" if shared_photo else ""),
    )
    if shared_photo:
        require(
            reader["shared_photo"] is True
            and reader["group"] == 209710041
            and reader["anchor"] == 193
            and reader["token_fd"] is None
            and (preflight or brokered or stock_prepare)
        )
    require(
        type(reader["group"]) in (int,)
        and reader["group"] == spec.group
        and type(reader["anchor"]) in (int,)
        and 0 < reader["anchor"] < 2**63
        and reader["source"] == spec.reader_source
        and (
            reader["token_fd"] is None
            or type(reader["token_fd"]) in (int,)
            and reader["token_fd"] >= 3
        )
    )
    if live_billing and not preflight and provider["billing_fd"] is not None:
        require(
            provider["billing_fd"]
            not in (
                provisioning_fd,
                queue_db["password_fd"],
                app_db["password_fd"],
                provider["token_fd"],
                provision["community_key_fd"],
                reader["token_fd"],
            )
        )
    roles = None
    if fallback:
        require(live_billing)
        options = _object(provision["caption_fallback"], "gigachat openrouter")
        used = {
            provisioning_fd,
            queue_db["password_fd"],
            app_db["password_fd"],
            provider["token_fd"],
            provider["billing_fd"],
            provision["community_key_fd"],
            reader["token_fd"],
            photo.get("broker_fd"),
        }
        scoped = []
        for option in (options["gigachat"], options["openrouter"]):
            if option is None:
                scoped.append(None)
                continue
            require(not preflight and type(option) in (dict,))
            entry = dict(option)
            fd = entry.pop("token_fd", None)
            require(type(fd) in (int,) and fd >= 3 and fd not in used)
            used.add(fd)
            scoped.append(caption_role(entry, lambda fd=fd: _secret(fd)))
        roles = tuple(scoped)
    engine = _engine(queue_db)
    app_engine = None

    @asynccontextmanager
    async def sessions():
        nonlocal app_engine
        if app_engine is None:
            app_engine = _engine(app_db)
        async with async_sessionmaker(app_engine)() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            await _check_db(session, app_db)
            if live_billing:
                await _check_scoped_app_acl(session)
            yield session

    async def prove(plan):
        now = datetime.now(UTC)
        expires = _identity(plan, provision, now)
        async with engine.begin() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            await _check_db(conn, queue_db)
        return DeploymentProof(
            plan.plan_hash(),
            provision["source"],
            provision["image"],
            provision["host"],
            provision["restore_generation"],
            True,
            True,
            expires,
            provision.get("identity_source_tree"),
        )

    async def fresh():
        await runtime._preflight()

    async def billing(account):
        async with sessions() as session:
            if live_billing:
                result = await session.execute(
                    text(
                        """
                    SELECT provider,account_id,zero_cost_guaranteed,dashboard_status,
                           dashboard_observed_at,machine_status,machine_verified_at,machine_expires_at
                    FROM catruler_scope.cloudflare_billing_evidence
                    WHERE provider='cloudflare' AND account_id=:account
                """
                    ),
                    dict(account=account),
                )
                row = result.mappings().one_or_none()
                return SimpleNamespace(**row) if row is not None else None
            row = await ProviderAccountBillingRepository(session).get(
                "cloudflare", account
            )
            if row is not None:
                session.expunge(row)
            return row

    bill = None
    if live_billing and not preflight and provider["billing_fd"] is not None:

        async def admit_billing():
            return await runtime._check_prep_candidate(
                phase=(
                    AdminPrepPhase.BOOTSTRAP
                    if runtime._admin_prep is not None
                    else None
                )
            )

        bill = SubscriptionEvidence(
            spec.generation_account,
            spec.plan_hash(),
            admit_billing,
            lambda: _secret(provider["billing_fd"]),
            trace_factory=(
                (
                    lambda: make_trace(
                        runtime.provider_wire_scope(),
                        Phase.CF_BILLING_SUBSCRIPTIONS,
                        sink=runtime._provider_trace_sink,
                    )
                )
                if spec.identity_policy_version == 1
                else None
            ),
        )

    async def policy_proof():
        if runtime._admin_prep is not None:
            return await bill.cached()
        return await bill.get()

    stock_billing = stock_authority is not None and not preflight
    policy = DailyWorkersFreePolicy(
        spec.generation_account,
        billing,
        billing_proof=(
            stock_authority.cached_billing
            if stock_billing
            else (policy_proof if bill is not None else None)
        ),
        plan_hash=spec.plan_hash() if bill is not None or stock_billing else None,
    )
    bootstrap_policy = DailyWorkersFreePolicy(
        spec.generation_account,
        billing,
        billing_proof=bill.get if bill is not None else None,
        plan_hash=spec.plan_hash() if bill is not None else None,
    )

    async def phase_authority(phase):
        require(not preflight and not auth_preflight)
        require(
            provider["account"] == spec.generation_account
            and provider["direct_workers_ai"] is True
            and type(provider["hard_free_cap"]) in (int,)
            and provider["hard_free_cap"] == 10_000
            and provider["plan_change_controlled"] is True
            and provider["allow_unknown_headroom"] is True
            and (
                provider["known_exhausted"] is None
                or provider["known_exhausted"] is False
            )
        )
        if runtime._admin_prep is not None:
            require(type(phase) is AdminPrepPhase and live_billing)
        else:
            require(phase is None)
        if stock_billing:
            proof = await stock_authority.cached_billing()
            if proof is None or not (await policy.evidence()).allowed:
                raise BillingEvidenceBlockedError("billing_evidence_unavailable")
            expires = proof.expires
        elif live_billing:
            require(bill is not None)
            boundary = await runtime._check_prep_candidate(phase=phase)
            checked_policy = (
                bootstrap_policy if phase is AdminPrepPhase.BOOTSTRAP else policy
            )
            if not (await checked_policy.evidence()).allowed:
                raise BillingEvidenceBlockedError("billing_evidence_unavailable")
            proof = await bill.cached()
            if proof is None:
                raise BillingEvidenceBlockedError("billing_evidence_unavailable")
            expires = min(proof.expires, boundary)
            require(datetime.now(UTC) < expires)
        else:
            now = datetime.now(UTC)
            verified, until = map(
                _datetime, (provider["verified_at"], provider["valid_until"])
            )
            require(verified <= now < until <= verified + timedelta(minutes=5))
            expires = min(until, await runtime._preflight())
        return DirectFreeAuthority(
            spec.generation_account,
            expires,
            True,
            True,
            True,
            True,
            provider["known_exhausted"],
        )

    async def authority():
        return await phase_authority(
            AdminPrepPhase.POST_FENCE if runtime._admin_prep is not None else None
        )

    async def provider_role():
        require(not preflight and not auth_preflight)
        await phase_authority(
            AdminPrepPhase.BOOTSTRAP if runtime._admin_prep is not None else None
        )
        if not live_billing:
            require((await policy.evidence()).allowed)
        fd = provider["token_fd"]
        key = (
            _provider_token(read_protected_fd(fd, 4096), spec.generation_account)
            if provider.get("protected_dotenv")
            else _secret(fd)
        )
        settings = SimpleNamespace(
            CLOUDFLARE_API_TOKEN=key,
            CLOUDFLARE_ACCOUNT_ID=spec.generation_account,
            OPEN_ROUTER_API_KEY="",
            HUGGING_FACE_API_KEY="",
            POLLEN_API_KEY="",
        )
        return ProviderRole(RESOLVER, settings, policy, authority, roles)

    async def community():
        require(not preflight)
        await fresh()
        return await ScopedCommunity(
            sessions,
            _secret(provision["community_key_fd"]),
            owner=spec.owner,
            channel=spec.channel,
            group=spec.group,
            source=spec.wall_source,
            view=live_billing,
        )()

    tracker = None

    async def photo_role():
        nonlocal tracker, broker
        require(not preflight and (not shared_photo or brokered))
        await fresh()
        if tracker is None:
            scope = Scope(
                spec.photo_account, spec.group, str(spec.channel), spec.photo_source
            )
            if brokered:
                broker = BrokerPhotoSource(
                    photo["broker_fd"], photo_binding(spec, photo["ticket"])
                )
            tracker = CandidatePhoto(
                broker if brokered else _photo_directory(photo),
                scope,
                spec.photo_source,
                (
                    VKPhotoVerifier()
                    if spec.photo_album_id is None
                    else VKPhotoVerifier(album_id=spec.photo_album_id)
                ),
            )
        return await tracker.resolve(
            Active.ABSENT,
            operation_deadline=int(spec.deadline.timestamp()),
            initial=True,
        )

    async def read_role(candidate=None):
        require(not preflight and (not shared_photo or brokered))
        await fresh()
        current = None
        if shared_photo:
            require(type(candidate) in (PhotoRole,) and candidate.still_current())
            token = candidate.secret
            current = candidate.still_current
        else:
            require(candidate is None)
            wall = (await community()).secret if reader["token_fd"] is None else None
            token = wall if wall is not None else _secret(reader["token_fd"])
        proof = WallRead(
            spec.group,
            token,
            runtime.transport_factory,
            clock=lambda: int(datetime.now(UTC).timestamp()),
            current=current,
        )
        await proof.probe(reader["anchor"])
        await fresh()
        return VerifiedReadRole(
            spec.reader_source,
            token,
            spec.group,
            reader["anchor"],
            min(
                int(spec.deadline.timestamp()), int(datetime.now(UTC).timestamp()) + 300
            ),
        )

    def bind_photo(lease):
        return (
            broker is not None
            and lease.epoch == spec.epoch
            and lease.target == spec.target
            and lease.due == spec.due
            and lease.attempt.group == spec.group
            and datetime.now(UTC) < lease.until <= spec.deadline
            and broker.bind(lease.attempt.key.hex.encode("ascii"))
        )

    async def close():
        if broker is not None:
            broker.close()
        await engine.dispose()
        if app_engine is not None:
            await app_engine.dispose()

    runtime = Runtime(
        spec,
        engine,
        prove,
        RoleBindings(provider_role, photo_role, community, read_role),
        close=close,
        bind_photo=bind_photo if brokered else None,
        shared_photo=shared_photo,
        provider_trace_sink=(
            journal_send
            if spec.identity_policy_version == 1 and not preflight
            else None
        ),
    )
    runtime._stock_authority = stock_authority
    return runtime
