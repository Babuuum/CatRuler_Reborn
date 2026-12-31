"""Read-only receipt admission. Partial installations and invalid markers deny."""

from sqlalchemy import text


async def receipt(conn, target, due, policy, *, epoch, group, prepare_at, deadline):
    objects = (
        await conn.execute(
            text(
                """
        SELECT to_regprocedure('publication_f6.is_ready_transfer_key_v1(text,timestamp with time zone)') IS NOT NULL,
               to_regclass('publication_f6.ready_transfer_valid_v1') IS NOT NULL
    """
            )
        )
    ).one()
    if tuple(objects) == (False, False):
        return None
    if tuple(objects) != (True, True):
        raise ValueError("receipt unavailable")
    marked = (
        await conn.execute(
            text("SELECT publication_f6.is_ready_transfer_key_v1(:target,:due)"),
            dict(target=target, due=due),
        )
    ).scalar_one()
    if marked is False:
        return None
    if marked is not True or policy is None:
        raise ValueError("receipt denied")
    rows = (
        (
            await conn.execute(
                text(
                    """
        SELECT target,due,plan_hash,occurrence,epoch,group_id,source_sha,source_tree,
               installed_oci,policy_version,prepare_at,deadline,caption_hash,frame_hashes
        FROM publication_f6.ready_transfer_valid_v1 WHERE target=:target AND due=:due
    """
                ),
                dict(target=target, due=due),
            )
        )
        .mappings()
        .all()
    )
    expected = dict(
        target=target,
        due=due,
        epoch=epoch,
        group_id=group,
        prepare_at=prepare_at,
        deadline=deadline,
        **policy.parameters(),
    )
    if len(rows) != 1 or any(rows[0][k] != v for k, v in expected.items()):
        raise ValueError("receipt denied")
    return rows[0]


async def spec_receipt(conn, spec):
    return await receipt(
        conn,
        spec.target,
        spec.due,
        spec.identity_policy(),
        epoch=spec.epoch,
        group=spec.group,
        prepare_at=spec.prepare_at,
        deadline=spec.deadline,
    )
