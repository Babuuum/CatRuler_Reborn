"""Absolute deadlines and ordered admission for marked stock generation."""

import asyncio
from datetime import timedelta

LEAD = 1320
# The claim aperture includes recovered-proof, host provisioning, interpreter
# startup, full role revalidation, and the final atomic claim. A measured
# production-profile read-only rehearsal took 10.66s for auth work alone,
# 14.98s for the worker lifecycle (old 10s/15s budgets).
# No late catchup: all bounds remain clipped to prepare_at, and the separate
# generation cutoffs and publication deadline are unchanged.
CLAIM_WINDOW = 90
AUTH_WORK_SECONDS = 25
AUTH_PROCESS_SECONDS = 35
AUTH_COMMUNITY_SECONDS = 10
IMAGE_SECONDS = 300
CAPTION_SECONDS = 58
STAGGER = 60
MAX_ATTEMPTS = 3
CUTOFF = {"worker": 60, "runtime": 45, "child": 30, "supervisor": 20, "lease": 10}


def cutoff(spec, phase):
    return spec.due - timedelta(seconds=CUTOFF[phase])


def remaining(spec, phase, now):
    return max(0, (cutoff(spec, phase) - now).total_seconds())


async def schedule_images(dispatch, *, clock, sleep=asyncio.sleep):
    """dispatch calls started synchronously at actual transport entry.

    At most one task awaits its first transport entry. Already-started tasks
    stream, decode and settle independently while the next admission waits.
    """
    group = {}
    counts = dict.fromkeys(range(1, 5), 0)
    retry = set()
    winners = set()
    next_wire = clock()
    entering = None
    changed = asyncio.Event()
    halted = False

    def close_admissions():
        nonlocal halted
        halted = True
        changed.set()

    async def work(ordinal, number):
        nonlocal entering, next_wire

        def started():
            nonlocal entering, next_wire
            next_wire = clock() + STAGGER
            entering = None
            changed.set()

        try:
            return await dispatch(ordinal, number, started, close_admissions)
        finally:
            if entering == ordinal:
                entering = None
            changed.set()

    async with asyncio.TaskGroup() as tasks:
        while True:
            changed.clear()
            for ordinal, task in tuple(group.items()):
                if task.done():
                    del group[ordinal]
                    outcome = task.result()
                    if outcome == "winner":
                        winners.add(ordinal)
                    elif outcome == "definitive" and counts[ordinal] < MAX_ATTEMPTS:
                        retry.add(ordinal)
                    elif outcome == "hold":
                        close_admissions()
            originals = [ordinal for ordinal, count in counts.items() if not count]
            eligible = originals or sorted(retry)
            if halted or not eligible:
                if not group:
                    break
            elif entering is None and len(group) < 4:
                delay = next_wire - clock()
                if delay <= 0:
                    ordinal = eligible[0]
                    entering = ordinal
                    retry.discard(ordinal)
                    counts[ordinal] += 1
                    group[ordinal] = tasks.create_task(work(ordinal, counts[ordinal]))
                    continue
                timer = asyncio.create_task(sleep(delay))
                wake = asyncio.create_task(changed.wait())
                try:
                    await asyncio.wait(
                        (timer, wake), return_when=asyncio.FIRST_COMPLETED
                    )
                finally:
                    timer.cancel()
                    wake.cancel()
                    await asyncio.gather(timer, wake, return_exceptions=True)
                continue
            await changed.wait()
    return len(winners) == 4 and not halted
