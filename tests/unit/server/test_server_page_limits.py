"""What the pages show of a run with thousands of changes and of a large file, and what
they leave out."""

import shutil
from datetime import datetime, timezone

import pytest

pytest.importorskip("nicegui")

from nicegui import ui  # noqa: E402

from desflow.server import schemas, services, views  # noqa: E402

from server_caller import CAPACITY  # noqa: E402
from test_server_pages import (  # noqa: E402, F401
    box,
    elements,
    pages,
    press,
    rows,
    upload,
    wait,
)

MOST = "Shop.resources.packers.max_cap"


async def start(server, packers):
    """Starts a run that goes on during the test."""
    await upload(server, "packers", packers)
    request = schemas.RunRequest(simulation="packers", until=1_000_000, factor=0.1)
    run, _ = await services.start_run(server, request, "api")
    return run


def change(number):
    return schemas.ParamChange(
        change_id=number,
        applied_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        sim_ts=float(number),
        path=CAPACITY,
        old_value=number - 1,
        new_value=number,
        source="model",
        actor=None,
        reason=None,
    )


@pytest.mark.asyncio
async def test_a_run_shows_its_newest_changes_and_says_how_many_there_are(
    pages,  # noqa: F811
    packers,
    monkeypatch,
):
    async with pages() as (browser, server):
        from desflow.server.ui.pages import run as page

        made = [change(number) for number in range(1, 1201)]

        async def read(server, run_id):
            return list(made)

        monkeypatch.setattr(page.views, "get_changes", read)
        run = await start(server, packers)
        user = browser()
        await user.open(f"/runs/{run.run_id}")
        user.find("Changes").click()
        found = await wait(lambda: rows(user, "old"))
        assert [row["change_id"] for row in found] == list(range(1200, 700, -1))
        await user.should_see("The newest 500 of 1,200 changes are shown.")
        # The table goes on with the next change
        made.append(change(1201))
        await wait(lambda: rows(user, "old")[0]["change_id"] == 1201)
        assert len(rows(user, "old")) == 500
        await user.should_see("The newest 500 of 1,201 changes are shown.")
        await services.stop_run(server, run.run_id)


@pytest.mark.asyncio
async def test_undo_of_a_lower_limit_gives_back_the_units_too(
    pages,  # noqa: F811
    packers,
):
    async with pages() as (browser, server):
        run = await start(server, packers)

        async def values():
            """The new value of each parameter after the last change of it."""
            changes = await views.get_changes(server, run.run_id)
            return {one.path: one.new_value for one in changes}

        user = browser()
        await user.open(f"/runs/{run.run_id}")
        await wait(lambda: rows(user, "queue_length"))
        user.find("Parameters").click()
        box(user, MOST).value = "1"
        press(user, "Review changes")
        await wait(lambda: any(b.text == "Apply" for b in elements(user, ui.button)))
        press(user, "Apply")
        await wait(values, lambda found: found.get(MOST) == 1)
        await wait(lambda: any(b.text == "Undo" for b in elements(user, ui.button)))
        press(user, "Undo")
        found = await wait(values, lambda found: found.get(MOST) == 3)
        found = await wait(values, lambda found: found.get(CAPACITY) == 3)
        assert found[MOST] == 3
        await services.stop_run(server, run.run_id)


@pytest.mark.asyncio
async def test_undo_gives_back_the_capacity_that_the_change_replaced(
    pages,  # noqa: F811
    packers,
    monkeypatch,
):
    """The page can be a moment behind the run, which another change reached first."""
    from desflow.server.ui.pages import run as page

    async with pages() as (browser, server):
        run = await start(server, packers)

        async def values():
            changes = await views.get_changes(server, run.run_id)
            return {one.path: one.new_value for one in changes}

        user = browser()
        await user.open(f"/runs/{run.run_id}")
        await wait(lambda: rows(user, "queue_length"))
        user.find("Parameters").click()
        monkeypatch.setattr(page._RunPage, "_values", lambda self: {CAPACITY: 3})
        request = schemas.ParamsRequest(params={CAPACITY: 2}, actor="other")
        await services.change_params(server, run.run_id, request)
        box(user, MOST).value = "1"
        press(user, "Review changes")
        await wait(lambda: any(b.text == "Apply" for b in elements(user, ui.button)))
        press(user, "Apply")
        await wait(values, lambda found: found.get(CAPACITY) == 1)
        await wait(lambda: any(b.text == "Undo" for b in elements(user, ui.button)))
        press(user, "Undo")
        await wait(values, lambda found: found.get(MOST) == 3)
        found = await wait(values, lambda found: found.get(CAPACITY) != 1)
        assert found[CAPACITY] == 2
        await services.stop_run(server, run.run_id)


@pytest.mark.asyncio
async def test_a_schedule_of_a_removed_folder_is_not_among_the_next_runs(
    pages,  # noqa: F811
    packers,
    work_dir,
):
    async with pages() as (browser, server):
        for name in ("packers", "others"):
            await upload(server, name, packers)
            await services.create_schedule(
                server,
                schemas.ScheduleRequest(
                    name=f"{name} nightly", simulation=name, cron="0 3 * * *"
                ),
            )
        user = browser()
        await user.open("/")
        await user.should_see("packers, schedule packers nightly")
        shutil.rmtree(work_dir / "storage" / "sims" / "packers")
        for _ in range(2):  # a change is taken after two looks
            await server.files.sync()
        found = await views.list_simulations(server)
        assert [one.name for one in found.sims] == ["others"]
        await user.should_not_see("packers, schedule packers nightly", retries=100)
        await user.should_see("others, schedule others nightly")
        # The schedule itself is still on, for when the folder is back
        kept = await views.list_schedules(server)
        assert all(one.next_run_at for one in kept) and len(kept) == 2


@pytest.mark.asyncio
async def test_a_large_file_is_shown_up_to_a_limit(pages, packers):  # noqa: F811
    text = "0123456789" * 25_000
    async with pages() as (browser, server):
        await upload(server, "packers", {**packers, "large.txt": text.encode()})
        user = browser()
        await user.open("/sims/packers")
        user.find("Files").click()
        (files,) = [
            one for one in elements(user, ui.select) if "large.txt" in one.options
        ]
        files.value = "large.txt"
        await user.should_see("The first 200,000 of 250,000 characters.", retries=50)
        assert [one.content for one in elements(user, ui.code)] == [text[:200_000]]
        files.value = "main.yaml"
        await user.should_not_see("The first 200,000", retries=50)
