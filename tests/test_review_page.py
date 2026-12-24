"""The review page in a real browser, with a real database behind it."""

import threading
import time
from pathlib import Path

import psycopg
import pytest
import uvicorn
from playwright.sync_api import expect, sync_playwright

from app import create_app
from postgres import add_alerts, free_port
from store import Store
from upi_sentinel import review_queue

CHROMIUM = Path("/opt/pw-browsers/chromium")


@pytest.fixture(scope="module")
def browser():
    with sync_playwright() as playwright:
        # CI has Chrome, so no browser needs to be downloaded
        found = {"executable_path": CHROMIUM} if CHROMIUM.exists() else {"channel": "chrome"}
        yield playwright.chromium.launch(**found)


@pytest.fixture
def visit(server, queue, browser):
    """Opens the page for one analyst. The app gives up on the database after 4 seconds."""
    review_queue.set_up(queue, "app")
    app = create_app(Store(server.conninfo("app", queue.info.dbname), retry_for=4))
    web = uvicorn.Server(uvicorn.Config(app, port=free_port(), log_level="error"))
    thread = threading.Thread(target=web.run, daemon=True)
    thread.start()
    while not web.started:
        time.sleep(0.05)
    contexts, errors = [], []

    def visit(name, **options):
        context = browser.new_context(
            extra_http_headers={"x-forwarded-email": f"{name}@example.com"}, **options
        )
        contexts.append(context)
        page = context.new_page()
        page.on("pageerror", errors.append)
        page.goto(f"http://127.0.0.1:{web.config.port}/")
        return page

    yield visit
    for context in contexts:
        context.close()
    web.should_exit = True
    thread.join()
    if not server.running():
        server.start()
    assert not errors


def rows(page):
    return page.locator(".list button strong")


def open_first(page):
    rows(page).first.click()
    expect(page.locator(".decide")).to_be_visible()


def totals(page, *numbers):
    expect(page.locator(".statuses b")).to_have_text([str(n) for n in numbers])


def stored(database):
    query = "SELECT txn_id, decision, note, decided_by FROM review.decisions ORDER BY decided_at"
    return database.execute(query).fetchall()


def test_an_analyst_works_through_the_queue(visit, queue):
    add_alerts(queue, *[f"T{n:02d}" for n in range(60)])
    page = visit("anita")
    expect(rows(page)).to_have_count(50)
    page.click("#more")
    expect(rows(page)).to_have_count(60)
    expect(page.locator("#more")).to_be_hidden()

    open_first(page)
    page.click(".ESCALATE")
    expect(page.locator(".problem")).to_contain_text("Add a note")
    page.fill("#note", "Ask the bank")
    page.click(".ESCALATE")
    expect(page.locator(".detail")).to_contain_text("T01")  # The next alert opens by itself
    page.click(".BLOCK")
    expect(page.locator(".detail")).to_contain_text("T02")
    totals(page, 58, 1, 1, 0)
    assert stored(queue) == [
        ("T00", "ESCALATE", "Ask the bank", "anita@example.com"),
        ("T01", "BLOCK", "", "anita@example.com"),
    ]


def test_the_second_analyst_sees_who_was_first_and_keeps_the_note(visit, queue):
    add_alerts(queue, "T1")
    anita, ravi = visit("anita"), visit("ravi")
    open_first(anita)
    open_first(ravi)
    anita.click(".BLOCK")
    totals(anita, 0, 0, 1, 0)
    ravi.fill("#note", "Looks fine")
    ravi.click(".CLEAR")
    expect(ravi.locator(".problem")).to_contain_text("Your decision was not stored")
    expect(ravi.locator(".history")).to_contain_text("anita@example.com")
    expect(ravi.locator("#note")).to_have_value("Looks fine")
    assert len(stored(queue)) == 1


def test_a_decision_made_while_the_database_is_down_can_be_sent_again(visit, queue, server):
    add_alerts(queue, "T1")
    database = queue.info.dsn
    page = visit("anita")
    open_first(page)
    page.fill("#note", "Seen before")
    server.stop()
    page.click(".CLEAR")
    expect(page.locator(".problem")).to_contain_text("not confirmed yet", timeout=20_000)
    expect(page.locator(".BLOCK")).to_have_count(0)  # Nothing else can be decided meanwhile
    server.start()
    page.click("text=Send it again")
    expect(page.locator("#toast")).to_contain_text("The decision is stored", timeout=20_000)
    with psycopg.connect(database) as again:
        assert stored(again) == [("T1", "CLEAR", "Seen before", "anita@example.com")]


def test_a_database_that_is_down_is_explained(visit, queue, server):
    add_alerts(queue, "T1")
    server.stop()
    page = visit("anita")
    expect(page.locator("#banner")).to_contain_text("database is not answering", timeout=20_000)
    server.start()
    page.click("#banner button")
    expect(rows(page)).to_have_count(1, timeout=20_000)
    expect(page.locator("#banner")).to_be_hidden()


def test_no_alerts(visit, queue):
    page = visit("anita")
    expect(page.locator(".list")).to_contain_text("No open alerts")
    totals(page, 0, 0, 0, 0)
    add_alerts(queue, "T1")
    page.click("#refresh")
    expect(rows(page)).to_have_count(1)
    page.select_option("#pattern", "unclear")
    expect(page.locator(".list")).to_contain_text("No alerts match")


def test_text_from_the_data_is_never_run(visit, queue):
    attack = "<img src=x onerror=document.title='hacked'>"
    add_alerts(queue, "T1", description=attack, facts=[attack], payer=attack, city=attack)
    page = visit("anita")
    open_first(page)
    expect(page.locator(".summary")).to_have_text(attack)
    assert "hacked" not in page.title()


def test_a_phone_shows_one_thing_at_a_time(visit, queue):
    add_alerts(queue, "T1")
    page = visit("anita", viewport={"width": 390, "height": 844})
    open_first(page)
    expect(page.locator(".list")).to_be_hidden()
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.click("text=Back to the list")
    expect(rows(page).first).to_be_visible()
