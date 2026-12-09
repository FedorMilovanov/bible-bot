# ruff: noqa: RUF001
"""Browser smoke of the actual CI production image, using only local test data.

This is anonymous browser evidence, not Telegram WebView/provider acceptance.
External requests (including Telegram SDK) are intentionally blocked.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

from playwright.sync_api import Page, expect, sync_playwright


BASE = "http://127.0.0.1:18080"
VIEWPORTS = ((320, 640), (390, 844), (667, 375), (1280, 900))


def capture(page: Page, directory: Path, manifest: dict, name: str, *, full_page: bool = False) -> None:
    page.evaluate("""async () => {
        await document.fonts.ready;
        await Promise.allSettled(document.getAnimations().filter(
            a => Number.isFinite(a.effect?.getComputedTiming().endTime)
        ).map(a => a.finished));
    }""")
    geometry = page.evaluate("""() => ({
        width: document.documentElement.clientWidth,
        scrollWidth: document.documentElement.scrollWidth,
        scrollY: window.scrollY,
        badControls: [...document.querySelectorAll('.screen.active button')]
            .map(b => ({label: b.textContent.trim(), rect: b.getBoundingClientRect()}))
            .filter(({rect: r}) => r.width > 0 && r.height > 0 &&
                (r.left < -1 || r.right > innerWidth + 1 || r.height < 43.5))
            .map(({label}) => label)
    })""")
    assert geometry["scrollWidth"] <= geometry["width"] + 1, geometry
    assert not geometry["badControls"], geometry
    path = directory / f"{name}.png"
    page.screenshot(path=str(path), full_page=full_page)
    manifest["captures"].append({
        "file": path.name,
        "viewport": page.viewport_size,
        "full_page": full_page,
        "geometry": geometry,
    })


def exercise(browser, directory: Path, manifest: dict, width: int, height: int) -> None:
    prefix = f"{width}x{height}"
    context = browser.new_context(
        viewport={"width": width, "height": height},
        device_scale_factor=1,
        has_touch=width <= 667,
        locale="ru-RU",
    )
    page = context.new_page()
    errors = []
    writes = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("request", lambda request: writes.append(request.url) if request.method == "POST" else None)
    page.route("**/*", lambda route: route.continue_() if route.request.url.startswith(BASE + "/") else route.abort())
    try:
        response = page.goto(BASE + "/miniapp/", wait_until="load", timeout=15000)
        assert response is not None and response.ok
        home = page.locator("#screen-home")
        menu = page.locator("#courseMenu")
        expect(home).to_be_visible()
        expect(menu).to_have_attribute("aria-busy", "false")
        expect(page.locator("#userBadge")).to_have_text("Открой в Telegram")
        expect(home.locator(".hint")).not_to_contain_text("MongoDB")

        for chapter in (2, 3, 4, 5):
            card = menu.get_by_role("button", name=re.compile(rf"^Глава {chapter}\."))
            expect(card).to_be_visible()
            expect(card).to_contain_text("без рейтинга")
            expect(card).not_to_contain_text("Reviewed")

        capture(page, directory, manifest, prefix + "-home")
        capture(page, directory, manifest, prefix + "-home-full", full_page=True)
        page.locator("#openBotBtn").scroll_into_view_if_needed()
        assert page.locator(".header").bounding_box()["y"] >= -1
        capture(page, directory, manifest, prefix + "-home-bottom")

        for chapter in (2, 3, 4, 5):
            menu.get_by_role("button", name=re.compile(rf"^Глава {chapter}\.")).click()
            levels = page.locator("#screen-levels")
            expect(levels).to_be_visible()
            expect(page.locator("#levelsTitle")).to_contain_text(f"Глава {chapter}")
            expect(levels.locator(".card")).to_contain_text("без рейтинга")
            expect(levels.locator(".card")).not_to_contain_text("Reviewed")
            expect(levels.locator(".level-btn")).to_have_count(3)
            capture(page, directory, manifest, prefix + f"-chapter-{chapter}")
            if chapter == 3:
                levels.locator(".level-btn").first.click()
                toast = page.locator("#toast")
                expect(toast).to_be_visible()
                expect(toast).to_contain_text("Для прохождения открой приложение из Telegram-бота.")
                expect(page.locator("#screen-quiz")).to_be_hidden()
                assert not writes, writes
                capture(page, directory, manifest, prefix + "-anonymous-auth")
                expect(toast).to_be_hidden(timeout=6000)
            levels.locator("button[data-back='home']").click()
            expect(home).to_be_visible()

        home.locator("button[data-action='about']").click()
        about = page.locator("#screen-about")
        expect(about).to_be_visible()
        expect(about.locator(".muted")).to_have_text("Soli Deo Gloria")
        capture(page, directory, manifest, prefix + "-about")
        assert not errors, errors
        assert not writes, writes
    except Exception:
        page.screenshot(path=str(directory / (prefix + "-failure.png")), full_page=True)
        raise
    finally:
        context.close()


def main() -> None:
    directory = Path(sys.argv[1])
    revision = sys.argv[2]
    assert re.fullmatch(r"[0-9a-f]{40}", revision)
    directory.mkdir(parents=True, exist_ok=True)
    manifest = {
        "revision": revision,
        "scope": "anonymous browser, local production image, external SDK blocked",
        "status": "FAIL",
        "captures": [],
    }
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            try:
                manifest["browser"] = browser.version
                request = playwright.request.new_context()
                try:
                    response = request.get(BASE + "/meta", timeout=10000)
                    assert response.ok
                    assert response.json()["revision"] == revision
                finally:
                    request.dispose()
                for width, height in VIEWPORTS:
                    exercise(browser, directory, manifest, width, height)
                manifest["status"] = "PASS"
                print(f"miniapp-browser-ok: {len(manifest['captures'])} frames, {revision}")
            finally:
                browser.close()
    finally:
        (directory / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )


if __name__ == "__main__":
    main()
