from __future__ import annotations

import random
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ovos_monitor.pipeline.storage_paths import ensure_unique_path, sanitize_download_filename


@dataclass
class YandexBrowserResult:
    success: bool
    saved_paths: list[str]
    error_message: str | None = None
    captcha_detected: bool = False


class YandexBrowserSession:
    def __init__(
        self,
        profile_dir: Path | None,
        *,
        headed: bool = True,
        timeout_sec: int = 45,
        cdp_endpoint_url: str | None = None,
    ) -> None:
        self.profile_dir = profile_dir
        self.headed = headed
        self.timeout_ms = max(1, timeout_sec) * 1000
        self.cdp_endpoint_url = (cdp_endpoint_url or "").strip() or None
        self._playwright_cm: Any = None
        self._playwright: Any = None
        self._browser: Any = None
        self._context: Any = None
        self._page: Any = None
        self._captcha_hits: int = 0
        self._owns_browser = False
        self._owns_page = False

    def open(self) -> None:
        try:
            from playwright.sync_api import sync_playwright
        except Exception as exc:  # pragma: no cover - environment dependent
            raise RuntimeError(f"Playwright is not available: {exc}") from exc

        self._playwright_cm = sync_playwright()
        self._playwright = self._playwright_cm.start()
        if self.cdp_endpoint_url:
            browser = self._playwright.chromium.connect_over_cdp(self.cdp_endpoint_url, timeout=self.timeout_ms)
            contexts = list(browser.contexts)
            if not contexts:
                browser.close()
                raise RuntimeError(f"No browser contexts available via CDP: {self.cdp_endpoint_url}")
            self._browser = browser
            self._context = contexts[0]
            self._owns_browser = False
            self._page = self._context.new_page()
            self._owns_page = True
            return

        if self.profile_dir is None:
            raise RuntimeError("profile_dir is required when cdp_endpoint_url is not set")
        self.profile_dir.mkdir(parents=True, exist_ok=True)
        self._context = self._playwright.chromium.launch_persistent_context(
            user_data_dir=str(self.profile_dir),
            headless=not self.headed,
            accept_downloads=True,
            locale="ru-RU",
            timezone_id="Europe/Moscow",
            viewport={"width": 1440, "height": 900},
        )
        self._browser = self._context
        self._owns_browser = True
        pages = list(self._context.pages)
        self._page = pages[0] if pages else self._context.new_page()
        self._owns_page = False

    def close(self) -> None:
        if self._owns_page and self._page is not None:
            try:
                self._page.close()
            except Exception:
                pass
        if self._browser is not None and self._owns_browser:
            self._browser.close()
        if self._playwright is not None:
            self._playwright.stop()
        self._page = None
        self._browser = None
        self._context = None
        self._playwright = None
        self._playwright_cm = None
        self._owns_browser = False
        self._owns_page = False

    def download_share(self, share_url: str, download_dir: Path) -> YandexBrowserResult:
        if self._page is None:
            return YandexBrowserResult(success=False, saved_paths=[], error_message="Yandex browser session is not open")

        download_dir.mkdir(parents=True, exist_ok=True)
        page = self._page
        try:
            page.goto(share_url, wait_until="domcontentloaded", timeout=self.timeout_ms)
            _wait_for_page_ready(page, self.timeout_ms)
            _human_pause(page, 900, 1800)
            _simulate_light_reading(page)
            _dismiss_overlays(page, self.timeout_ms)
            if _looks_like_blocked_link(page):
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Yandex link is blocked or unavailable: {page.url}",
                    captcha_detected=False,
                )
            if _looks_like_download_forbidden(page):
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Yandex link is blocked or unavailable: download is forbidden for {page.url}",
                    captcha_detected=False,
                )
            if _looks_like_captcha(page):
                self._captcha_hits += 1
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Yandex captcha blocked: {page.url}",
                    captcha_detected=True,
                )

            last_error: str | None = None
            for step_name, selectors, expect_download in _iter_download_scenarios():
                _dismiss_overlays(page, self.timeout_ms)
                result, step_error, step_completed = _try_download_with_selectors(
                    page=page,
                    selectors=selectors,
                    download_dir=download_dir,
                    timeout_ms=self.timeout_ms,
                    expect_download=expect_download,
                )
                if result is not None:
                    self._captcha_hits = 0
                    return result
                if step_error:
                    last_error = f"{step_name}: {step_error}"
                if _looks_like_captcha(page):
                    self._captcha_hits += 1
                    return YandexBrowserResult(
                        success=False,
                        saved_paths=[],
                        error_message=f"Yandex captcha blocked: {page.url}",
                        captcha_detected=True,
                    )
                if step_name == "tile_open":
                    if step_completed:
                        _wait_for_page_ready(page, self.timeout_ms)
                    _human_pause(page, 700, 1400)
                    _simulate_light_reading(page)
                if step_name == "row_menu_open":
                    if step_completed:
                        _human_pause(page, 500, 900)
                    _simulate_light_reading(page)

            return YandexBrowserResult(
                success=False,
                saved_paths=[],
                error_message=last_error or f"Download control not found on page: {page.url}",
                captcha_detected=_looks_like_captcha(page),
            )
        except Exception as exc:
            return YandexBrowserResult(
                success=False,
                saved_paths=[],
                error_message=f"Yandex browser download failed: {exc}",
                captcha_detected=_looks_like_captcha(page),
            )


def try_download_yandex_with_browser(
    share_url: str,
    download_dir: Path,
    profile_dir: Path | None,
    timeout_sec: int,
    *,
    headed: bool = True,
    cdp_endpoint_url: str | None = None,
) -> YandexBrowserResult:
    session = YandexBrowserSession(
        profile_dir=profile_dir,
        headed=headed,
        timeout_sec=timeout_sec,
        cdp_endpoint_url=cdp_endpoint_url,
    )
    try:
        session.open()
        return session.download_share(share_url, download_dir)
    except Exception as exc:
        return YandexBrowserResult(success=False, saved_paths=[], error_message=str(exc))
    finally:
        session.close()


def _iter_download_scenarios() -> tuple[tuple[str, tuple[str, ...], bool], ...]:
    return (
        (
            "direct_download",
            (
                "button:has-text('Скачать')",
                "a:has-text('Скачать')",
                "button:has-text('Download')",
                "a:has-text('Download')",
                "[aria-label*='Скачать']",
                "[title*='Скачать']",
                "[data-testid*='download']",
                "[data-testid='download-button']",
                "button[class*='download']",
                "a[class*='download']",
            ),
            True,
        ),
        (
            "tile_open",
            (
                "text=/.*\\.pdf$/i",
                "text=/.*\\.docx?$/i",
                "text=/.*\\.zip$/i",
                "[role='button'][data-index='0']",
                "[data-testid*='item']",
                "[class*='listing-item']",
                "[class*='public-item']",
                "main a",
            ),
            False,
        ),
        (
            "row_menu_open",
            (
                "button[aria-label='Ещё']",
                ".more-button",
                "[class*='more-button']",
            ),
            False,
        ),
        (
            "viewer_download",
            (
                "button:has-text('Скачать')",
                "a:has-text('Скачать')",
                "text=Скачать",
                "[role='menuitem']:has-text('Скачать')",
                "[aria-label*='Скачать']",
                "[title*='Скачать']",
                "[data-testid*='download']",
                "[data-testid='download-button']",
                "button[class*='download']",
                "a[class*='download']",
            ),
            True,
        ),
    )


def _try_download_with_selectors(
    page,
    selectors: tuple[str, ...],
    download_dir: Path,
    timeout_ms: int,
    *,
    expect_download: bool,
) -> tuple[YandexBrowserResult | None, str | None, bool]:
    last_error: str | None = None
    timeout_error_type = _get_playwright_timeout_error()
    for selector in selectors:
        try:
            locator = page.locator(selector).first
            if locator.count() == 0:
                continue
            locator.scroll_into_view_if_needed(timeout=min(timeout_ms, 5000))
            try:
                locator.hover(timeout=min(timeout_ms, 4000))
            except Exception:
                pass
            _human_pause(page, 250, 700)
            if expect_download:
                with page.expect_download(timeout=timeout_ms) as download_info:
                    _click_with_fallback(locator, timeout_ms)
                download = download_info.value
                filename = _sanitize_download_filename(download.suggested_filename)
                target_path = _ensure_unique_path(download_dir / filename)
                download.save_as(str(target_path))
                _human_pause(page, 500, 1000)
                return YandexBrowserResult(success=True, saved_paths=[str(target_path)]), None, True
            _click_with_fallback(locator, timeout_ms)
            _human_pause(page, 800, 1400)
            return None, None, True
        except timeout_error_type as exc:
            last_error = f"selector {selector}: {exc}"
        except Exception as exc:
            last_error = f"selector {selector}: {exc}"
    return None, last_error, False


def _click_with_fallback(locator, timeout_ms: int) -> None:
    try:
        locator.click(timeout=timeout_ms)
        return
    except Exception as exc:
        message = str(exc).lower()
        if "intercepts pointer events" not in message and "timeout" not in message:
            raise
    try:
        locator.click(timeout=min(timeout_ms, 5000), force=True)
        return
    except Exception:
        pass
    handle = locator.element_handle()
    if handle is None:
        raise RuntimeError("Unable to resolve element handle for click fallback")
    handle.evaluate("(el) => el.click()")


def _get_playwright_timeout_error() -> type[Exception]:
    try:
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
        return PlaywrightTimeoutError
    except Exception:  # pragma: no cover - environment dependent
        return TimeoutError


def _wait_for_page_ready(page, timeout_ms: int) -> None:
    try:
        page.wait_for_load_state("networkidle", timeout=min(timeout_ms, 15000))
    except Exception:
        pass
    page.wait_for_timeout(900)


def _human_pause(page, min_ms: int, max_ms: int) -> None:
    delay = random.randint(min_ms, max(max_ms, min_ms))
    page.wait_for_timeout(delay)


def _simulate_light_reading(page) -> None:
    try:
        page.mouse.move(240, 180)
        page.wait_for_timeout(180)
        page.mouse.wheel(0, 500)
        page.wait_for_timeout(320)
        page.mouse.wheel(0, -180)
        page.wait_for_timeout(220)
    except Exception:
        pass


def _dismiss_overlays(page, timeout_ms: int) -> None:
    selectors = (
        "button[aria-label*='Закры']",
        "button[aria-label*='Close']",
        "button:has-text('Закрыть')",
        "button:has-text('Понятно')",
        "button:has-text('Понял')",
        "button:has-text('Ок')",
        "button:has-text('OK')",
        "[data-testid*='close']",
        "[class*='close']",
        "[class*='modal'] button",
    )
    for selector in selectors:
        try:
            locator = page.locator(selector).first
            if locator.count() == 0:
                continue
            if not locator.is_visible(timeout=500):
                continue
            locator.click(timeout=min(timeout_ms, 3000))
            page.wait_for_timeout(300)
        except Exception:
            continue


def _looks_like_captcha(page) -> bool:
    current_url = (page.url or "").lower()
    if "showcaptcha" in current_url:
        return True
    content = page.content().lower()
    return "captcha" in content and "yandex" in content


def _looks_like_blocked_link(page) -> bool:
    try:
        title = (page.title() or "").lower()
    except Exception:
        title = ""
    if "ссылка заблокирована" in title or "ничего не найдено" in title:
        return True
    try:
        content = page.content().lower()
    except Exception:
        content = ""
    return (
        "ссылка заблокирована" in content
        or "link is blocked" in content
        or "ничего не найдено" in content
        or "nothing found" in content
    )


def _looks_like_download_forbidden(page) -> bool:
    try:
        content = page.content().lower()
    except Exception:
        return False
    return "read_without_download" in content


def _sanitize_download_filename(name: str) -> str:
    return sanitize_download_filename(name)


def _ensure_unique_path(path: Path) -> Path:
    return ensure_unique_path(path)
