from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from ovos_monitor.pipeline.chromium_runtime import ManagedChromiumRuntime
from ovos_monitor.pipeline.storage_paths import normalize_downloaded_path


@dataclass
class YandexBrowserResult:
    success: bool
    saved_paths: list[str]
    error_message: str | None = None
    captcha_detected: bool = False


class YandexSeleniumSession:
    def __init__(
        self,
        *,
        debugger_address: str,
        browser_family: str = "chrome",
        timeout_sec: int = 45,
        browser_binary_path: str | None = None,
        chromedriver_path: str | None = None,
        managed_runtime: ManagedChromiumRuntime | None = None,
    ) -> None:
        self.debugger_address = debugger_address
        self.browser_family = (browser_family or "chrome").strip().lower()
        self.timeout_sec = max(1, timeout_sec)
        self.browser_binary_path = str(browser_binary_path or "").strip() or None
        self.chromedriver_path = str(chromedriver_path or "").strip() or None
        self.managed_runtime = managed_runtime
        self._driver: Any = None
        self._window_handle: str | None = None

    def open(self) -> None:
        try:
            from selenium import webdriver
            from selenium.webdriver.chrome.service import Service as ChromeService
            from selenium.webdriver.edge.service import Service as EdgeService
        except Exception as exc:  # pragma: no cover - environment dependent
            raise RuntimeError(f"Selenium is not available: {exc}") from exc

        options = webdriver.ChromeOptions() if self.browser_family == "chrome" else webdriver.EdgeOptions()
        options.add_experimental_option("debuggerAddress", self.debugger_address)
        if self.browser_binary_path and self.browser_family == "chrome":
            options.binary_location = self.browser_binary_path

        if self.browser_family == "chrome":
            service = ChromeService(executable_path=self.chromedriver_path) if self.chromedriver_path else None
            driver = webdriver.Chrome(options=options, service=service)
        else:
            service = EdgeService(executable_path=self.chromedriver_path) if self.chromedriver_path else None
            driver = webdriver.Edge(options=options, service=service)
        before_handles = set(driver.window_handles)
        driver.switch_to.new_window("tab")
        new_handles = [handle for handle in driver.window_handles if handle not in before_handles]
        if new_handles:
            driver.switch_to.window(new_handles[-1])
            self._window_handle = new_handles[-1]
        else:
            self._window_handle = driver.current_window_handle
        self._driver = driver

    def close(self) -> None:
        if self._driver is None:
            if self.managed_runtime is not None:
                self.managed_runtime.close()
            return
        try:
            if self._window_handle is not None:
                self._driver.switch_to.window(self._window_handle)
                self._driver.close()
        except Exception:
            pass
        try:
            service = getattr(self._driver, "service", None)
            if service is not None:
                service.stop()
        except Exception:
            pass
        if self.managed_runtime is not None:
            self.managed_runtime.close()
        self._driver = None
        self._window_handle = None

    def download_share(self, share_url: str, download_dir: Path) -> YandexBrowserResult:
        if self._driver is None:
            return YandexBrowserResult(success=False, saved_paths=[], error_message="Yandex selenium session is not open")

        driver = self._driver
        download_dir.mkdir(parents=True, exist_ok=True)
        try:
            self._set_download_behavior(download_dir)
            before_files = {path.name for path in download_dir.iterdir() if path.is_file()}
            driver.get(share_url)
            self._wait_for_page_ready()
            if self._looks_like_blocked_link():
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Yandex link is blocked or unavailable: {driver.current_url}",
                    captcha_detected=False,
                )
            if self._looks_like_download_forbidden():
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Yandex link is blocked or unavailable: download is forbidden for {driver.current_url}",
                    captcha_detected=False,
                )
            if self._looks_like_captcha():
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Yandex captcha blocked: {driver.current_url}",
                    captcha_detected=True,
                )

            clicked = self._click_download_control()
            if not clicked:
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Download control not found on page: {driver.current_url}",
                    captcha_detected=False,
                )
            direct_links = self._collect_download_links()
            direct_links = [link for link in direct_links if _looks_like_real_download_link(link)]
            if direct_links:
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Direct download links detected: {' | '.join(direct_links[:5])}",
                    captcha_detected=False,
                )
            saved_paths = self._wait_for_downloads(download_dir, before_files)
            if not saved_paths:
                if self._looks_like_captcha():
                    return YandexBrowserResult(
                        success=False,
                        saved_paths=[],
                        error_message=f"Yandex captcha blocked: {driver.current_url}",
                        captcha_detected=True,
                    )
                return YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message=f"Download did not start: {driver.current_url}",
                    captcha_detected=False,
                )
            return YandexBrowserResult(success=True, saved_paths=saved_paths)
        except Exception as exc:
            return YandexBrowserResult(
                success=False,
                saved_paths=[],
                error_message=f"Yandex selenium download failed: {exc}",
                captcha_detected=self._looks_like_captcha(),
            )

    def _set_download_behavior(self, download_dir: Path) -> None:
        try:
            self._driver.execute_cdp_cmd(
                "Page.setDownloadBehavior",
                {"behavior": "allow", "downloadPath": str(download_dir.resolve())},
            )
        except Exception:
            pass

    def _wait_for_page_ready(self) -> None:
        deadline = time.time() + self.timeout_sec
        while time.time() < deadline:
            try:
                state = self._driver.execute_script("return document.readyState")
            except Exception:
                state = None
            if state == "complete":
                break
            time.sleep(0.25)
        time.sleep(2.0)

    def _looks_like_captcha(self) -> bool:
        try:
            current_url = (self._driver.current_url or "").lower()
        except Exception:
            current_url = ""
        if "showcaptcha" in current_url:
            return True
        try:
            html = (self._driver.page_source or "").lower()
        except Exception:
            html = ""
        return "captcha" in html and "yandex" in html

    def _looks_like_blocked_link(self) -> bool:
        try:
            title = (self._driver.title or "").lower()
        except Exception:
            title = ""
        if "ссылка заблокирована" in title or "ничего не найдено" in title:
            return True
        try:
            html = (self._driver.page_source or "").lower()
        except Exception:
            html = ""
        return (
            "ссылка заблокирована" in html
            or "link is blocked" in html
            or "ничего не найдено" in html
            or "nothing found" in html
        )

    def _looks_like_download_forbidden(self) -> bool:
        try:
            html = (self._driver.page_source or "").lower()
        except Exception:
            return False
        return "read_without_download" in html

    def _click_download_control(self) -> bool:
        from selenium.webdriver.common.by import By

        selectors = [
            (By.XPATH, "//*[contains(text(),'Скачать')]"),
            (By.XPATH, "//*[contains(text(),'Download')]"),
            (By.CSS_SELECTOR, "[aria-label*='Скачать']"),
            (By.CSS_SELECTOR, "[title*='Скачать']"),
            (By.CSS_SELECTOR, "[data-testid*='download']"),
            (By.CSS_SELECTOR, "button[class*='download']"),
            (By.CSS_SELECTOR, "a[class*='download']"),
        ]
        for by, selector in selectors:
            try:
                elements = self._driver.find_elements(by, selector)
            except Exception:
                continue
            if not elements:
                continue
            candidate = next((element for element in elements if self._is_interactive_download_candidate(element)), None)
            if candidate is None:
                continue
            try:
                self._driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", candidate)
                time.sleep(0.5)
            except Exception:
                pass
            try:
                candidate.click()
            except Exception:
                try:
                    self._driver.execute_script("arguments[0].click();", candidate)
                except Exception:
                    continue
            time.sleep(1.5)
            return True
        return False

    def _is_interactive_download_candidate(self, element: Any) -> bool:
        try:
            if not element.is_displayed() or not element.is_enabled():
                return False
        except Exception:
            return False
        try:
            tag_name = (element.tag_name or "").strip().lower()
        except Exception:
            return False
        if tag_name not in {"a", "button", "div", "span"}:
            return False
        try:
            role = (element.get_attribute("role") or "").strip().lower()
            class_name = (element.get_attribute("class") or "").strip().lower()
            text = " ".join(
                filter(
                    None,
                    [
                        element.text,
                        element.get_attribute("aria-label"),
                        element.get_attribute("title"),
                        element.get_attribute("data-testid"),
                    ],
                )
            ).strip().lower()
        except Exception:
            return False
        if "downloadmobileqr" in class_name:
            return False
        if tag_name in {"div", "span"} and role not in {"button", "menuitem", "link"}:
            return False
        return any(token in text or token in class_name for token in ("download", "скач"))

    def _wait_for_downloads(self, download_dir: Path, before_files: set[str]) -> list[str]:
        deadline = time.time() + self.timeout_sec
        while time.time() < deadline:
            current_files = [path for path in download_dir.iterdir() if path.is_file()]
            new_files = [path for path in current_files if path.name not in before_files and not path.name.endswith(".crdownload")]
            if new_files:
                normalized: list[str] = []
                for path in new_files:
                    normalized.append(str(normalize_downloaded_path(path)))
                return normalized
            time.sleep(0.5)
        return []

    def _collect_download_links(self) -> list[str]:
        try:
            links = self._driver.execute_script(
                """
                const urls = new Set();
                const nodes = Array.from(document.querySelectorAll('a[href], [data-href], [data-url], [href]'));
                for (const node of nodes) {
                    for (const attr of ['href', 'data-href', 'data-url']) {
                        const value = node.getAttribute && node.getAttribute(attr);
                        if (!value) continue;
                        if (/download|downloader|zip|public-api|cloud-api|href=|filename=/i.test(value)) {
                            urls.add(value);
                        }
                    }
                }
                return Array.from(urls);
                """
            )
        except Exception:
            return []
        output: list[str] = []
        for item in links or []:
            text = str(item or "").strip()
            if text:
                output.append(text)
        return output


def _looks_like_real_download_link(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    query = parse_qs(parsed.query)
    lower_url = url.lower()
    if host != "downloader.disk.yandex.ru":
        return False
    if "/preview/" not in parsed.path.lower():
        return "download" in lower_url or "filename=" in lower_url
    content_type = " ".join(query.get("content_type", []))
    size = " ".join(query.get("size", []))
    crop = " ".join(query.get("crop", []))
    if "image/jpeg" in content_type.lower():
        return False
    if size in {"40x40", "80x80", "160x160"}:
        return False
    if crop in {"1", "true"}:
        return False
    filename = " ".join(query.get("filename", []))
    if not filename:
        return False
    lower_name = filename.lower()
    return any(lower_name.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".xls", ".xlsx", ".zip", ".rar", ".7z"))
