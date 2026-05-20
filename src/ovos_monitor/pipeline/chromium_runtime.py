from __future__ import annotations

import json
import logging
import socket
import subprocess
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from ovos_monitor.core.config import AppConfig

LOGGER = logging.getLogger(__name__)

DEFAULT_BROWSER_CANDIDATES = (
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    r"C:\Users\Andrey\AppData\Local\Yandex\YandexBrowser\Application\browser.exe",
    r"C:\Program Files\Yandex\YandexBrowser\Application\browser.exe",
    r"C:\Program Files (x86)\Yandex\YandexBrowser\Application\browser.exe",
)


@dataclass
class CdpBrowserInfo:
    browser: str
    major_version: int | None


@dataclass
class ManagedChromiumRuntime:
    cdp_url: str
    debugger_address: str
    browser_family: str
    browser_path: str | None
    chromedriver_path: str | None
    browser_major_version: int | None = None
    chromedriver_major_version: int | None = None
    process: subprocess.Popen[bytes] | None = None
    profile_dir: str | None = None

    def close(self) -> None:
        if self.process is None:
            return
        if self.process.poll() is not None:
            return
        try:
            self.process.terminate()
            self.process.wait(timeout=5)
        except Exception:
            try:
                self.process.kill()
                self.process.wait(timeout=5)
            except Exception:
                pass


def prepare_managed_chromium_runtime(
    cfg: AppConfig,
    *,
    requested_cdp_url: str | None = None,
) -> ManagedChromiumRuntime:
    requested = normalize_cdp_url(requested_cdp_url or cfg.download.yandex_browser_cdp_url)
    configured_driver = str(cfg.download.yandex_chromedriver_path or "").strip() or None

    if requested:
        browser_info = probe_cdp_browser(requested)
        if browser_info is not None:
            driver_path, driver_major = find_matching_chromedriver_path(
                browser_info.major_version,
                configured_path=configured_driver,
            )
            if browser_info.major_version is None or driver_path is not None:
                return ManagedChromiumRuntime(
                    cdp_url=requested,
                    debugger_address=debugger_address_from_cdp_url(requested),
                    browser_family="chrome",
                    browser_path=str(cfg.download.yandex_browser_binary_path or "").strip() or None,
                    chromedriver_path=driver_path,
                    browser_major_version=browser_info.major_version,
                    chromedriver_major_version=driver_major,
                )
            LOGGER.info(
                "Configured Chromium CDP endpoint is incompatible: browser=%s chromedriver_major=%s cdp=%s",
                browser_info.browser,
                driver_major,
                requested,
            )
        elif not cfg.download.yandex_browser_auto_launch:
            raise RuntimeError(f"Configured Chromium CDP endpoint is not reachable: {requested}")

    if not cfg.download.yandex_browser_auto_launch:
        if requested:
            raise RuntimeError(f"Configured Chromium CDP endpoint is unavailable or incompatible: {requested}")
        raise RuntimeError("No Chromium CDP endpoint configured and auto-launch is disabled")

    return launch_compatible_chromium_runtime(cfg, configured_path=configured_driver)


def launch_compatible_chromium_runtime(
    cfg: AppConfig,
    *,
    configured_path: str | None = None,
) -> ManagedChromiumRuntime:
    profile_dir = Path(cfg.download.yandex_browser_autolaunch_profile_dir or cfg.download.yandex_browser_profile_dir)
    profile_dir.mkdir(parents=True, exist_ok=True)

    errors: list[str] = []
    for browser_path in iter_browser_candidates(cfg.download.yandex_browser_binary_path):
        debug_port = find_available_debug_port(cfg.download.yandex_browser_debug_port)
        cdp_url = f"http://127.0.0.1:{debug_port}"
        process = subprocess.Popen(
            [
                browser_path,
                f"--remote-debugging-port={debug_port}",
                f"--user-data-dir={profile_dir.resolve()}",
                "--no-first-run",
                "--no-default-browser-check",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        browser_info = wait_for_cdp_browser(cdp_url, timeout_sec=20)
        if browser_info is None:
            errors.append(f"{browser_path}: CDP endpoint did not become ready")
            ManagedChromiumRuntime(
                cdp_url=cdp_url,
                debugger_address=debugger_address_from_cdp_url(cdp_url),
                browser_family="chrome",
                browser_path=browser_path,
                chromedriver_path=None,
                process=process,
                profile_dir=str(profile_dir),
            ).close()
            continue

        driver_path, driver_major = find_matching_chromedriver_path(
            browser_info.major_version,
            configured_path=configured_path,
        )
        if browser_info.major_version is not None and driver_path is None:
            errors.append(
                f"{browser_path}: no matching chromedriver for browser major {browser_info.major_version}"
            )
            ManagedChromiumRuntime(
                cdp_url=cdp_url,
                debugger_address=debugger_address_from_cdp_url(cdp_url),
                browser_family="chrome",
                browser_path=browser_path,
                chromedriver_path=None,
                process=process,
                profile_dir=str(profile_dir),
            ).close()
            continue

        return ManagedChromiumRuntime(
            cdp_url=cdp_url,
            debugger_address=debugger_address_from_cdp_url(cdp_url),
            browser_family="chrome",
            browser_path=browser_path,
            chromedriver_path=driver_path,
            browser_major_version=browser_info.major_version,
            chromedriver_major_version=driver_major,
            process=process,
            profile_dir=str(profile_dir),
        )

    message = "Unable to launch compatible Chromium runtime"
    if errors:
        message = f"{message}: {' | '.join(errors[:5])}"
    raise RuntimeError(message)


def normalize_cdp_url(value: str | None) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.startswith("http://") or text.startswith("https://"):
        return text.rstrip("/")
    return f"http://{text.rstrip('/')}"


def debugger_address_from_cdp_url(cdp_url: str) -> str:
    parsed = urlparse(cdp_url)
    return parsed.netloc or cdp_url.replace("http://", "").replace("https://", "")


def probe_cdp_browser(cdp_url: str, *, timeout_sec: float = 2.0) -> CdpBrowserInfo | None:
    target = f"{normalize_cdp_url(cdp_url)}/json/version"
    try:
        with urllib.request.urlopen(target, timeout=timeout_sec) as response:
            payload = json.loads(response.read().decode("utf-8", "replace"))
    except Exception:
        return None
    browser = str(payload.get("Browser") or "").strip()
    return CdpBrowserInfo(browser=browser, major_version=parse_browser_major(browser))


def wait_for_cdp_browser(cdp_url: str, *, timeout_sec: int) -> CdpBrowserInfo | None:
    deadline = time.time() + max(1, timeout_sec)
    while time.time() < deadline:
        browser_info = probe_cdp_browser(cdp_url, timeout_sec=2.0)
        if browser_info is not None:
            return browser_info
        time.sleep(0.5)
    return None


def parse_browser_major(browser: str) -> int | None:
    text = str(browser or "").strip()
    if "/" not in text:
        return None
    version = text.split("/", 1)[1]
    head = version.split(".", 1)[0].strip()
    return int(head) if head.isdigit() else None


def find_matching_chromedriver_path(
    browser_major: int | None,
    *,
    configured_path: str | None = None,
    cache_root: Path | None = None,
) -> tuple[str | None, int | None]:
    configured = Path(configured_path) if configured_path else None
    if configured is not None and configured.exists():
        configured_major = parse_version_major(configured.parent.name)
        if configured_major is None:
            configured_major = read_chromedriver_major(configured)
        if browser_major is None or configured_major is None or configured_major == browser_major:
            return str(configured), configured_major

    cache_dir = cache_root or (Path.home() / ".cache" / "selenium" / "chromedriver" / "win64")
    candidates: list[tuple[tuple[int, ...], Path, int | None]] = []
    if cache_dir.exists():
        for version_dir in cache_dir.iterdir():
            driver_path = version_dir / "chromedriver.exe"
            if not driver_path.exists():
                continue
            driver_major = parse_version_major(version_dir.name)
            if browser_major is not None and driver_major != browser_major:
                continue
            candidates.append((parse_version_tuple(version_dir.name), driver_path, driver_major))

    candidates.sort(reverse=True)
    if candidates:
        _, driver_path, driver_major = candidates[0]
        return str(driver_path), driver_major
    return None, None


def read_chromedriver_major(path: Path) -> int | None:
    try:
        result = subprocess.run(
            [str(path), "--version"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except Exception:
        return None
    text = " ".join(part for part in (result.stdout, result.stderr) if part)
    match = next((part for part in text.replace("/", " ").split() if part[:1].isdigit()), "")
    return parse_version_major(match)


def parse_version_major(text: str) -> int | None:
    parts = str(text or "").strip().split(".", 1)
    head = parts[0].strip()
    return int(head) if head.isdigit() else None


def parse_version_tuple(text: str) -> tuple[int, ...]:
    parts: list[int] = []
    for chunk in str(text or "").strip().split("."):
        parts.append(int(chunk) if chunk.isdigit() else -1)
    return tuple(parts)


def iter_browser_candidates(preferred_path: str | None = None) -> list[str]:
    output: list[str] = []
    seen: set[str] = set()
    raw_candidates = [str(preferred_path or "").strip(), *DEFAULT_BROWSER_CANDIDATES]
    for raw_path in raw_candidates:
        if not raw_path:
            continue
        path = str(Path(raw_path))
        if path in seen or not Path(path).exists():
            continue
        output.append(path)
        seen.add(path)
    return output


def find_available_debug_port(start_port: int) -> int:
    base_port = max(1024, int(start_port or 0) or 9333)
    for port in range(base_port, base_port + 20):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.5)
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
        return port
    raise RuntimeError(f"No free Chromium debug port found near {base_port}")
