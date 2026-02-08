from __future__ import annotations

from collections.abc import Iterable
import time
from typing import Any
from urllib.parse import urljoin

from bs4 import BeautifulSoup
import requests
from selenium import webdriver
from selenium.common.exceptions import TimeoutException, WebDriverException
from selenium.webdriver import ChromeOptions
from selenium.webdriver.common.by import By
from selenium.webdriver.remote.webdriver import WebDriver, WebElement
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

from common.enums import ParserType


class TemporaryScrapeError(Exception):
    """Transient error that can be retried."""


def _normalize_text(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = " ".join(value.replace("\n", " ").split())
    return cleaned or None


def _drop_empty(data: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in data.items() if value not in (None, "", [], {})}


def _selector_to_by(selector: str) -> tuple[str, str]:
    stripped = selector.strip()
    if stripped.startswith("xpath:"):
        return By.XPATH, stripped.replace("xpath:", "", 1).strip()
    if stripped.startswith("//") or stripped.startswith("(//"):
        return By.XPATH, stripped
    return By.CSS_SELECTOR, stripped


def _find_elements(container: WebDriver | WebElement, selector: str) -> list[WebElement]:
    by, value = _selector_to_by(selector)
    return container.find_elements(by, value)


def _find_first(container: WebDriver | WebElement, selector: str) -> WebElement | None:
    elements = _find_elements(container, selector)
    return elements[0] if elements else None


def _extract_dynamic_text(container: WebDriver | WebElement, selector: str | None) -> str | None:
    if selector:
        node = _find_first(container, selector)
        return _normalize_text(node.text if node else None)
    if isinstance(container, WebElement):
        return _normalize_text(container.text)
    return None


def _extract_dynamic_href(container: WebDriver | WebElement, selector: str | None) -> str | None:
    if selector:
        node = _find_first(container, selector)
    else:
        node = container if isinstance(container, WebElement) else None

    if node is None:
        return None
    if node.tag_name.lower() == "a":
        return _normalize_text(node.get_attribute("href"))
    anchor = _find_first(node, "a")
    if anchor is None:
        return None
    return _normalize_text(anchor.get_attribute("href"))


def _extract_from_dynamic(
    driver: WebDriver,
    url: str,
    selectors: dict[str, Any],
    wait_seconds: int,
    max_items: int,
) -> list[dict[str, Any]]:
    item_selector = selectors.get("items")

    if item_selector:
        by, value = _selector_to_by(item_selector)
        WebDriverWait(driver, max(wait_seconds * 2, 5)).until(EC.presence_of_element_located((by, value)))
        item_nodes = _find_elements(driver, item_selector)
    else:
        item_nodes = []

    items: list[dict[str, Any]] = []
    for node in item_nodes[:max_items]:
        item = _drop_empty(
            {
                "title": _extract_dynamic_text(node, selectors.get("title")),
                "price": _extract_dynamic_text(node, selectors.get("price")),
                "link": _extract_dynamic_href(node, selectors.get("link")),
            }
        )
        if not item:
            raw = _normalize_text(node.text)
            if raw:
                item = {"raw": raw[:300]}
        if item:
            items.append(item)

    if items:
        return items

    body_text = _extract_dynamic_text(driver, "body")
    return [
        _drop_empty(
            {
                "title": _normalize_text(driver.title),
                "raw": body_text[:500] if body_text else None,
                "link": url,
            }
        )
    ]


def scrape_dynamic(
    url: str,
    selectors: dict[str, Any] | None,
    selenium_remote_url: str,
    wait_seconds: int,
    max_items: int,
) -> list[dict[str, Any]]:
    options = ChromeOptions()
    options.add_argument("--headless=new")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--no-sandbox")

    driver: WebDriver | None = None
    try:
        driver = webdriver.Remote(command_executor=selenium_remote_url, options=options)
        driver.set_page_load_timeout(45)
        driver.get(url)
        time.sleep(wait_seconds)
        return _extract_from_dynamic(
            driver=driver,
            url=url,
            selectors=selectors or {},
            wait_seconds=wait_seconds,
            max_items=max_items,
        )
    except (TimeoutException, WebDriverException) as exc:
        raise TemporaryScrapeError(str(exc)) from exc
    finally:
        if driver is not None:
            driver.quit()


def _text_from_bs4(node: Any) -> str | None:
    if node is None:
        return None
    return _normalize_text(node.get_text(" ", strip=True))


def _extract_from_static(
    url: str,
    soup: BeautifulSoup,
    selectors: dict[str, Any],
    max_items: int,
) -> list[dict[str, Any]]:
    items_selector = selectors.get("items")
    nodes: Iterable[Any]

    if items_selector:
        if str(items_selector).strip().startswith("xpath:"):
            nodes = []
        else:
            nodes = soup.select(str(items_selector))
    else:
        nodes = []

    items: list[dict[str, Any]] = []
    for node in list(nodes)[:max_items]:
        title_selector = selectors.get("title")
        price_selector = selectors.get("price")
        link_selector = selectors.get("link")

        title_node = node.select_one(title_selector) if title_selector else None
        price_node = node.select_one(price_selector) if price_selector else None
        link_node = node.select_one(link_selector) if link_selector else node.find("a")

        link_value = None
        if link_node is not None:
            href = link_node.get("href")
            if href:
                link_value = urljoin(url, href)

        item = _drop_empty(
            {
                "title": _text_from_bs4(title_node) or _text_from_bs4(node),
                "price": _text_from_bs4(price_node),
                "link": link_value,
            }
        )
        if item:
            items.append(item)

    if items:
        return items

    title = _normalize_text(soup.title.get_text(strip=True) if soup.title else None)
    body_text = _normalize_text(soup.get_text(" ", strip=True))
    return [
        _drop_empty(
            {
                "title": title,
                "raw": body_text[:500] if body_text else None,
                "link": url,
            }
        )
    ]


def scrape_static(
    url: str,
    selectors: dict[str, Any] | None,
    max_items: int,
) -> list[dict[str, Any]]:
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
    except requests.RequestException as exc:
        raise TemporaryScrapeError(str(exc)) from exc

    soup = BeautifulSoup(response.text, "html.parser")
    return _extract_from_static(url=url, soup=soup, selectors=selectors or {}, max_items=max_items)


def scrape_page(
    parser_type: ParserType,
    url: str,
    selectors: dict[str, Any] | None,
    selenium_remote_url: str,
    wait_seconds: int,
    max_items: int,
) -> list[dict[str, Any]]:
    if parser_type == ParserType.DYNAMIC:
        return scrape_dynamic(
            url=url,
            selectors=selectors,
            selenium_remote_url=selenium_remote_url,
            wait_seconds=wait_seconds,
            max_items=max_items,
        )
    return scrape_static(url=url, selectors=selectors, max_items=max_items)
