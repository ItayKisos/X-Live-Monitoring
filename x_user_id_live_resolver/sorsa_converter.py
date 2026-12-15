"""Selenium client for Sorsa's browser-based X ID converter."""

from __future__ import annotations

from dataclasses import dataclass

from selenium import webdriver
from selenium.common.exceptions import NoSuchElementException, TimeoutException
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.remote.webdriver import WebDriver
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

from .handles import InvalidHandleError, normalize_handle


class SorsaLookupError(RuntimeError):
    """Base error for converter failures."""


class SorsaLookupTimeoutError(SorsaLookupError):
    """Raised when the converter does not produce a valid result in time."""


class SorsaAccountNotFoundError(SorsaLookupError):
    """Raised when the converter reports that the account does not exist."""


@dataclass(frozen=True, slots=True)
class LookupResult:
    requested_handle: str
    current_handle: str
    user_id: str


class SorsaIdConverter:
    """Resolve X handles by driving the public converter as a human would."""

    PAGE_URL = "https://api.sorsa.io/playground/id-converter"
    INPUT = (By.CSS_SELECTOR, 'input[placeholder="@handle, user ID, or profile URL"]')
    CONVERT_BUTTON = (By.XPATH, '//button[normalize-space(.)="Convert"]')
    COPY_ID_BUTTON = (By.CSS_SELECTOR, 'button[aria-label="Copy user ID"]')
    COPY_USERNAME_BUTTON = (By.CSS_SELECTOR, 'button[aria-label="Copy username"]')
    RESULT_VALUE = (By.CSS_SELECTOR, ".vt-value")
    ERROR_TITLE = (By.CSS_SELECTOR, ".res-status.bad .rs-title")

    def __init__(self, driver: WebDriver, *, timeout_seconds: float = 20.0) -> None:
        self.driver = driver
        self.wait = WebDriverWait(driver, timeout_seconds)

    @classmethod
    def chrome(
        cls,
        *,
        headless: bool = False,
        timeout_seconds: float = 20.0,
    ) -> "SorsaIdConverter":
        options = Options()
        if headless:
            options.add_argument("--headless=new")
        options.add_argument("--window-size=1280,900")
        driver = webdriver.Chrome(options=options)
        return cls(driver, timeout_seconds=timeout_seconds)

    def __enter__(self) -> "SorsaIdConverter":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self.driver.quit()

    def lookup(self, raw_handle: str) -> LookupResult:
        requested_handle = normalize_handle(raw_handle)

        # A clean page guarantees that an unchanged result for two consecutive
        # lookups is still produced by a fresh Convert action.
        self.driver.get(self.PAGE_URL)
        input_element = self.wait.until(EC.visibility_of_element_located(self.INPUT))
        input_element.clear()
        input_element.send_keys(f"@{requested_handle}")

        button = self.wait.until(EC.element_to_be_clickable(self.CONVERT_BUTTON))
        previous_result = self._read_result(requested_handle)
        button.click()

        try:
            return self.wait.until(
                lambda _: self._read_fresh_result(requested_handle, previous_result)
            )
        except TimeoutException as exc:
            raise SorsaLookupTimeoutError(
                f"No valid ID was returned for @{requested_handle}"
            ) from exc

    def _read_fresh_result(
        self,
        requested_handle: str,
        previous_result: LookupResult | None,
    ) -> LookupResult | bool:
        result = self._read_result(requested_handle)
        if result is not None and result != previous_result:
            return result
        try:
            if self.driver.find_element(*self.ERROR_TITLE).text == "No account found":
                raise SorsaAccountNotFoundError(f"Account @{requested_handle} not found")
        except NoSuchElementException:
            pass
        return False

    def _read_result(self, requested_handle: str) -> LookupResult | None:
        try:
            user_id = self._value_beside(self.COPY_ID_BUTTON)
            current_handle = normalize_handle(
                self._value_beside(self.COPY_USERNAME_BUTTON)
            )
        except (InvalidHandleError, NoSuchElementException):
            return None

        if not user_id.isdigit():
            return None
        return LookupResult(
            requested_handle=requested_handle,
            current_handle=current_handle,
            user_id=user_id,
        )

    def _value_beside(self, button_locator: tuple[str, str]) -> str:
        button = self.driver.find_element(*button_locator)
        row = button.find_element(By.XPATH, "..")
        return row.find_element(*self.RESULT_VALUE).text.strip()
