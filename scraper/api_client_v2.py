"""SmartGridSoft mobile API client — v2 (app v1.0.8).

Reverse-engineered from the vendor's rewritten Android app
(``com.SmartGridSoft.app`` v1.0.8, a Capacitor/Ionic hybrid — the API surface
lives in the bundled Angular JS under ``assets/public/``, not in the dex).

Differences from the v1 client in ``api_client.py``:

* Base moved from ``http://103.105.155.227:86/WebServicesMeterData.svc`` to
  ``https://sgsapi.krutigroup.in/api/v1`` (HTTPS, REST + query params).
* **Auth is now mandatory.** Every data endpoint returns 401 without a JWT.
  Login is ``Auth/CustomerLogin`` with username/password/site_Id; the token
  goes out as ``Authorization: Bearer <token>``.
* 13 ``Bind*`` endpoints collapsed into 4. ``Get_tbl_ResponseBreak_By_Meter_Id``
  alone returns a 192-field row covering balance, live electrical parameters,
  day/month deductions, rates and 11 months of history.
* ``site_Id`` is namespaced differently from the v1 API — the value that
  identified a society on the old host is *not* valid here.

Every response is the same envelope::

    {"status": 200, "message": ..., "timestamp": ..., "generatedId": ...,
     "token": null, "refreshtoken": null, "objResponse": [...] | {...}}

``status`` mirrors the app's enum: 200 Success, 201 Duplicate, 400 Failure,
401 UnAuthorized, 404 NotFound, 500 Exception.

Endpoints are tagged critical or optional, matching the v1 client's contract:
critical failures raise ApiError; optional failures return None after retries
so one flaky endpoint cannot take down the whole scrape.
"""
from __future__ import annotations

import logging
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

BASE_URL = "https://sgsapi.krutigroup.in/api/v1"

# Envelope status codes (mirrors the app's TS enum).
STATUS_SUCCESS = 200
STATUS_UNAUTHORIZED = 401

# Logical endpoint name -> (HTTP path, critical?)
_ENDPOINTS = {
    "ResponseBreak": ("MeterMaster/Get_tbl_ResponseBreak_By_Meter_Id", True),
    "ProfileDaily": ("DataEntry/tbl_ProfileDailyGetBy_Meter_Id", True),
    "Recharge": ("DataEntry/tbl_RechargeGetBy_Meter_Id", False),
    "ForcefulDeduction": ("DataEntry/tbl_ForcefullDeductionGetBy_Meter_Id", False),
}


class ApiError(RuntimeError):
    pass


class AuthError(ApiError):
    """Login or token refresh failed — distinct from a data-endpoint failure so
    callers can tell 'bad credentials' apart from 'vendor had a bad minute'."""


class SmartGridClientV2:
    def __init__(
        self,
        username: str,
        password: str,
        site_id: str | int,
        meter_id: str | int | None = None,
        unit_id: str | int | None = None,
        base_url: str = BASE_URL,
        timeout: tuple[float, float] = (10.0, 30.0),
    ) -> None:
        self.username = username
        self.password = password
        self.site_id = int(site_id)
        # meter_id / unit_id are optional: login returns them, so callers that
        # only hold credentials still work. Explicit values win over the
        # login-supplied ones (useful when one account covers several units).
        self.meter_id = int(meter_id) if meter_id else None
        self.unit_id = int(unit_id) if unit_id else None
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.token: str | None = None
        self.refresh_token: str | None = None

        self.session = requests.Session()
        retry = Retry(
            total=3,
            backoff_factor=0.5,
            status_forcelist=(500, 502, 503, 504),
            # POST included for the login/refresh calls. Both are idempotent
            # in practice — they mint a token, they don't mutate meter state.
            allowed_methods=frozenset({"GET", "POST"}),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.headers.update({"Accept": "application/json"})

    def close(self) -> None:
        self.session.close()

    def __enter__(self) -> SmartGridClientV2:
        self.login()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --- envelope handling -------------------------------------------------

    @staticmethod
    def _unwrap(payload: Any, label: str) -> Any:
        """Validate the standard envelope and return ``objResponse``.

        ``objResponse`` is a list for table endpoints and a bare dict for
        ``CustomerLogin`` — the app handles both, so we do too.
        """
        if not isinstance(payload, dict):
            raise ApiError(f"{label} returned non-dict JSON: {type(payload).__name__}")
        status = payload.get("status")
        if status != STATUS_SUCCESS:
            msg = payload.get("message")
            raise ApiError(f"{label} returned status={status}: {msg!r}")
        return payload.get("objResponse")

    # --- auth --------------------------------------------------------------

    def login(self) -> dict[str, Any]:
        """Authenticate and cache the JWT. Returns the employee record, which
        carries ``site_Id`` / ``unit_Id`` / ``meter_Id`` / ``cluster_Id``."""
        url = f"{self.base_url}/Auth/CustomerLogin"
        body = {
            "userName": self.username,
            "password": self.password,
            "site_Id": self.site_id,
            "deviceType": "APP",
        }
        try:
            resp = self.session.post(url, json=body, timeout=self.timeout)
            resp.raise_for_status()
            payload = resp.json()
        except (requests.RequestException, ValueError) as exc:
            raise AuthError(f"CustomerLogin failed: {exc}") from exc

        try:
            obj = self._unwrap(payload, "CustomerLogin")
        except ApiError as exc:
            raise AuthError(str(exc)) from exc

        token = payload.get("token")
        if not token:
            raise AuthError("CustomerLogin succeeded but returned no token")
        self.token = token
        self.refresh_token = payload.get("refreshtoken")

        employee = obj[0] if isinstance(obj, list) else (obj or {})
        # Only adopt IDs the caller didn't pin explicitly.
        if self.meter_id is None and employee.get("meter_Id"):
            self.meter_id = int(employee["meter_Id"])
        if self.unit_id is None and employee.get("unit_Id"):
            self.unit_id = int(employee["unit_Id"])
        logger.info("Authenticated with SmartGridSoft API (site_id=%s)", self.site_id)
        return employee

    def _refresh(self) -> bool:
        """Exchange the refresh token for a new JWT. Returns False if that is
        not possible, so the caller can fall back to a full re-login."""
        if not self.refresh_token:
            return False
        url = f"{self.base_url}/Auth/RefreshToken"
        try:
            resp = self.session.post(
                url, json={"refreshToken": self.refresh_token}, timeout=self.timeout
            )
            resp.raise_for_status()
            payload = resp.json()
        except (requests.RequestException, ValueError) as exc:
            logger.warning("Token refresh failed, will re-login: %s", exc)
            return False
        if payload.get("status") != STATUS_SUCCESS or not payload.get("token"):
            return False
        self.token = payload["token"]
        if payload.get("refreshtoken"):
            self.refresh_token = payload["refreshtoken"]
        logger.debug("Refreshed access token")
        return True

    def _auth_headers(self) -> dict[str, str]:
        if not self.token:
            self.login()
        return {"Authorization": f"Bearer {self.token}"}

    # --- data --------------------------------------------------------------

    def _get(
        self,
        name: str,
        params: dict[str, Any],
        critical: bool | None = None,
    ) -> Any:
        """GET a data endpoint and return its ``objResponse``.

        Re-authenticates once on 401 (refresh first, full login second) before
        giving up, so a token that expires mid-run doesn't fail the scrape.
        """
        path, default_critical = _ENDPOINTS[name]
        if critical is None:
            critical = default_critical
        url = f"{self.base_url}/{path}"

        try:
            resp = self.session.get(
                url, params=params, headers=self._auth_headers(), timeout=self.timeout
            )
            if resp.status_code == STATUS_UNAUTHORIZED:
                if not self._refresh():
                    self.login()
                resp = self.session.get(
                    url, params=params, headers=self._auth_headers(),
                    timeout=self.timeout,
                )
            resp.raise_for_status()
            return self._unwrap(resp.json(), name)
        except (requests.RequestException, ValueError, ApiError) as exc:
            if critical:
                raise ApiError(f"{name} failed: {exc}") from exc
            logger.warning("optional endpoint %s failed, continuing with None: %s", name, exc)
            return None

    def _require_meter_id(self) -> int:
        if self.meter_id is None:
            self.login()
        if self.meter_id is None:
            raise ApiError("meter_Id unavailable: not supplied and not returned by login")
        return self.meter_id

    def response_break(self) -> list[dict[str, Any]] | None:
        """The 192-field meter snapshot — balance, live electrical parameters,
        day/month deductions, rate card, and 11 months of deduction history."""
        return self._get("ResponseBreak", {"Meter_Id": self._require_meter_id()})

    def profile_daily(self) -> list[dict[str, Any]] | None:
        """Daily log — one row per day (60 days observed). Each row is a
        midnight *opening* snapshot: cumulative meter reads plus the balance
        and the deductions attributed to the preceding day."""
        return self._get("ProfileDaily", {"Meter_Id": self._require_meter_id()})

    def recharges(self) -> list[dict[str, Any]] | None:
        return self._get("Recharge", {"Meter_Id": self._require_meter_id()})

    def forceful_deductions(self) -> list[dict[str, Any]] | None:
        return self._get("ForcefulDeduction", {"Meter_Id": self._require_meter_id()})

    def fetch_all(self) -> dict[str, Any]:
        """Fetch every endpoint the v2 normalizer consumes.

        Critical calls run first so their exceptions propagate before we spend
        time on optionals. Returns a dict keyed by logical endpoint name, with
        None for optional endpoints that failed.
        """
        if not self.token:
            self.login()
        return {
            "ResponseBreak": self.response_break(),
            "ProfileDaily": self.profile_daily(),
            "Recharge": self.recharges(),
            "ForcefulDeduction": self.forceful_deductions(),
        }
