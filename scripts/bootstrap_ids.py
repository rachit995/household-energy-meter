"""Resolve SmartGridSoft v2 configuration for GitHub-secret setup.

The v2 API (``https://sgsapi.krutigroup.in``, app v1.0.8) authenticates with
username/password + ``site_Id``. Unlike the retired v1 API, tower/flat lookup
is gone: once you log in, the response carries ``unit_Id`` and ``meter_Id``
directly, so the only thing that needs looking up is the site.

``site_Id`` numbering is specific to the v2 host — a value that worked against
the old ``103.105.155.227:86`` server will not authenticate here.

Usage:
    # Resolve site_Id only (no credentials needed — this endpoint is public):
    uv run python scripts/bootstrap_ids.py --society "<your society>"

    # Also log in and print unit_Id / meter_Id (reads SMARTGRID_USERNAME and
    # SMARTGRID_PASSWORD from the environment):
    uv run python scripts/bootstrap_ids.py --society "<your society>" --login

    # List every site the vendor serves:
    uv run python scripts/bootstrap_ids.py --list
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

BASE_URL = "https://sgsapi.krutigroup.in/api/v1"
TIMEOUT = 30


def _request(path: str, payload: dict | None = None) -> dict:
    url = f"{BASE_URL}/{path}"
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        sys.exit(f"{path} failed: HTTP {exc.code} {exc.reason}")
    except urllib.error.URLError as exc:
        sys.exit(f"Network error contacting {BASE_URL}: {exc.reason}")


def _unwrap(payload: dict, label: str):
    if payload.get("status") != 200:
        sys.exit(f"{label} returned status={payload.get('status')}: {payload.get('message')!r}")
    return payload.get("objResponse")


def fetch_sites() -> list[dict]:
    """The site list is served without auth — the app needs it to populate the
    login screen's site picker before any token exists."""
    sites = _unwrap(
        _request("AdminPortal/tbl_SiteDetailsGetAll?IsActive=1"), "tbl_SiteDetailsGetAll"
    )
    if not sites:
        sys.exit("Site list came back empty — vendor server may be down.")
    return sites


def _print_sites(sites: list[dict], stream=sys.stdout) -> None:
    for s in sorted(sites, key=lambda x: x.get("site_Id") or 0):
        print(f"  {s.get('site_Id'):>4}  {s.get('siteName')}", file=stream)


def resolve_site_id(fragment: str) -> tuple[int, str]:
    sites = fetch_sites()
    needle = fragment.lower().strip()
    matches = [s for s in sites if needle in (s.get("siteName") or "").lower()]
    if not matches:
        print(f"No site matched '{fragment}'. Available:", file=sys.stderr)
        _print_sites(sites, sys.stderr)
        sys.exit(1)
    if len(matches) > 1:
        print(f"Multiple sites matched '{fragment}':", file=sys.stderr)
        _print_sites(matches, sys.stderr)
        sys.exit("Refine --society with a more specific substring.")
    site = matches[0]
    return site["site_Id"], site["siteName"]


def resolve_unit_meter(site_id: int, username: str, password: str) -> dict:
    payload = _request(
        "Auth/CustomerLogin",
        {"userName": username, "password": password, "site_Id": site_id, "deviceType": "APP"},
    )
    obj = _unwrap(payload, "CustomerLogin")
    employee = obj[0] if isinstance(obj, list) else (obj or {})
    if not employee:
        sys.exit("Login succeeded but returned no unit/meter record.")
    return employee


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--society", help="Case-insensitive substring of the site name.")
    ap.add_argument("--list", action="store_true", help="List every available site and exit.")
    ap.add_argument(
        "--login",
        action="store_true",
        help="Also log in to resolve unit_Id / meter_Id. Reads SMARTGRID_USERNAME "
             "and SMARTGRID_PASSWORD from the environment.",
    )
    args = ap.parse_args()

    if args.list:
        _print_sites(fetch_sites())
        return

    if not args.society:
        ap.error("one of --society or --list is required")

    site_id, site_name = resolve_site_id(args.society)
    print(f"# Site: {site_name}")
    print()
    print("# Add as GitHub secrets (repo is public — never use Variables):")
    print(f"SMARTGRID_SITE_ID={site_id}")

    if not args.login:
        print("SMARTGRID_USERNAME=<your app username>")
        print("SMARTGRID_PASSWORD=<your app password>")
        print()
        print("# Re-run with --login to also resolve unit_Id / meter_Id.")
        return

    username = os.getenv("SMARTGRID_USERNAME", "")
    password = os.getenv("SMARTGRID_PASSWORD", "")
    if not (username and password):
        sys.exit("--login needs SMARTGRID_USERNAME and SMARTGRID_PASSWORD in the environment.")

    employee = resolve_unit_meter(site_id, username, password)
    print(f"SMARTGRID_UNIT_ID={employee.get('unit_Id')}")
    print(f"SMARTGRID_METER_ID={employee.get('meter_Id')}")
    print()
    print("# UNIT_ID / METER_ID are optional — the scraper reads them from the")
    print("# login response when they are not set.")


if __name__ == "__main__":
    main()
