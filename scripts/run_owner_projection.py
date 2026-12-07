"""Copy owner / taxpayer name + mailing address from core.parcels.raw_data
into core.owners for counties whose parcel loader never wrote owners.

ADDED 2026-12-07 (Task 291). The postcard candidate list for 2026-12-07 had
21 metro deals; 11 of them -- including the four biggest (2500 Auburn Dr
$713K spread, 9665 Glacial Valley $614K, 8785 Ridge Ponds $392K, 1251
MacArthur $365K) -- had NO owner in core.owners, so they could not be
mailed. Task 289/290 showed why: the county parcel loaders already fetch the
owner fields and keep them in core.parcels.raw_data, but never project them
into core.owners (Hennepin and Ramsey do; these four never did):

    county      name field(s)                         mailing lines
    dakota      FULLNAME_PUBLIC (+ JOINT_OWNER_PUBLIC) OWN_ADD_L1, _L2, _L3
    washington  OWNER_NAME                            OWN_ADD_L1, _L2, _L3
    carver      tax_name    (MNGAC taxpayer)          tax_add_l1, tax_add_l2
    scott       tax_name    (MNGAC taxpayer)          tax_add_l1, tax_add_l2

Carver/Scott carry the TAXPAYER -- the person the county mails the tax bill
to -- which is the right recipient for an owner postcard.

So this is a projection, not a scraper: it reads core.parcels (keyset-paged,
only the needed JSON fields, never whole raw_data), builds one owner row per
parcel and upserts into core.owners on (county_code, parcel_id, source) --
the same key hennepin_parcels / ramsey_parcels / mngac_parcels use. Source
is '<county>_owner_projection' so these rows never overwrite a county
loader's own owner rows, and a re-run is idempotent.

Rows are written only when a name exists. Synthetic placeholder parcels
('<COUNTY>-FC-...') are skipped -- they carry no owner.

Usage:
    python -m scripts.run_owner_projection [counties] [dry_run] [max_rows]

      counties  comma list, default 'washington,dakota,carver,scott'
      dry_run   '1' = read + build + print samples, write NOTHING (default '0')
      max_rows  cap per county for a quick check (blank = all)

Exits 0 when every county succeeded, 1 otherwise.
"""

from __future__ import annotations

import re
import sys
import time
import traceback
from datetime import datetime, timezone
from typing import Any, Optional

from src.db.supabase_client import core_table
from src.utils.owner_classifier import classify_owner

_TAG = "[owner-projection]"
_PAGE = 1000
_BATCH = 500
_DEFAULT_COUNTIES = ["washington", "dakota", "carver", "scott"]

# Per county: which raw_data keys hold the owner and the mailing lines.
# `name` keys are joined with ' & ' (primary + joint owner). `lines` are the
# mailing lines in order; the city/state/zip line is found by pattern, not
# by position, because Dakota/Washington leave L2 blank and use L3.
_COUNTY_FIELDS: dict[str, dict[str, list[str]]] = {
    "dakota": {
        "name": ["FULLNAME_PUBLIC", "JOINT_OWNER_PUBLIC"],
        "lines": ["OWN_ADD_L1", "OWN_ADD_L2", "OWN_ADD_L3"],
        "homestead": ["HOMESTEAD"],
    },
    "washington": {
        "name": ["OWNER_NAME"],
        "lines": ["OWN_ADD_L1", "OWN_ADD_L2", "OWN_ADD_L3"],
        "homestead": ["HOMESTEAD"],
    },
    "carver": {
        "name": ["tax_name"],
        "lines": ["tax_add_l1", "tax_add_l2"],
        "homestead": ["homestead"],
    },
    "scott": {
        "name": ["tax_name"],
        "lines": ["tax_add_l1", "tax_add_l2"],
        "homestead": ["homestead"],
    },
}

_PLACEHOLDERS = {"N/A", "NO VALUE", "NONE", "UNKNOWN", "NULL", "-"}

# 'Victoria, MN 55386' / 'STILLWATER MN  55082' / 'OAKDALE MN 55128-3514'
# -- comma optional (Washington/Dakota omit it), ZIP+4 optional.
_CITY_STATE_ZIP = re.compile(
    r"^(?P<city>.+?),?\s+(?P<state>[A-Za-z]{2})\.?\s+(?P<zip>\d{5})(?:-?\d{4})?$"
)


def _clean(value: Any) -> Optional[str]:
    if value is None:
        return None
    s = " ".join(str(value).split())
    if not s or s.upper() in _PLACEHOLDERS:
        return None
    return s


def _parse_csz(line: Optional[str]) -> tuple[Optional[str], Optional[str], Optional[str]]:
    if not line:
        return None, None, None
    m = _CITY_STATE_ZIP.match(line)
    if not m:
        return None, None, None
    return m.group("city").strip().title(), m.group("state").upper(), m.group("zip")


def _absentee_from_homestead(value: Optional[str]) -> Optional[bool]:
    """Assessor's own owner-occupancy flag. Same reading as mngac_parcels:
    'N…' / 'NON HOMESTEAD' = not owner-occupied; 'Y'/'H'/'F'/'P'/'…HOMESTEAD'
    = owner-occupied. Blank = honest None (never guess from strings)."""
    if not value:
        return None
    up = value.upper()
    if up.startswith("N"):
        return True
    if up.startswith(("Y", "H", "F", "P")) or "HOMESTEAD" in up:
        return False
    return None


def build_owner_row(county: str, parcel_id: str, raw: dict[str, Any],
                    now_iso: str) -> Optional[dict[str, Any]]:
    f = _COUNTY_FIELDS[county]
    names = [n for n in (_clean(raw.get(k)) for k in f["name"]) if n]
    # Drop a joint name identical to the primary.
    uniq: list[str] = []
    for n in names:
        if n.upper() not in (u.upper() for u in uniq):
            uniq.append(n)
    if not uniq:
        return None
    owner_name = " & ".join(uniq).upper()

    lines = [_clean(raw.get(k)) for k in f["lines"]]
    lines = [ln for ln in lines if ln]
    city = state = zip5 = None
    street_parts: list[str] = []
    for ln in lines:
        c, s, z = _parse_csz(ln)
        if s and z and city is None:
            city, state, zip5 = c, s, z
        else:
            street_parts.append(ln)
    mailing_address = " ".join(street_parts) or None

    homestead = None
    for k in f["homestead"]:
        homestead = homestead or _clean(raw.get(k))

    return {
        "parcel_id": parcel_id,
        "county_code": county,
        "owner_name": owner_name,
        "owner_type": classify_owner(owner_name),
        "mailing_address": mailing_address,
        "mailing_city": city,
        "mailing_state": state,
        "mailing_zip": zip5,
        "is_absentee": _absentee_from_homestead(homestead),
        "is_out_of_state": (state != "MN") if state else None,
        "is_current": True,
        "source": f"{county}_owner_projection",
        "observed_at": now_iso,
    }


def _select_clause(county: str) -> str:
    f = _COUNTY_FIELDS[county]
    keys: list[str] = []
    for group in ("name", "lines", "homestead"):
        for k in f[group]:
            if k not in keys:
                keys.append(k)
    # PostgREST JSON-path select: only these keys travel, never whole raw_data.
    return "parcel_id," + ",".join(f"{k}:raw_data->>{k}" for k in keys)


def _fetch_page(county: str, after: Optional[str]) -> list[dict[str, Any]]:
    q = (core_table("parcels")
         .select(_select_clause(county))
         .eq("county_code", county)
         .order("parcel_id")
         .limit(_PAGE))
    if after is not None:
        q = q.gt("parcel_id", after)
    for attempt in range(4):
        try:
            return q.execute().data or []
        except Exception as e:  # transient PostgREST / network
            if attempt == 3:
                raise
            print(f"{_TAG} page fetch retry {attempt + 1}: {type(e).__name__}: {e}", flush=True)
            time.sleep(2 * (attempt + 1))
    return []


def _upsert(batch: list[dict[str, Any]]) -> tuple[int, int]:
    try:
        core_table("owners").upsert(
            batch, on_conflict="county_code,parcel_id,source"
        ).execute()
        return len(batch), 0
    except Exception as e:
        print(f"{_TAG} batch upsert failed ({len(batch)} rows): "
              f"{type(e).__name__}: {str(e)[:300]} -- retrying in chunks of 50", flush=True)
        ok = bad = 0
        for i in range(0, len(batch), 50):
            chunk = batch[i:i + 50]
            try:
                core_table("owners").upsert(
                    chunk, on_conflict="county_code,parcel_id,source"
                ).execute()
                ok += len(chunk)
            except Exception as e2:
                bad += len(chunk)
                print(f"{_TAG} chunk failed: {type(e2).__name__}: {str(e2)[:300]}", flush=True)
        return ok, bad


def run_county(county: str, dry_run: bool, max_rows: Optional[int]) -> dict[str, int]:
    now_iso = datetime.now(timezone.utc).isoformat()
    stats = {"read": 0, "stub_skipped": 0, "no_owner": 0, "built": 0,
             "no_mailing_zip": 0, "written": 0, "failed": 0}
    after: Optional[str] = None
    pending: list[dict[str, Any]] = []
    samples: list[dict[str, Any]] = []

    while True:
        page = _fetch_page(county, after)
        if not page:
            break
        after = page[-1]["parcel_id"]
        for r in page:
            stats["read"] += 1
            pid = r.get("parcel_id")
            if not pid or "-FC-" in pid:
                stats["stub_skipped"] += 1
                continue
            row = build_owner_row(county, pid, r, now_iso)
            if row is None:
                stats["no_owner"] += 1
                continue
            stats["built"] += 1
            if not row["mailing_zip"]:
                stats["no_mailing_zip"] += 1
            if len(samples) < 5 and row["owner_type"] == "individual" and row["mailing_zip"]:
                samples.append(row)
            if not dry_run:
                pending.append(row)
                if len(pending) >= _BATCH:
                    ok, bad = _upsert(pending)
                    stats["written"] += ok
                    stats["failed"] += bad
                    pending = []
            if max_rows and stats["built"] >= max_rows:
                break
        if max_rows and stats["built"] >= max_rows:
            break
        if stats["read"] % 20000 < _PAGE:
            print(f"{_TAG} {county}: read {stats['read']:,} built {stats['built']:,} "
                  f"written {stats['written']:,}", flush=True)

    if pending and not dry_run:
        ok, bad = _upsert(pending)
        stats["written"] += ok
        stats["failed"] += bad

    print(f"{_TAG} {county} samples:", flush=True)
    for s in samples:
        print(f"    {s['parcel_id']} | {s['owner_name']} | {s['mailing_address']} | "
              f"{s['mailing_city']} {s['mailing_state']} {s['mailing_zip']} | "
              f"absentee={s['is_absentee']}", flush=True)
    return stats


def main() -> int:
    counties = _DEFAULT_COUNTIES
    if len(sys.argv) > 1 and sys.argv[1].strip():
        counties = [c.strip().lower() for c in sys.argv[1].split(",") if c.strip()]
    dry_run = len(sys.argv) > 2 and sys.argv[2].strip() == "1"
    max_rows: Optional[int] = None
    if len(sys.argv) > 3:
        try:
            n = int(sys.argv[3])
            max_rows = n if n > 0 else None
        except (TypeError, ValueError):
            max_rows = None

    unknown = [c for c in counties if c not in _COUNTY_FIELDS]
    if unknown:
        print(f"{_TAG} unknown county: {unknown}; known: {list(_COUNTY_FIELDS)}", flush=True)
        return 1

    print(f"{_TAG} counties={counties} dry_run={dry_run} max_rows={max_rows}", flush=True)
    failed = False
    for county in counties:
        t0 = time.time()
        try:
            st = run_county(county, dry_run, max_rows)
            print(f"{_TAG} {county} DONE in {time.time() - t0:.0f}s: {st}", flush=True)
            if st["failed"]:
                failed = True
            if not dry_run and st["built"] and st["written"] == 0:
                failed = True
        except Exception as e:
            failed = True
            print(f"{_TAG} {county} FAILED: {type(e).__name__}: {e}", flush=True)
            traceback.print_exc()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
