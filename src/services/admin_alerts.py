"""
Instant seller alerts to Govire staff.

ADDED 2026-12-06 (Task 277). Three owners signed up between 2026-10-01 and
2026-10-12 -- one listed 8115 109th Pl N, Champlin, a top-25 deal with a
$250K spread -- and nobody at Govire knew for two months. Everything owners
do on /connect was emailed to the OWNER (magic link, listing confirmation)
and to nobody else.

So every owner action that matters to a buyer now emails staff within
seconds:

  * notify_raise_hand   -- an owner listed a property we track
  * notify_self_report  -- an owner told us about a property we do not hold
  * notify_new_owner    -- an owner verified their email for the first time
                           (signed up; may not have listed anything yet --
                           both 2026-10-12 sign-ups stalled at exactly this
                           point, and a same-day call is how they get rescued)

Recipient: settings.alert_email_to (Railway env ALERT_EMAIL_TO), falling back
to emshomi@gmail.com so the alert works before the variable is set.

Every function here NEVER raises. They run as FastAPI background tasks after
the owner's action has committed and the response has gone out, so nothing
here can slow down or break what the owner sees.

The email carries the owner's contact details. It goes to staff only --
never to an investor. Investors reach an owner through the Marketplace,
on the owner's terms.
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
from typing import Any, Optional

from src.config import settings
from src.services.email import resend_send
from src.utils.logger import logger


_FALLBACK_TO = "emshomi@gmail.com"

# Investor rule of thumb used in the weekly report conversations: total cost
# should stay under 70% of value. "Room" = 70% of value minus the payoff --
# what is left to pay the owner, repairs and any other liens.
_ROOM_SHARE = 0.70

# An upsert returns the same id for an edit as for a new row. A row created
# within this many seconds of now is treated as new; older means the owner
# edited an existing listing/report.
_NEW_WINDOW_SECONDS = 180

_METRO = {"anoka", "carver", "dakota", "hennepin", "ramsey", "scott", "washington"}

_NEEDS = {
    "best_price": "Best price",
    "speed": "Speed - wants to close fast",
    "stay_in_home": "Stay in the home (leaseback / buyback)",
    "certainty": "Certainty of closing",
}


def _recipient() -> str:
    return (getattr(settings, "alert_email_to", None)
            or os.environ.get("ALERT_EMAIL_TO")
            or _FALLBACK_TO).strip()


def _base_url() -> str:
    return str(getattr(settings, "frontend_origin", None)
               or "https://www.govire.com").rstrip("/")


def _num(v: Any) -> Optional[float]:
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _money(v: Any) -> str:
    n = _num(v)
    return "-" if n is None else f"${n:,.0f}"


def _short(v: Optional[float]) -> str:
    if v is None:
        return "-"
    return f"${v / 1000:,.0f}K" if abs(v) < 1_000_000 else f"${v / 1_000_000:,.2f}M"


def _yn(v: Any) -> str:
    return "-" if v is None else ("yes" if v else "no")


def _is_new(created_at: Any) -> bool:
    if not isinstance(created_at, datetime):
        return True
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - created_at).total_seconds() <= _NEW_WINDOW_SECONDS


def _pg():
    # Imported lazily: connect_auth imports this package's email module, and
    # a module-level import here would make the two import each other.
    from src.routes.connect_auth import pg
    return pg()


# ---------------------------------------------------------------------------
# Lookups (sync, run in a thread)
# ---------------------------------------------------------------------------

def _load_owner(cur: Any, owner_id: str) -> dict[str, Any]:
    cur.execute(
        """
        SELECT email, phone, display_name, created_at,
               (SELECT count(*) FROM marketplace.listings l
                 WHERE l.user_id = o.id) AS listings,
               (SELECT count(*) FROM marketplace.self_reported s
                 WHERE s.user_id = o.id) AS self_reports
          FROM marketplace.owners o
         WHERE o.id = %s
        """,
        (owner_id,),
    )
    return dict(cur.fetchone() or {})


def _load_deal(cur: Any, parcel_id: str, county: str) -> dict[str, Any]:
    """The property's live distress picture: newest sheriff sale first,
    else the newest signal of any kind, plus every signal type on file."""
    cur.execute(
        """
        SELECT s.id, s.event_type, s.event_date, s.event_value,
               s.emv_total, s.emv_year, s.redemption_days_left,
               CASE WHEN s.raw_data->>'finalBidAmount' ~ '^[0-9]+(\\.[0-9]+)?$'
                    THEN (s.raw_data->>'finalBidAmount')::numeric END AS final_bid
          FROM signals.distress_with_parcel s
         WHERE s.eff_parcel_id = %s
           AND s.county_slug = %s
         ORDER BY (s.event_type = 'sheriff_sale') DESC, s.event_date DESC NULLS LAST
         LIMIT 1
        """,
        (parcel_id, county),
    )
    deal = dict(cur.fetchone() or {})
    cur.execute(
        """
        SELECT array_agg(DISTINCT s.event_type) AS types
          FROM signals.distress_with_parcel s
         WHERE s.eff_parcel_id = %s
           AND s.county_slug = %s
        """,
        (parcel_id, county),
    )
    deal["types"] = (cur.fetchone() or {}).get("types") or []
    return deal


def _load_listing(listing_id: str, county: str) -> Optional[dict[str, Any]]:
    with _pg() as cur:
        cur.execute(
            """
            SELECT l.id, l.parcel_id, l.user_id, l.created_at, l.status,
                   COALESCE(l.county_code, %s) AS county,
                   l.occupancy, l.condition, l.primary_need,
                   l.leaseback_interest, l.buyback_interest, l.viewing_access,
                   l.earliest_close_date, l.preferred_close_date,
                   l.contact_preference, l.contact_restrictions,
                   l.ownership_verified, l.ownership_check_basis,
                   l.owner_name_submitted, l.assessed_value_at_listing,
                   p.address, p.city
              FROM marketplace.listings l
              LEFT JOIN core.parcels p
                     ON p.parcel_id = l.parcel_id
                    AND p.county_code = COALESCE(l.county_code, %s)
             WHERE l.id = %s
            """,
            (county, county, listing_id),
        )
        row = cur.fetchone()
        if not row:
            return None
        out = dict(row)
        out["owner"] = _load_owner(cur, str(out["user_id"])) if out.get("user_id") else {}
        try:
            out["deal"] = _load_deal(cur, out["parcel_id"], out["county"])
        except Exception as e:  # the alert still goes out without deal numbers
            logger.warning("admin alert: deal lookup failed",
                           error_type=type(e).__name__, error=str(e)[:300])
            out["deal"] = {}
        return out


def _load_self_report(report_id: str) -> Optional[dict[str, Any]]:
    with _pg() as cur:
        cur.execute(
            "SELECT * FROM marketplace.self_reported WHERE id = %s",
            (report_id,),
        )
        row = cur.fetchone()
        if not row:
            return None
        out = dict(row)
        out["owner"] = _load_owner(cur, str(out["user_id"])) if out.get("user_id") else {}
        return out


def _load_new_owner(owner_id: str) -> Optional[dict[str, Any]]:
    with _pg() as cur:
        o = _load_owner(cur, owner_id)
        return o or None


# ---------------------------------------------------------------------------
# Email bodies
# ---------------------------------------------------------------------------

def _contact_block(owner: dict[str, Any], typed_name: Optional[str]) -> list[str]:
    return [
        "OWNER (staff only - never forward to an investor)",
        f"  Name:   {typed_name or owner.get('display_name') or '-'}",
        f"  Email:  {owner.get('email') or '-'}",
        f"  Phone:  {owner.get('phone') or '-'}",
    ]


def _raise_hand_email(x: dict[str, Any]) -> tuple[str, str]:
    deal = x.get("deal") or {}
    owner = x.get("owner") or {}
    county = (x.get("county") or "").lower()

    value = _num(deal.get("emv_total")) or _num(x.get("assessed_value_at_listing"))
    pays = _num(deal.get("final_bid")) if county == "hennepin" else None
    pays = pays if pays is not None else _num(deal.get("event_value"))
    spread = (value - pays) if (value is not None and pays is not None) else None
    room = (_ROOM_SHARE * value - pays) if (value is not None and pays is not None) else None
    pct = (100.0 * pays / value) if (value and pays is not None) else None
    days = deal.get("redemption_days_left")
    is_sale = deal.get("event_type") == "sheriff_sale"

    addr = x.get("address") or f"parcel {x.get('parcel_id')}"
    place = f"{addr}, {x.get('city') or '-'} ({county.title() or '?'})"
    new = _is_new(x.get("created_at"))

    head = "SELLER RAISED HAND" if new else "Seller UPDATED listing"
    bits = [place]
    if spread is not None:
        bits.append(f"{_short(spread)} spread")
    if is_sale and days is not None:
        bits.append(f"{days} days left")
    subject = f"[Govire] {head}: " + " | ".join(bits)

    lines = [
        f"{head} - {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC",
        "",
        f"PROPERTY  {place}",
        f"  Metro (7-county):   {'yes' if county in _METRO else 'no'}",
        f"  Value:              {_money(value)}"
        + (f" ({deal.get('emv_year')} assessment)" if deal.get("emv_year") else ""),
    ]
    if deal:
        lines += [
            f"  Buyer pays:         {_money(pays)}"
            + (f" ({pct:.1f}% of value)" if pct is not None else ""),
            f"  Spread:             {_money(spread)}",
            f"  Room (70% rule):    {_money(room)}  <- owner + repairs + other liens must fit here",
            f"  Signal:             {deal.get('event_type') or '-'} on {deal.get('event_date') or '-'}",
            f"  Days left:          {days if (is_sale and days is not None) else '-'}",
            f"  All signals:        {', '.join(deal.get('types') or []) or '-'}",
        ]
        if pct is not None and pct < 10:
            lines.append("  CHECK: buyer pays under 10% of value - likely an association lien; "
                         "the mortgage may still be behind it.")
        if is_sale and days is not None and days < 21:
            lines.append("  URGENT: under 21 days left in the redemption window.")
    else:
        lines.append("  No distress signal found for this parcel.")

    lines += [
        "",
        "WHAT THE OWNER SAID",
        f"  Wants:              {_NEEDS.get(x.get('primary_need') or '', x.get('primary_need') or '-')}",
        f"  Occupancy:          {x.get('occupancy') or '-'}",
        f"  Condition:          {x.get('condition') or '-'}",
        f"  Viewing access:     {x.get('viewing_access') or '-'}",
        f"  Leaseback / buyback: {_yn(x.get('leaseback_interest'))} / {_yn(x.get('buyback_interest'))}",
        f"  Close between:      {x.get('earliest_close_date') or '-'} and {x.get('preferred_close_date') or '-'}",
        f"  Contact preference: {x.get('contact_preference') or '-'}",
        f"  Restrictions:       {x.get('contact_restrictions') or '-'}",
        f"  Ownership:          {x.get('ownership_verified') or '-'}"
        + (f" ({x.get('ownership_check_basis')})" if x.get("ownership_check_basis") else ""),
        "",
        *_contact_block(owner, x.get("owner_name_submitted")),
        "",
    ]
    if deal.get("id"):
        lines.append(f"Property page: {_base_url()}/property/{deal['id']}")
    lines.append(f"Listing id: {x.get('id')}   Parcel: {county}:{x.get('parcel_id')}")
    return subject, "\n".join(lines)


def _self_report_email(x: dict[str, Any]) -> tuple[str, str]:
    owner = x.get("owner") or {}
    new = _is_new(x.get("created_at"))
    head = "SELLER SELF-REPORTED a property" if new else "Seller UPDATED self-report"
    place = f"{x.get('address') or '-'}, {x.get('city') or '-'} ({(x.get('county') or '?').title()})"
    subject = f"[Govire] {head}: {place}"
    lines = [
        f"{head} - {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC",
        "Not in our data yet. Everything below is AS STATED by the owner and",
        "needs review (review_status = pending) before any buyer sees it.",
        "",
        f"PROPERTY  {place}",
        f"  Situation:          {x.get('situation') or '-'}",
        f"  Amount owed:        {_money(x.get('amount_owed'))}",
        f"  Value they stated:  {_money(x.get('assessed_value_stated'))}",
        f"  Sale/event date:    {x.get('event_date') or '-'}",
        f"  Tax years behind:   {x.get('tax_years_delinquent') or '-'}",
        "",
        "WHAT THE OWNER SAID",
        f"  Wants:              {_NEEDS.get(x.get('primary_need') or '', x.get('primary_need') or '-')}",
        f"  Occupancy:          {x.get('occupancy') or '-'}",
        f"  Condition:          {x.get('condition') or '-'}",
        f"  Viewing access:     {x.get('viewing_access') or '-'}",
        f"  Close between:      {x.get('earliest_close_date') or '-'} and {x.get('preferred_close_date') or '-'}",
        f"  Contact preference: {x.get('contact_preference') or '-'}",
        "",
        *_contact_block(owner, x.get("owner_name")),
        "",
        f"Self-report id: {x.get('id')}",
    ]
    return subject, "\n".join(lines)


def _new_owner_email(o: dict[str, Any]) -> tuple[str, str]:
    who = o.get("email") or o.get("phone") or "unknown contact"
    subject = f"[Govire] New owner signed up: {who}"
    lines = [
        f"New owner verified their email - {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC",
        "",
        "They are signed in but have NOT listed a property yet. Owners who",
        "stall here are worth a same-day call or email - two did in October",
        "and were never heard from again.",
        "",
        *_contact_block(o, None),
        f"  Listings so far:     {o.get('listings') or 0}",
        f"  Self-reports so far: {o.get('self_reports') or 0}",
        "",
        "You will get a separate alert the moment they list a property.",
    ]
    return subject, "\n".join(lines)


# ---------------------------------------------------------------------------
# Public entry points - FastAPI background tasks. NEVER raise.
# ---------------------------------------------------------------------------

async def _send(subject: str, body: str, context: str) -> bool:
    print(f"[admin-alert] {context}: {subject}", flush=True)
    return await resend_send(_recipient(), subject, body, context=context)


async def notify_raise_hand(listing_id: str, county: str) -> bool:
    try:
        x = await asyncio.to_thread(_load_listing, listing_id, county)
        if not x:
            logger.error("admin alert: listing not found", listing_id=listing_id)
            return False
        subject, body = _raise_hand_email(x)
        return await _send(subject, body, "admin_raise_hand")
    except Exception as e:
        print(f"[admin-alert] RAISE-HAND ALERT FAILED: {type(e).__name__}: {e}", flush=True)
        logger.error("admin alert: raise-hand failed",
                     error_type=type(e).__name__, error=str(e)[:400])
        return False


async def notify_self_report(report_id: str) -> bool:
    try:
        x = await asyncio.to_thread(_load_self_report, report_id)
        if not x:
            logger.error("admin alert: self-report not found", report_id=report_id)
            return False
        subject, body = _self_report_email(x)
        return await _send(subject, body, "admin_self_report")
    except Exception as e:
        print(f"[admin-alert] SELF-REPORT ALERT FAILED: {type(e).__name__}: {e}", flush=True)
        logger.error("admin alert: self-report failed",
                     error_type=type(e).__name__, error=str(e)[:400])
        return False


async def notify_new_owner(owner_id: str) -> bool:
    try:
        o = await asyncio.to_thread(_load_new_owner, owner_id)
        if not o:
            logger.error("admin alert: owner not found", owner_id=owner_id)
            return False
        subject, body = _new_owner_email(o)
        return await _send(subject, body, "admin_new_owner")
    except Exception as e:
        print(f"[admin-alert] NEW-OWNER ALERT FAILED: {type(e).__name__}: {e}", flush=True)
        logger.error("admin alert: new-owner failed",
                     error_type=type(e).__name__, error=str(e)[:400])
        return False


__all__ = ["notify_raise_hand", "notify_self_report", "notify_new_owner"]
