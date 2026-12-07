"""
Govire Connect — the public redemption calculator.

The free, open, no-login tool. An owner in a redemption window arrives here
(overwhelmingly from organic search) and gets four things:

  1. THEIR ACTUAL DEADLINE — a date and a countdown, not a generic timeline.
     Most owners are operating on rumour.
  2. WHAT IS AT STAKE — assessed value against estimated debt. Half of
     owners assume the equity is already gone and stop trying; this single
     fact changes behaviour more than advice does.
  3. WHAT HAPPENED TO PEOPLE LIKE THEM — deed-confirmed, from
     scoring.distress_multipliers. Evidence, not reassurance.
  4. THEIR OPTIONS, counselling first, selling last.

=== THIS IS DELIBERATELY NOT GATED ===
No auth, no tier, no redaction. `resolve_tier` and `redact_property` exist
to meter access to data owners never consented to share — a different
consent basis entirely. Gating this would also kill the SEO that is the
whole point: the calculator is the ranking asset, not the blog.

Nothing here leaks the paid product. An owner sees depth on ONE property
they already own, which is worthless to an investor. The paid product is
BREADTH — 714 live windows, sortable, with comps. That stays behind
/properties.

=== THE PRIVACY RULE THAT SHAPES THE API ===
"We can know things, but we only reveal them when the owner asks."

A bare address lookup that announces someone's foreclosure to whoever typed
it would be a violation, not a service — a family member, a neighbour, or a
wholesaler could be at the keyboard. So the flow is two steps:

  GET /connect/lookup    → does a record exist? Masked address only.
                           NO distress data, NO dates, NO owner name.
  GET /connect/status    → full detail, requires i_am_the_owner=true.

The confirmation is honour-system — we cannot verify ownership from a web
form, and pretending otherwise would be theatre. The point is that we never
*volunteer* the information. We also never send unsolicited "we noticed
you're in foreclosure" mail: that is the postcard this product exists to be
an alternative to.

=== CONFIDENCE IS SHOWN, NEVER ASSUMED ===
Minnesota redemption periods are 6 or 12 months (Minn. Stat. ch. 580) and
can be shortened to five weeks under 580.07. Only some counties publish the
period:

    hennepin    publishes redemptionExpirationDate — authoritative
    washington  mixed (44 stated / 118 assumed)
    dakota      publishes nothing
    anoka       publishes nothing

So every response carries `date_confidence` derived from the row's
`period_source`, and the front end MUST render the caveat when it is
'assumed'. Telling an owner a wrong deadline is worse than telling them
nothing. See docs/ECRV_RUNBOOK_AND_LESSONS.md Part 7.

Endpoints:
  GET /connect/lookup    — find a property, masked. Public.
  GET /connect/status    — full detail after owner confirmation. Public.
  GET /connect/outcomes  — county-level outcome bands. Public. Powers the
                           county SEO pages and needs no property at all.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Optional

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Body,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    UploadFile,
    status as http_status,
)

from src.db.supabase_client import core_table, outcomes_table, scoring_table
from src.utils.address_match import (
    is_searchable,
    normalize_address,
    split_house_number,
)
from src.routes.connect_auth import (
    add_listing_photo,
    add_self_report_photo,
    create_listing,
    create_self_report,
    delete_listing_photo,
    get_active_listing,
    get_offers_for_owner,
    get_owner_dashboard,
    get_self_reports,
    ownership_code_status,
    request_ownership_code,
    verify_ownership_code,
    owner_from_session,
    request_link,
    respond_to_offer,
    send_listing_confirmation,
    send_offer_response_notification,
    verify_link,
    withdraw_listing,
    withdraw_self_report,
)
from src.services.admin_alerts import (
    notify_new_owner,
    notify_raise_hand,
    notify_self_report,
)
from src.utils.errors import success_envelope
from src.utils.logger import logger


router = APIRouter(tags=["connect"])


# Channels we NEVER show an owner as a price. See runbook Part 8.
#   transfer_non_market — median 0.109. Quitclaims and nominal transfers.
#     Paper transactions, not sales. Would read as "homes sell for 11% of
#     value" and is simply false as a price signal.
#   seller_financed — median 1.029. Above assessed because contract-for-deed
#     carries a financing premium. Real, but not a cash number, so it would
#     mislead an owner comparing cash offers.
_HIDDEN_CHANNELS = {"transfer_non_market", "seller_financed"}

# Plain-English labels. The owner should never see a raw channel code.
_CHANNEL_LABELS = {
    "direct_standard": "Sold by the owner",
    "estate": "Sold through an estate",
    "reo_resale": "Resold by the lender after foreclosure",
    "other": "Other sale type",
}

# Minimum sample before a band is quoted at all. A ratio without an n is a
# guess; a ratio on n=3 is noise wearing a decimal point.
#
# RAISED 5 -> 15 on 2026-07-29. At 5, Hennepin's reo_resale band showed at
# n=9 — too thin for a figure an owner will make a decision on. At 15 that
# band falls back to the statewide rollup (n=22), which is honest: the
# statewide REO ratio is a better estimate than nine local sales.
_MIN_SAMPLE = 15


def _norm_addr(s: Optional[str]) -> str:
    """Upper, collapse whitespace, drop unit suffixes. Deliberately loose:
    an owner typing their own address will not match the assessor's
    formatting, and a near-miss that finds nothing is a dead end for someone
    in crisis."""
    if not s:
        return ""
    t = re.sub(r"\s+", " ", str(s).strip().upper())
    hash_at = t.find("#")
    if hash_at != -1:
        t = t[:hash_at].strip()
    return t


def _mask_address(addr: Optional[str]) -> Optional[str]:
    """'5331 Angeline Ave N' -> '53XX Angeline Ave N'.

    Enough for the owner to recognise their own home, not enough for a
    stranger to identify a foreclosure from a fuzzy search. The house number
    is what makes an address actionable.
    """
    if not addr:
        return None
    return re.sub(
        r"^(\d)(\d+)",
        lambda m: m.group(1) + "X" * len(m.group(2)),
        str(addr).strip(),
        count=1,
    )


def _confidence(period_source: Optional[str]) -> dict[str, Any]:
    """Turn period_source into something the page can render honestly."""
    if period_source == "scraped":
        return {
            "level": "stated",
            "basis": "This date comes from the county's own record.",
            "verify": None,
        }
    return {
        "level": "assumed",
        "basis": (
            "Your county does not publish the redemption period, so this "
            "assumes the standard six months from the sheriff's sale."
        ),
        "verify": (
            "Minnesota redemption periods can be 6 or 12 months, and in some "
            "cases as short as five weeks. Your sheriff's sale notice states "
            "yours — please check it against this date."
        ),
    }


def _options(days_remaining: Optional[int]) -> list[dict[str, Any]]:
    """Options in deliberate order: reinstate, then free counselling, then
    selling. The counselling referral sits ABOVE the sell option and we earn
    nothing from it. That ordering is the entire trust argument, and no
    wholesaler can copy it without undermining themselves."""
    opts: list[dict[str, Any]] = [
        {
            "key": "reinstate",
            "title": "Pay off or reinstate the loan",
            "detail": (
                "Paying the amount owed plus costs before the deadline ends "
                "the foreclosure and you keep the home. Ask your lender for "
                "a written reinstatement quote — the figure changes daily."
            ),
            "govire_earns": None,
        },
        {
            "key": "counseling",
            "title": "Talk to a free HUD-approved housing counsellor",
            "detail": (
                "Free, confidential and independent. A HUD-certified "
                "counsellor will review your whole situation and tell you "
                "what your options are — including ones not listed here, and "
                "including telling you not to sell if that is the right "
                "answer. We earn nothing from this and we are not involved."
            ),
            # DELIBERATELY LINKS THE OFFICIAL DIRECTORIES rather than
            # embedding a list of agencies (2026-07-29).
            #
            # Minnesota has ~59 HUD-approved counselling agencies. Hardcoding
            # their names, addresses and phone numbers would go stale, and a
            # homeowner in crisis calling a disconnected number is a real
            # harm — the same failure mode as directing people to the NEDA
            # helpline after it was permanently disconnected.
            #
            # The Minnesota Homeownership Center maintains the authoritative
            # searchable directory and keeps it current. Sending people there
            # is both more reliable and more honest than duplicating it.
            "directories": [
                {
                    "name": "Minnesota Homeownership Center — find an advisor",
                    "url": "https://www.hocmn.org/find-an-advisor/",
                    "note": (
                        "Search free foreclosure-prevention counsellors by "
                        "city or ZIP. This is the state's own referral tool."
                    ),
                },
                {
                    "name": "HUD — approved housing counselling agencies",
                    "url": (
                        "https://www.hud.gov/topics/"
                        "avoiding_foreclosure/foreclosureprocess"
                    ),
                    "note": "The federal list and HUD's own foreclosure guide.",
                },
            ],
            "govire_earns": None,
        },
        {
            "key": "sell",
            "title": "Sell before the deadline",
            "detail": (
                "If selling is the right answer, the figures below show what "
                "properties in your position actually sold for. Getting more "
                "than one offer is the single biggest thing you can do."
            ),
            "govire_earns": None,
        },
    ]
    if days_remaining is not None and days_remaining < 30:
        opts.insert(0, {
            "key": "urgent",
            "title": f"You have {max(days_remaining, 0)} days",
            "detail": (
                "That is not long enough for a normal sale to close. Speak "
                "to a housing counsellor today — free, and they can tell you "
                "what is still possible in the time you have."
            ),
            "govire_earns": None,
        })
    return opts


def _outcome_bands(county_code: Optional[str]) -> dict[str, Any]:
    """Outcome bands from scoring.distress_multipliers.

    County-scoped where the sample supports it, statewide otherwise —
    mirroring how comp_ratios falls back city -> county -> metro. Sample
    size is ALWAYS returned; the front end must show it.
    """
    try:
        res = (
            scoring_table("distress_multipliers")
            .select("channel, county_slug, n, p25, median, p75, avg_days_to_exit")
            .execute()
        )
        rows = res.data or []
    except Exception as e:
        logger.warning(
            "connect: outcome bands unavailable",
            error_type=type(e).__name__,
        )
        return {"scope": None, "bands": [], "note": None}

    def usable(scope_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [
            r for r in scope_rows
            if r["channel"] not in _HIDDEN_CHANNELS
            and (r.get("n") or 0) >= _MIN_SAMPLE
        ]

   # Scope selection is ALL-OR-NOTHING on the two channels that carry the
    # comparison. The owner's decision is "sell it myself" vs "let it go to
    # foreclosure", so direct_standard and reo_resale must BOTH clear the
    # sample floor or we fall back to statewide for every band.
    #
    # Filtering band-by-band was the earlier behaviour and it was worse than
    # a thin sample: Hennepin's reo_resale (n=9) dropped out and the page
    # showed "sold by the owner 1.023x" with nothing to compare it against.
    # A number with no counterfactual is not evidence, it is an assertion.
    _REQUIRED = ("direct_standard", "reo_resale")

    def scope_ok(scope_rows: list[dict[str, Any]]) -> bool:
        have = {r["channel"] for r in usable(scope_rows)}
        return all(ch in have for ch in _REQUIRED)

    county_rows = [r for r in rows if r.get("county_slug") == county_code]
    state_rows = [r for r in rows if r.get("county_slug") is None]

    if county_code and scope_ok(county_rows):
        scope, picked = county_code, usable(county_rows)
    elif scope_ok(state_rows):
        scope, picked = "minnesota", usable(state_rows)
    else:
        # Neither scope can support the comparison. Say nothing rather than
        # publish half of it.
        scope, picked = None, []

    bands = sorted(
        (
            {
                "channel": r["channel"],
                "label": _CHANNEL_LABELS.get(r["channel"], r["channel"]),
                "sample_size": r["n"],
                "low": float(r["p25"]) if r.get("p25") is not None else None,
                "typical": float(r["median"]) if r.get("median") is not None else None,
                "high": float(r["p75"]) if r.get("p75") is not None else None,
                "avg_days_to_sale": r.get("avg_days_to_exit"),
            }
            for r in picked
        ),
        key=lambda b: -(b["typical"] or 0),
    )
    return {
        "scope": scope,
        "bands": bands,
        "note": (
            "Figures are the sale price as a multiple of assessed value, from "
            "recorded deeds. Each band shows how many sales it is based on."
        ) if bands else None,
    }


@router.get(
    "/connect/lookup",
    status_code=http_status.HTTP_200_OK,
    summary="Find a property — masked, no distress detail",
)
async def connect_lookup(
    address: str = Query(..., min_length=3, max_length=200),
    city: Optional[str] = Query(default=None, max_length=60),
    county: Optional[str] = Query(default=None, max_length=40),
) -> dict[str, Any]:
    """Step one. Returns whether we hold a record and a MASKED address only.

    Deliberately returns NO redemption date, NO owner name and NO distress
    information — see the privacy rule in the module docstring. A stranger
    fuzzing addresses learns nothing they did not already know.

    MATCHING (rebuilt 2026-07-30):
      * The typed address is normalized the same way the stored one is —
        'Avenue North' and 'Ave. N.' both become 'AVE N'. Without this, an
        owner who writes their address the way they would on a letter is told
        we have no record of a property we hold perfectly well.
      * The house number is matched with a LEADING anchor, not a substring.
        Unanchored, a search for 5331 also returns 15331 Oak and anything on
        Highway 5331 — across 1.1M parcels that is noise from the whole metro,
        and the owner only sees masked addresses so cannot tell which is
        theirs.
      * A bare house number is refused outright rather than answered with ten
        unrelated properties.
    """
    if not is_searchable(address):
        return success_envelope({
            "query": address,
            "match_count": 0,
            "matches": [],
            "needs_more_input": True,
            "next_step": (
                "Please include the street name as well as the number — "
                "for example, 5331 Angeline."
            ),
        })

    normalized = normalize_address(address)
    number, street = split_house_number(normalized)

    try:
        q = core_table("parcels").select(
            "parcel_id, address, city, county_code, year_built, property_type"
        )
        if county:
            q = q.eq("county_code", county.strip().lower())
        if city:
            q = q.ilike("city", city.strip())
        # Anchor on the house number; the street name is filtered in Python
        # after normalization, because the stored value has not been
        # normalized and no SQL LIKE can do the suffix mapping.
        q = q.ilike("address", f"{number}%") if number else q.ilike(
            "address", f"%{normalized[:40]}%"
        )
        res = q.limit(60).execute()
        rows = res.data or []
    except Exception as e:
        logger.warning("connect lookup failed", error_type=type(e).__name__)
        rows = []

    # Keep rows whose normalized address starts with what they typed. This is
    # what lets '5331 Angeline' find '5331 ANGELINE AVE N' while still
    # rejecting '5331 Angelica Dr'.
    candidates = []
    for r in rows:
        stored = normalize_address(r.get("address"))
        if not stored:
            continue
        if stored.startswith(normalized) or normalized.startswith(stored):
            candidates.append(r)

    # Collapse duplicates. A foreclosed property often appears TWICE: once as
    # the real assessor parcel and once as a synthetic '<COUNTY>-FC-*'
    # placeholder minted by the foreclosure path when it could not resolve a
    # parcel. Verified live: '5331 Angeline' returned both '0911821120148' and
    # 'HENNEPIN-FC-2606002'.
    #
    # Two identical-looking rows is confusing for anyone, and actively harmful
    # here — if the owner picks the synthetic one, /connect/status finds no
    # assessed value, because synthetic parcels carry none. So when a real
    # parcel exists for an address, the placeholder is dropped.
    best: dict[str, dict[str, Any]] = {}
    for r in candidates:
        key = normalize_address(r.get("address"))
        is_synthetic = "-FC-" in (r["parcel_id"] or "")
        existing = best.get(key)
        if existing is None or (existing["_synthetic"] and not is_synthetic):
            best[key] = {
                "parcel_id": r["parcel_id"],
                "masked_address": _mask_address(r.get("address")),
                "city": r.get("city"),
                "county_code": r.get("county_code"),
                # Included so the owner can RECOGNISE their own home from a
                # masked address. '5XXX ANGELINE AVE N' alone is hard to
                # confirm on a street with similar numbers. These add nothing
                # a stranger could not read on the county's own public site.
                "year_built": r.get("year_built"),
                "property_type": r.get("property_type"),
                "_synthetic": is_synthetic,
            }
    matches = [
        {k: v for k, v in m.items() if not k.startswith("_")}
        for m in list(best.values())[:10]
    ]

    logger.info("connect lookup", county=county, has_city=bool(city),
                matches=len(matches))
    if not matches:
        # No record — usually a county we do not cover yet. The owner can
        # still tell us about the property (POST /connect/self-report); the
        # frontend uses this flag to offer that instead of a dead end.
        return success_envelope({
            "query": address,
            "match_count": 0,
            "matches": [],
            "needs_more_input": False,
            "can_self_report": True,
            "next_step": (
                "We do not have a record for that address yet. You can still "
                "tell us about your property and buyers on Govire will be "
                "able to make offers once it is reviewed."
            ),
        })
    return success_envelope({
        "query": address,
        "match_count": len(matches),
        "matches": matches,
        "needs_more_input": False,
        "can_self_report": False,
        "next_step": (
            "If one of these is your property, confirm you are the owner to "
            "see your redemption deadline and what is at stake."
        ),
    })


@router.get(
    "/connect/status",
    status_code=http_status.HTTP_200_OK,
    summary="Redemption deadline, equity and outcomes for one property",
)
async def connect_status(
    parcel_id: str = Query(..., min_length=4, max_length=60),
    county: str = Query(..., min_length=2, max_length=40),
    i_am_the_owner: bool = Query(
        default=False,
        description=(
            "Must be true. Nothing is revealed otherwise — see the privacy "
            "rule in this module's docstring."
        ),
    ),
) -> dict[str, Any]:
    """Step two. The full picture, only after the caller says they own it."""
    county = county.strip().lower()

    if not i_am_the_owner:
        return success_envelope({
            "revealed": False,
            "reason": (
                "We only show a property's foreclosure details to its owner. "
                "Confirm you are the owner to continue."
            ),
        })

    # --- the deadline: ALWAYS read redemption_current, never the raw
    # tracker. A postponed sale creates a new tracker row and leaves the old
    # one 'pending'; 132 parcels are affected. Showing the superseded date
    # would tell an owner their window closed weeks early. Runbook Part 7.
    try:
        rc = (
            outcomes_table("redemption_current")
            .select(
                "parcel_id, county_code, anchor_date, redemption_expiry_date, "
                "redemption_period_months, period_source, outcome, "
                "days_remaining, prior_postponements"
            )
            .eq("parcel_id", parcel_id)
            .eq("county_code", county)
            .limit(1)
            .execute()
        )
        window = (rc.data or [None])[0]
    except Exception as e:
        logger.warning("connect status: window lookup failed",
                       error_type=type(e).__name__)
        window = None

    # --- the property
    try:
        # Read BOTH value columns. core.parcels has two: emv_total (written by
        # the MNGAC loaders — anoka, wabasha) and estimated_market_value
        # (written by the older county-direct loaders — hennepin, dakota,
        # ramsey, washington, olmsted, fillmore). Verified live 2026-07-29:
        # Hennepin had emv_total on 29,522 rows but
        # estimated_market_value on 443,610. Reading only emv_total made
        # at_stake null for ~95% of Hennepin owners — the single most
        # behaviour-changing fact on the page.
        pr = (
            core_table("parcels")
            .select("parcel_id, address, city, zip, emv_total, emv_land, "
                    "emv_building, estimated_market_value, year_built, "
                    "property_type")
            .eq("parcel_id", parcel_id)
            .eq("county_code", county)
            .limit(1)
            .execute()
        )
        parcel = (pr.data or [None])[0]
    except Exception as e:
        logger.warning("connect status: parcel lookup failed",
                       error_type=type(e).__name__)
        parcel = None

    if parcel is None and window is None:
        return success_envelope({
            "revealed": True,
            "found": False,
            "message": (
                "We do not have a record for that property. That may simply "
                "mean we do not yet cover your county — it does not mean "
                "anything about your situation."
            ),
        })

    days = window.get("days_remaining") if window else None
    expiry = window.get("redemption_expiry_date") if window else None
    emv = None
    if parcel:
        for col in ("emv_total", "estimated_market_value"):
            if parcel.get(col):
                emv = float(parcel[col])
                break

    deadline: Optional[dict[str, Any]] = None
    if window and expiry:
        deadline = {
            "sheriff_sale_date": window.get("anchor_date"),
            "redemption_deadline": expiry,
            "days_remaining": days,
            "window_open": (days is not None and days >= 0
                            and window.get("outcome") == "pending"),
            "period_months": window.get("redemption_period_months"),
            "date_confidence": _confidence(window.get("period_source")),
            "prior_postponements": window.get("prior_postponements") or 0,
        }

    at_stake: Optional[dict[str, Any]] = None
    if emv:
        # The land/building split is included only where the county populates
        # it, and omitted entirely otherwise rather than returned as null —
        # a null reads as missing data when in fact it is detail we do not
        # need. Coverage is uneven and deliberately not backfilled: Olmsted
        # and Fillmore are at 100%, Hennepin at ~7% (its LAND_MV1/BLDG_MV1
        # sit unmapped in raw_data), Dakota/Ramsey/Washington use different
        # field names again. An owner deciding whether to reinstate, sell or
        # call a counsellor needs the TOTAL; how the assessor divides it
        # between dirt and structure changes nothing.
        at_stake = {
            "assessed_value": emv,
            "note": (
                "Assessed value is the county's figure for tax purposes, not "
                "a listing price. What you would actually get depends on "
                "condition and how you sell — see the figures below."
            ),
        }

    logger.info("connect status revealed", county=county,
                has_window=window is not None, has_parcel=parcel is not None)

    return success_envelope({
        "revealed": True,
        "found": True,
        "property": {
            "parcel_id": parcel_id,
            "address": parcel.get("address") if parcel else None,
            "city": parcel.get("city") if parcel else None,
            "county_code": county,
            "year_built": parcel.get("year_built") if parcel else None,
        },
        "deadline": deadline,
        "at_stake": at_stake,
        "outcomes": _outcome_bands(county),
        "options": _options(days),
    })


@router.get(
    "/connect/outcomes",
    status_code=http_status.HTTP_200_OK,
    summary="County-level foreclosure outcome bands",
)
async def connect_outcomes(
    county: Optional[str] = Query(default=None, max_length=40),
) -> dict[str, Any]:
    """Outcome bands with no property involved.

    This powers the county SEO pages — the content nobody else can write,
    because it is deed-confirmed from 322,728 eCRV sales rather than a
    generic 'Minnesota foreclosure timeline' article.
    """
    slug = county.strip().lower() if county else None
    bands = _outcome_bands(slug)

    live = None
    if slug:
        try:
            res = (
                outcomes_table("redemption_current")
                .select("parcel_id", count="exact")
                .eq("county_code", slug)
                .eq("outcome", "pending")
                .gte("redemption_expiry_date", date.today().isoformat())
                .execute()
            )
            live = res.count
        except Exception as e:
            logger.warning("connect outcomes: live count failed",
                           error_type=type(e).__name__)

    return success_envelope({
        "county_code": slug,
        "open_redemption_windows": live,
        "outcomes": bands,
    })

# ============================================================
# OWNER AUTH + HAND-RAISE
# ============================================================
# Passwordless by design. See src/routes/connect_auth.py for why this does
# not use app_auth.users (investor-shaped: password, tier, subscription) or
# Supabase Auth (zero rows, never used).


@router.post(
    "/connect/request-link",
    status_code=http_status.HTTP_200_OK,
    summary="Email a one-time sign-in link to an owner",
)
async def connect_request_link(
    email: Optional[str] = Body(default=None),
    phone: Optional[str] = Body(default=None),
    next_path: Optional[str] = Body(default=None),
) -> dict[str, Any]:
    """Returns the SAME response whether or not the contact is known — a
    different answer would let someone probe addresses to discover who is in
    foreclosure."""
    # Only same-site paths — never an absolute URL. An open redirect in an
    # emailed link is a phishing primitive.
    safe_next = next_path if (next_path or "").startswith("/") else None
    result = await request_link(email=email, phone=phone, next_path=safe_next)
    if not result.get("sent"):
        if result.get("internal_error"):
            # A database or send failure — NOT the caller's fault. Reporting
            # this as "invalid email" sent us hunting a phantom escaping bug
            # on 2026-07-29 while the real error sat in the logs.
            raise HTTPException(
                status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"message": (
                    "We could not send that link just now. Please try again "
                    "in a moment."
                )},
            )
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail={"message": "Enter a valid email address or phone number."},
        )
    return success_envelope({
        "sent": True,
        "message": (
            "Check your email for a secure link. It works once and expires "
            "in 30 minutes."
        ),
    })


@router.get(
    "/connect/verify",
    status_code=http_status.HTTP_200_OK,
    summary="Exchange a one-time link for a session",
)
async def connect_verify(
    background: BackgroundTasks,
    token: str = Query(..., min_length=20, max_length=200),
) -> dict[str, Any]:
    session = verify_link(token)
    if session is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": (
                "That link has expired or has already been used. Request a "
                "new one — it takes a moment."
            )},
        )
    # Staff alert on a NEW owner's first sign-in (Task 277). Runs after the
    # response is sent; cannot slow or break the sign-in.
    if session.get("first_signin"):
        background.add_task(notify_new_owner, session["owner_id"])
    return success_envelope({
        "session_token": session["session_token"],
        "expires_in_days": 30,
    })


@router.get(
    "/connect/me",
    status_code=http_status.HTTP_200_OK,
    summary="The caller's own properties, deadlines and offers",
)
async def connect_me(
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
) -> dict[str, Any]:
    """The owner's status page.

    Until this existed the hand-raise was a dead letterbox: an owner
    submitted, saw a confirmation, and had no way back in. No page showing
    where things stood, no way to learn an offer had arrived. Someone months
    from losing their home will not keep checking a website on faith, and a
    service they cannot reach is not helping them.

    Session-scoped, so this returns the caller's own properties and nothing
    else. A 401 here is the normal expired-session case, not an error — the
    frontend answers it by asking for an email and sending a fresh link.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link to see your property."},
        )

    try:
        data = get_owner_dashboard(owner_id)
    except Exception:
        # get_owner_dashboard raises rather than returning an empty list, so a
        # failure never reaches an owner as "you have no properties" — which
        # they would reasonably read as their listing having been deleted.
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not load your property just now. Nothing has "
                "changed — please try again in a moment."
            )},
        )

    # Dates and timestamps are not JSON-serialisable as-is.
    listings: list[dict[str, Any]] = []
    for row in data["listings"]:
        out: dict[str, Any] = {}
        for key, value in row.items():
            out[key] = str(value) if hasattr(value, "isoformat") else value
        listings.append(out)

    # Owner-reported properties ride along on the same page. A failure here
    # degrades to an empty list rather than failing the whole dashboard: the
    # real listings and their offers are the important thing.
    self_reported: list[dict[str, Any]] = []
    try:
        for row in get_self_reports(owner_id):
            out = {}
            for key, value in row.items():
                out[key] = str(value) if hasattr(value, "isoformat") else value
            self_reported.append(out)
    except Exception as e:
        logger.warning("connect: self-report read failed",
                       error_type=type(e).__name__)

    try:
        codes = ownership_code_status(owner_id)
    except Exception as e:
        logger.warning("connect: ownership code status failed",
                       error_type=type(e).__name__)
        codes = {}

    return success_envelope({
        "count": data["count"],
        "listings": listings,
        "self_reported": self_reported,
        "self_reported_count": len(self_reported),
        "ownership_codes": codes,
    })


@router.post(
    "/connect/ownership-code/request",
    status_code=http_status.HTTP_200_OK,
    summary="Mail a verification code to the property address",
)
async def connect_request_ownership_code(
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
    listing_id: Optional[str] = Body(default=None),
    self_report_id: Optional[str] = Body(default=None),
) -> dict[str, Any]:
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )
    try:
        result = request_ownership_code(owner_id, listing_id=listing_id,
                                        self_report_id=self_report_id)
    except Exception as e:
        print(f"[connect] OWNERSHIP CODE REQUEST FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: ownership code request FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": "We could not send the letter just now. Please try again."},
        )
    return success_envelope(result)


@router.post(
    "/connect/ownership-code/verify",
    status_code=http_status.HTTP_200_OK,
    summary="Enter the code from the mailed letter",
)
async def connect_verify_ownership_code(
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
    code: str = Body(...),
    listing_id: Optional[str] = Body(default=None),
    self_report_id: Optional[str] = Body(default=None),
) -> dict[str, Any]:
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )
    try:
        result = verify_ownership_code(owner_id, code, listing_id=listing_id,
                                       self_report_id=self_report_id)
    except Exception as e:
        print(f"[connect] OWNERSHIP CODE VERIFY FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: ownership code verify FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": "We could not check that just now. Please try again."},
        )
    return success_envelope(result)


_SELF_REPORT_SITUATIONS = {"sheriff_sale", "behind_mortgage", "behind_taxes", "other"}


@router.post(
    "/connect/self-report",
    status_code=http_status.HTTP_201_CREATED,
    summary="Owner tells us about a property we do not hold",
)
async def connect_self_report(
    background: BackgroundTasks,
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
    address: str = Body(..., min_length=4, max_length=200),
    city: str = Body(..., min_length=2, max_length=60),
    county: str = Body(..., min_length=3, max_length=40),
    owner_name: str = Body(..., min_length=2, max_length=120),
    situation: str = Body(...),
    amount_owed: Optional[float] = Body(default=None),
    event_date: Optional[str] = Body(default=None),
    tax_years_delinquent: Optional[int] = Body(default=None),
    occupancy: Optional[str] = Body(default=None),
    condition: Optional[str] = Body(default=None),
    primary_need: Optional[str] = Body(default=None),
    leaseback_interest: Optional[bool] = Body(default=None),
    buyback_interest: Optional[bool] = Body(default=None),
    viewing_access: Optional[str] = Body(default=None),
    earliest_close_date: Optional[str] = Body(default=None),
    preferred_close_date: Optional[str] = Body(default=None),
    contact_preference: Optional[str] = Body(default=None),
    contact_restrictions: Optional[str] = Body(default=None),
    assessed_value_stated: Optional[float] = Body(default=None),
) -> dict[str, Any]:
    """The path for an owner whose property is not in core.parcels.

    Everything is AS STATED BY THE OWNER and stored that way. No redemption
    clock is computed from a typed date — a countdown built on unverified
    input is exactly the fake certainty this product exists to not have.
    Reviewed by a person before any buyer sees it.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )
    if situation not in _SELF_REPORT_SITUATIONS:
        raise HTTPException(
            status_code=http_status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"message": "Please choose one of the listed situations."},
        )

    def _date(v: Optional[str]) -> Optional[date]:
        if not v:
            return None
        try:
            return date.fromisoformat(v[:10])
        except ValueError:
            return None

    report_id = create_self_report(owner_id, {
        "address": address.strip(),
        "city": city.strip(),
        "county": county.strip().lower(),
        "owner_name": owner_name.strip(),
        "situation": situation,
        "amount_owed": amount_owed,
        "event_date": _date(event_date),
        "tax_years_delinquent": tax_years_delinquent,
        "occupancy": occupancy,
        "condition": condition,
        "primary_need": primary_need,
        "leaseback_interest": leaseback_interest,
        "buyback_interest": buyback_interest,
        "viewing_access": viewing_access,
        "earliest_close_date": _date(earliest_close_date),
        "preferred_close_date": _date(preferred_close_date),
        "contact_preference": contact_preference,
        "contact_restrictions": contact_restrictions,
        "assessed_value_stated": assessed_value_stated,
    })
    if report_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not save that just now. Nothing has been lost — "
                "please try again in a moment."
            )},
        )

    logger.info("connect self-report created", county=county.strip().lower(),
                situation=situation)
    # Staff alert (Task 277) -- after the response, never blocks the owner.
    background.add_task(notify_self_report, report_id)
    return success_envelope({
        "id": report_id,
        "review_status": "pending",
        "message": (
            "Thank you. We have your property on file and will review it "
            "shortly. You can come back to this page any time to see where "
            "things stand."
        ),
    })


@router.post(
    "/connect/self-report/{report_id}/withdraw",
    status_code=http_status.HTTP_200_OK,
    summary="Owner withdraws a self-reported property",
)
async def connect_withdraw_self_report(
    report_id: str,
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
) -> dict[str, Any]:
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )
    if not withdraw_self_report(owner_id, report_id):
        raise HTTPException(
            status_code=http_status.HTTP_404_NOT_FOUND,
            detail={"message": "We could not find that property on your account."},
        )
    return success_envelope({
        "id": report_id,
        "review_status": "withdrawn",
        "message": "Withdrawn. Your answers are kept, so you can add it back any time.",
    })


@router.get(
    "/connect/my-listing",
    status_code=http_status.HTTP_200_OK,
    summary="The caller's own active listing on a parcel, if any",
)
async def connect_my_listing(
    parcel_id: str,
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
) -> dict[str, Any]:
    """Feeds the pre-filled offers form.

    An owner who comes back weeks later should see what buyers are currently
    being told about their home and change only what they want to change.
    Before this existed there was no edit path at all: resubmitting the form
    was the only way to correct anything, and it produced a second active
    listing contradicting the first.

    Scoped to the session's owner AND the parcel, so a guessed parcel_id
    returns nothing — this can only ever read back the caller's own answers.
    A signed-in owner who has never raised their hand gets found=false, not
    an error; that is the normal first-visit case, not a failure.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )

    listing = get_active_listing(owner_id, parcel_id)
    if listing is None:
        return success_envelope({"found": False, "listing": None})

    # Dates and timestamps are not JSON-serialisable as-is.
    out: dict[str, Any] = {}
    for key, value in listing.items():
        out[key] = str(value) if hasattr(value, "isoformat") else value

    return success_envelope({"found": True, "listing": out})


@router.post(
    "/connect/withdraw",
    status_code=http_status.HTTP_200_OK,
    summary="Stop showing one of the caller's listings to buyers",
)
async def connect_withdraw(
    listing_id: str = Body(..., embed=True),
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
) -> dict[str, Any]:
    """Withdraw a listing.

    The offers form has told owners since day one that they can withdraw at
    any time, and nothing anywhere could actually do it. For someone who has
    been contacted by several people wanting to buy their house cheaply, being
    unable to take their own information back is precisely the trap they were
    afraid of walking into.

    Reversible: the row keeps its answers and the owner can raise their hand
    on the same property again. The partial unique index only covers active
    rows, so a withdrawn listing does not block them.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )

    try:
        row = withdraw_listing(owner_id, listing_id)
    except Exception:
        # withdraw_listing raises only when the UPDATE itself failed. Telling
        # an owner their listing was withdrawn while it is still live in front
        # of buyers would be the worst lie this product could tell.
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not withdraw that just now. It is still showing to "
                "buyers — please try again in a moment."
            )},
        )

    if row is None:
        # Not active, or not theirs. Both are 'nothing to do' rather than
        # errors: a double-click, or a stale page. Deliberately NOT a 404,
        # which would let someone probe listing ids to learn which exist.
        return success_envelope({
            "withdrawn": False,
            "message": "That listing is not currently showing to buyers.",
        })

    logger.info("connect: listing withdrawn", parcel_id=row.get("parcel_id"))
    return success_envelope({
        "withdrawn": True,
        "listing_id": str(row["id"]),
        "status": row["status"],
        "message": (
            "Withdrawn. Buyers are no longer seeing this property. Your "
            "answers are kept, so you can put it back any time."
        ),
    })


# ============================================================
# LISTING PHOTOS
# ============================================================
#
# WHY THESE EXIST, GIVEN THE NOTE IN connect_raise_hand BELOW.
# That route says, deliberately: "Photos likewise: nobody photographs a house
# they are ashamed of." The reasoning stands and is NOT overturned here --
# raise-hand still accepts no photos and these routes are not reachable from
# that form.
#
# What they fix is narrower. viewing_access offers 'photos_only',
# specifically so an owner ashamed of the condition is not forced into "no"
# -- and an owner who picks it has no way to provide photos. The product
# offers something it cannot deliver.
#
# So the ask MOVED rather than appeared: it happens on /connect/me, where the
# listing already exists and the owner has come back voluntarily, instead of
# mid-form at the moment they raise their hand.
#
# THE REDACTION PROBLEM, STATED PLAINLY. routes/marketplace.py withholds
# parcel_id, address, city, exact value and exact date so a buyer cannot
# identify the house and go around the owner. A PHOTO IS UNBANDED: one clear
# shot of a front door with a number on it defeats every band on the listing.
# This ships with GUIDANCE ONLY -- the upload screen asks the owner to keep
# house numbers and street signs out of frame, and says why. That is a
# warning, not a mechanism, and it is the weakest of three options:
#
#     guidance only          shipped. fastest, leakiest.
#     review before publish  ownership_verified already has a 'manual_review'
#                            state, so the flow exists. costs a human per
#                            listing.
#     interior only          strongest. a listing with no exterior shot reads
#                            as something being hidden.
#
# If a leak appears, review-before-publish is the next step and
# connect_add_listing_photo is where the gate goes.

MAX_PHOTOS_PER_LISTING = 8

# 6 MB. A modern phone photo is 2-4 MB and an owner should not have an upload
# fail because they sent a portrait shot. Enforced on the SERVER: a
# client-side check is a courtesy, not a limit.
MAX_PHOTO_BYTES = 6 * 1024 * 1024

# The extension and the Content-Type are both whatever the client said. The
# magic bytes are read instead. A .jpg that is actually an SVG is a stored-XSS
# primitive the moment it is served back from the bucket.
_ALLOWED_MIME = {"image/jpeg", "image/png", "image/webp"}
_MAGIC = (
    (b"\xff\xd8\xff", "image/jpeg"),
    (b"\x89PNG\r\n\x1a\n", "image/png"),
    (b"RIFF", "image/webp"),
)


def _sniff_image(head: bytes) -> Optional[str]:
    """Real MIME type from the leading bytes, or None.

    WEBP needs the second check because 'RIFF' alone also matches WAV and AVI.
    """
    for magic, mime in _MAGIC:
        if head.startswith(magic):
            if mime == "image/webp" and head[8:12] != b"WEBP":
                continue
            return mime
    return None


@router.post(
    "/connect/listing-photos",
    status_code=http_status.HTTP_201_CREATED,
    summary="Owner adds a photo to their own listing",
)
async def connect_add_listing_photo(
    listing_id: str = Form(...),
    file: UploadFile = File(...),
    caption: Optional[str] = Form(default=None),
    x_connect_session: Optional[str] = Header(
        default=None, alias="X-Connect-Session"
    ),
) -> dict[str, Any]:
    """Attach one photo to a listing the caller owns.

    Multipart rather than JSON and base64: base64 inflates a 4 MB photo to
    5.5 MB of request body, and an owner uploading from a phone on a slow
    connection is exactly the person who cannot afford that.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )

    # One byte past the limit, so an oversized file is detected without
    # reading all of it into memory.
    raw = await file.read(MAX_PHOTO_BYTES + 1)
    if len(raw) > MAX_PHOTO_BYTES:
        raise HTTPException(
            status_code=http_status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail={"message": (
                "That photo is larger than 6 MB. Most phones can send a "
                "smaller version, or try a different one."
            )},
        )
    if not raw:
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail={"message": "That file was empty. Try again."},
        )

    mime = _sniff_image(raw[:16])
    if mime not in _ALLOWED_MIME:
        # Deliberately does not echo what was detected. An error that reports
        # the sniffed type turns this endpoint into a file-type oracle.
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail={"message": (
                "That does not look like a photo. JPG, PNG and WEBP work."
            )},
        )

    try:
        result = add_listing_photo(
            owner_id=owner_id,
            listing_id=listing_id,
            data=raw,
            mime=mime,
            caption=(caption or "").strip()[:200] or None,
            max_photos=MAX_PHOTOS_PER_LISTING,
        )
    except Exception as e:
        # NEVER report success here. An owner told the photo is up, who then
        # finds it is not, has been given the kind of false assurance this
        # product exists to avoid.
        print(f"[connect] PHOTO UPLOAD FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: photo upload FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not save that photo just now. Please try again in "
                "a moment."
            )},
        )

    if result is None:
        # Not their listing, or it does not exist. ONE answer for both, and
        # not a 404 -- the same rule connect_withdraw follows, so listing ids
        # cannot be probed for existence.
        return success_envelope({
            "added": False,
            "message": "We could not add a photo to that listing.",
        })

    if result.get("limit_reached"):
        return success_envelope({
            "added": False,
            "photo_count": result.get("photo_count"),
            "message": (
                f"That listing already has {MAX_PHOTOS_PER_LISTING} photos. "
                "Remove one first if you want to swap it."
            ),
        })

    logger.info("connect: listing photo added",
                photo_count=result.get("photo_count"))
    return success_envelope({
        "added": True,
        "photo": result.get("photo"),
        "photo_count": result.get("photo_count"),
        "message": "Added. Buyers looking at this property will see it.",
    })


@router.post(
    "/connect/self-report-photos",
    status_code=http_status.HTTP_201_CREATED,
    summary="Owner adds a photo to a property they reported themselves",
)
async def connect_add_self_report_photo(
    report_id: str = Form(...),
    file: UploadFile = File(...),
    caption: Optional[str] = Form(default=None),
    x_connect_session: Optional[str] = Header(
        default=None, alias="X-Connect-Session"
    ),
) -> dict[str, Any]:
    """connect_add_listing_photo for an owner-reported property. Same limits,
    same sniffing, same answers; only the parent differs."""
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )

    raw = await file.read(MAX_PHOTO_BYTES + 1)
    if len(raw) > MAX_PHOTO_BYTES:
        raise HTTPException(
            status_code=http_status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail={"message": (
                "That photo is larger than 6 MB. Most phones can send a "
                "smaller version, or try a different one."
            )},
        )
    if not raw:
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail={"message": "That file was empty. Try again."},
        )
    mime = _sniff_image(raw[:16])
    if mime not in _ALLOWED_MIME:
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail={"message": "That does not look like a photo. JPG, PNG and WEBP work."},
        )

    try:
        result = add_self_report_photo(
            owner_id=owner_id, report_id=report_id, data=raw, mime=mime,
            caption=(caption or "").strip()[:200] or None,
            max_photos=MAX_PHOTOS_PER_LISTING,
        )
    except Exception as e:
        print(f"[connect] SELF-REPORT PHOTO UPLOAD FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: self-report photo upload FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not save that photo just now. Please try again in "
                "a moment."
            )},
        )

    if result is None:
        return success_envelope({
            "added": False,
            "message": "We could not add a photo to that property.",
        })
    if result.get("limit_reached"):
        return success_envelope({
            "added": False,
            "photo_count": result.get("photo_count"),
            "message": (
                f"That property already has {MAX_PHOTOS_PER_LISTING} photos. "
                "Remove one first if you want to swap it."
            ),
        })
    return success_envelope({
        "added": True,
        "photo": result.get("photo"),
        "photo_count": result.get("photo_count"),
        "message": "Added. We will include it when the property is reviewed.",
    })


@router.post(
    "/connect/listing-photos/delete",
    status_code=http_status.HTTP_200_OK,
    summary="Owner removes a photo from their own listing",
)
async def connect_delete_listing_photo(
    photo_id: str = Body(..., embed=True),
    x_connect_session: Optional[str] = Header(
        default=None, alias="X-Connect-Session"
    ),
) -> dict[str, Any]:
    """Remove one photo.

    POST rather than DELETE, matching /connect/withdraw and every other write
    on this router. One idiom per surface.

    An owner who cannot take a photo back is in the position withdraw_listing
    was written to fix: unable to retrieve their own information. The upload
    screen promises removal is possible, so it has to be.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )

    try:
        removed = delete_listing_photo(owner_id=owner_id, photo_id=photo_id)
    except Exception as e:
        print(f"[connect] PHOTO DELETE FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: photo delete FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not remove that photo just now. It is still "
                "showing to buyers, so please try again in a moment."
            )},
        )

    # Same shape as withdraw: 'nothing to do' rather than an error, so a
    # double-tap or a stale page is not a failure the owner has to read.
    return success_envelope({
        "removed": bool(removed),
        "message": (
            "Removed. Buyers are no longer seeing it."
            if removed
            else "That photo is not on your listing."
        ),
    })


@router.post(
    "/connect/raise-hand",
    status_code=http_status.HTTP_201_CREATED,
    summary="Owner signals they would consider offers",
)
async def connect_raise_hand(
    background: BackgroundTasks,
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
    parcel_id: str = Body(...),
    county: str = Body(...),
    # Needed to verify ownership at all. Without a name there is nothing to
    # compare against the assessor's owner of record, and the
    # ownership_verified column is decorative.
    owner_name: Optional[str] = Body(default=None),
    occupancy: Optional[str] = Body(default=None),
    condition: Optional[str] = Body(default=None),
    primary_need: Optional[str] = Body(default=None),
    leaseback_interest: Optional[bool] = Body(default=None),
    buyback_interest: Optional[bool] = Body(default=None),
    earliest_close_date: Optional[str] = Body(default=None),
    preferred_close_date: Optional[str] = Body(default=None),
    contact_preference: Optional[str] = Body(default=None),
    contact_restrictions: Optional[str] = Body(default=None),
    # Whether a buyer may see the house, and on what terms. An investor who
    # cannot view a property discounts heavily or walks, so an owner willing
    # to allow access is worth materially more — and had no way to say so.
    # 'photos_only' exists deliberately: a straight yes/no forces an owner
    # ashamed of the condition into "no", which reads to a buyer as something
    # being hidden rather than as "not yet".
    viewing_access: Optional[str] = Body(default=None),
) -> dict[str, Any]:
    """Create the listing.

    NOTE what is NOT accepted: asking_price and description. Pricing is
    exactly what a distressed owner does not know and exactly what gets them
    taken advantage of — the offers set the price. Photos likewise: nobody
    photographs a house they are ashamed of.

    `primary_need` is the field that matters most. Nobody asks it today, and
    it is where value is being destroyed: an owner who would take 15% less
    for a 60-day leaseback has no way to say so, and the buyer who would
    happily agree never hears it.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )

    county = county.strip().lower()

    # The parcel must exist in core.parcels — marketplace.listings FKs to it.
    # Both value columns are read here: core.parcels carries
    # estimated_market_value for the county-direct loaders (hennepin, dakota,
    # ramsey, washington, olmsted, fillmore) and emv_total for the MNGAC ones
    # (anoka, wabasha). Hennepin has 29,522 rows in one and 443,610 in the
    # other, so reading only one of them is how at_stake came back null for
    # ~95% of Hennepin owners.
    try:
        pr = (
            core_table("parcels")
            .select("parcel_id, address, city, "
                    "estimated_market_value, emv_total")
            .eq("parcel_id", parcel_id)
            .eq("county_code", county)
            .limit(1)
            .execute()
        )
        parcel = (pr.data or [None])[0]
    except Exception as e:
        logger.warning("raise-hand: parcel lookup failed",
                       error_type=type(e).__name__)
        parcel = None

    if parcel is None:
        raise HTTPException(
            status_code=http_status.HTTP_404_NOT_FOUND,
            detail={"message": "We do not have a record for that property."},
        )

    # A '<COUNTY>-FC-*' parcel is a placeholder created by a foreclosure
    # notice rather than by a parcel loader. Rejecting all of them was wrong
    # and stranded real owners.
    #
    # In a COVERED county the synthetic duplicates a real assessor parcel, and
    # listing against the placeholder loses the assessed value — that is the
    # harm the original guard existed to prevent, and it still applies.
    #
    # OUTSTATE the synthetic is the ONLY record. 136 of 141 such parcels
    # across 33 counties carry a live redemption window, 134 of them with a
    # county-STATED expiry date — a better provenance than Dakota or Anoka,
    # both of which publish no period at all. Refusing those owners told
    # someone we had just shown a real deadline to that we had no record of
    # them, after they had answered seven questions and signed in.
    #
    # So the test is not "is this synthetic" but "does a real parcel exist for
    # this address in this county". Filtering happens in Python rather than in
    # the query: a NOT-LIKE through the client is easy to get subtly wrong,
    # and this is a handful of rows.
    if "-FC-" in parcel_id:
        real_sibling = None
        if parcel.get("address"):
            try:
                sr = (
                    core_table("parcels")
                    .select("parcel_id")
                    .eq("county_code", county)
                    .eq("address", parcel["address"])
                    .limit(20)
                    .execute()
                )
                real_sibling = next(
                    (r for r in (sr.data or [])
                     if "-FC-" not in str(r.get("parcel_id", ""))),
                    None,
                )
            except Exception as e:
                # Fail OPEN, deliberately. If this check cannot run we accept
                # the hand-raise: a duplicate listing is recoverable, turning
                # away a distressed owner is not.
                logger.warning("raise-hand: sibling parcel check failed",
                               error_type=type(e).__name__)
                real_sibling = None

        if real_sibling is not None:
            raise HTTPException(
                status_code=http_status.HTTP_409_CONFLICT,
                detail={"message": (
                    "There are two records for that address. Please go back "
                    "and choose the other one so your property's assessed "
                    "value is attached to your listing."
                )},
            )

    # Capture the assessed value AS IT STOOD when the owner raised their hand,
    # rather than joining to core.parcels at read time.
    #
    # A listing is a record of what was represented, and it has to stay
    # stable. A reassessment or a loader fix months from now must not silently
    # restate what this owner was shown — and an outstate listing must not
    # spontaneously acquire a valuation the day its county is onboarded.
    #
    # The source column is what makes a null self-explaining: 'none_published'
    # means we looked and the county publishes nothing, which is a different
    # fact from a column nobody has filled in yet.
    assessed_value = parcel.get("estimated_market_value")
    assessed_source = "estimated_market_value"
    if assessed_value is None:
        assessed_value = parcel.get("emv_total")
        assessed_source = "emv_total"
    if assessed_value is None:
        assessed_source = "none_published"

    # Ownership check against the assessor roll.
    #
    # NEVER a rejection gate. Trusts, estates, spouses not on title and recent
    # transfers are all common, and estates are among the best opportunities
    # on the platform. A mismatch goes to manual review, never to a closed
    # door.
    #
    # What is RECORDED here matters as much as the verdict. A single mutating
    # flag collapsed five different situations into 'manual_review', so nobody
    # working that queue could tell "this name did not match" from "this
    # county publishes no owner data at all". The latter is not a red flag —
    # it is 286,074 parcels in Dakota and Washington, both of which have ZERO
    # rows in core.owners, plus every outstate parcel. Roughly a third of all
    # coverage would sit in a review queue for no reason.
    #
    # So we store the evidence: what the owner typed, what it was compared
    # against, the basis of the comparison, and when. The verdict becomes
    # derivable rather than being a lone flag that overwrites itself.
    verified: Optional[str] = None
    check_basis: Optional[str] = None
    name_on_record: Optional[str] = None

    if not owner_name:
        # No name supplied. This happens on EDIT — an owner correcting their
        # occupancy has no reason to retype their name.
        #
        # NOTHING is written. All four evidence columns are left out of the
        # payload, so they continue to describe, as a set, the one submission
        # where a comparison actually happened.
        #
        # ownership_verified is preserved rather than downgraded. An earlier
        # version sent 'unverified' here, silently destroying a verification
        # the owner had already earned and, in the other direction, offering a
        # way to launder a mismatch by resubmitting blank. Preservation is
        # symmetric — 'manual_review' is equally sticky — so nothing can be
        # laundered. DO NOT REVERSE THIS.
        #
        # WHY NO BASIS EITHER (2026-08-04). This branch used to set
        # check_basis = 'no_name_given'. That column is overwritten on every
        # submission while the verdict is sticky, so the pair desynchronised:
        # listing 76c17739 carried a 'verified' verdict from 07-31 beside a
        # 'no_name_given' basis from 08-02, and was read three times over
        # three days as a writer stamping 'verified' without a check. No
        # writer ever did. Worse, `ownership_checked_at` below is guarded on
        # `if check_basis`, and 'no_name_given' is truthy — so the row
        # asserted a check had run at a moment when nothing was compared.
        #
        # 'no_name_given' was never evidence about ownership in any case. It
        # is a fact about a form submission, and filing it in the evidence
        # block is what broke the set.
        #
        # The cost is one lost distinction: a first-ever submission with no
        # name now leaves all four NULL, indistinguishable from the
        # lookup-failure path below. That is recoverable from the logs, and a
        # column that lies is worse than one that is silent.
        pass
    else:
        try:
            ow = (
                core_table("owners")
                .select("owner_name, is_current, ownership_end_date")
                .eq("parcel_id", parcel_id)
                .limit(25)
                .execute()
            )
            rows = [r for r in (ow.data or []) if r.get("owner_name")]

            if not rows:
                # Nothing to compare against. core.owners has no county_code
                # and is joined by parcel_id alone, so this is simply "this
                # parcel has no owner projection" — true for all of Dakota and
                # Washington and for every -FC- synthetic.
                check_basis = "no_owner_data_for_county"
                verified = "manual_review"
            else:
                # Surname match on uppercase tokens. Deliberately loose: the
                # assessor writes 'JOHN GOETTE', an owner may type 'John R.
                # Goette' or 'Goette, John'. Requiring an exact string would
                # fail almost everyone.
                claimed = set(
                    t.strip(",.") for t in owner_name.upper().split()
                    if len(t.strip(",.")) > 2
                )

                def _tokens(name: str) -> set[str]:
                    return set(t for t in str(name).upper().split() if len(t) > 2)

                current_hit = next(
                    (r for r in rows
                     if r.get("is_current") and (_tokens(r["owner_name"]) & claimed)),
                    None,
                )
                former_hit = next(
                    (r for r in rows
                     if not r.get("is_current") and (_tokens(r["owner_name"]) & claimed)),
                    None,
                )

                if current_hit is not None:
                    check_basis = "matched_current_owner"
                    verified = "verified"
                    name_on_record = str(current_hit["owner_name"])
                elif former_hit is not None:
                    # A FORMER owner is a real signal, not a failure. Estates
                    # and recent transfers land here, and the runbook is
                    # explicit that estates are among the best opportunities.
                    # Reviewed by a human, not rejected.
                    check_basis = "matched_former_owner"
                    verified = "manual_review"
                    name_on_record = str(former_hit["owner_name"])
                else:
                    check_basis = "no_match"
                    verified = "manual_review"
                    name_on_record = str(rows[0]["owner_name"])
        except Exception as e:
            # The check could not RUN. That is not evidence about this person,
            # so no basis is recorded and the existing verdict is preserved by
            # omitting ownership_verified below.
            logger.warning("raise-hand: owner lookup failed",
                           error_type=type(e).__name__)
            check_basis = None
            verified = None

    row: dict[str, Any] = {
        "parcel_id": parcel_id,
        # ADDED 2026-12-06 (Task 277): never written before, so every listing
        # had county_code NULL. See create_listing's allow-list.
        "county_code": county,
        "user_id": owner_id,
        "status": "active",
        "occupancy": occupancy,
        "condition": condition,
        "primary_need": primary_need,
        "leaseback_interest": leaseback_interest,
        "buyback_interest": buyback_interest,
        "earliest_close_date": earliest_close_date,
        "preferred_close_date": preferred_close_date,
        "contact_preference": contact_preference,
        "contact_restrictions": contact_restrictions,
        "viewing_access": viewing_access,
        "assessed_value_at_listing": assessed_value,
        "assessed_value_source": assessed_source,
        "assessed_value_captured_at": datetime.now(timezone.utc).isoformat(),
        "ownership_verified": verified,
        # The evidence behind the verdict. owner_name_submitted is what the
        # owner typed — until now it was used once and thrown away, so a
        # listing sitting in manual_review gave a reviewer nothing to review
        # with.
        "owner_name_submitted": owner_name or None,
        "owner_name_on_record": name_on_record,
        "ownership_check_basis": check_basis,
        "ownership_checked_at": (
            datetime.now(timezone.utc).isoformat() if check_basis else None
        ),
    }
    # `is not None` drops any key we deliberately left unset. That is the
    # mechanism that PRESERVES an existing verdict: create_listing only
    # updates columns present in the payload, so omitting ownership_verified
    # on a no-name edit leaves the earlier result intact rather than silently
    # downgrading a verification the owner already earned.
    row = {k: v for k, v in row.items() if v is not None}

    listing_id = create_listing(owner_id, row)
    if listing_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail={"message": (
                "We could not save that. If you have already raised your "
                "hand on this property, it is on file."
            )},
        )

    logger.info("raise-hand created", county=county,
                verified=verified or "unchanged", basis=check_basis)

    # Staff alert (Task 277): the moment an owner raises a hand, Govire
    # staff get the property, the deal numbers and the owner's contact so it
    # can go to investors the same day. Background task -- runs after the
    # response, cannot slow or break the owner's save.
    background.add_task(notify_raise_hand, listing_id, county)

    # Confirmation email. AFTER the listing is committed and deliberately
    # unable to affect what the owner is told: the listing_id above is the
    # thing that matters, and an owner whose property is safely on file must
    # not see an error because Resend was slow.
    #
    # send_listing_confirmation never raises, but this is belt and braces —
    # it is called from the request path, so an unexpected failure here would
    # turn a successful save into a 500 and the owner would resubmit, which
    # the upsert would absorb but which would look to them like it had not
    # worked the first time.
    try:
        await send_listing_confirmation(
            owner_id,
            address=parcel.get("address"),
            city=parcel.get("city"),
        )
    except Exception as e:  # pragma: no cover - defensive
        print(f"[connect] CONFIRMATION EMAIL FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: confirmation email raised",
                     error_type=type(e).__name__, error=str(e)[:400])

    return success_envelope({
        "listing_id": listing_id,
        "status": "active",
        "ownership_verified": verified,
        "message": (
            "On file. You are not committed to anything and you can withdraw "
            "at any time. We will show you any offers that come in — nobody "
            "gets your address or contact details until you choose to open "
            "one."
        ),
    })

# ============================================================
# OFFERS — reading them, and answering them
# ============================================================
#
# Until 2026-08-02 the loop dead-ended here. An offer arrived, the owner was
# emailed, they opened /connect/me — and could do nothing. /connect/me
# returned an offer COUNT and no way to read the terms; nothing anywhere
# accepted or declined. That is worse than no offer at all, because the owner
# has been told something is waiting for them.


@router.get(
    "/connect/offers",
    status_code=http_status.HTTP_200_OK,
    summary="Offers on the caller's own properties",
)
async def connect_offers(
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
) -> dict[str, Any]:
    """Every offer on every property this owner holds.

    Session-scoped through listings.user_id — offer ids are never accepted as
    input, so nothing here can be probed.

    The owner sees the full terms: amount, closing date, financing,
    preapproval, contingencies, expiry and the buyer's own notes. They do NOT
    see who the buyer is. Identity disclosure is progressive and belongs to
    the deal room; the buyer cannot identify the property either, which is the
    same wall from the other side.

    An empty list is a normal state, not an error — most owners have no offers
    most of the time, and 'none yet' is information.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link to see your offers."},
        )

    try:
        offers = get_offers_for_owner(owner_id)
    except Exception:
        # get_offers_for_owner raises rather than returning [], so a failure
        # never reaches an owner as "no offers" — which they would reasonably
        # read as the buyer having withdrawn.
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not load your offers just now. Nothing has changed "
                "— please try again in a moment."
            )},
        )

    # Dates, timestamps and Decimal amounts are not JSON-serialisable as-is.
    out: list[dict[str, Any]] = []
    for row in offers:
        item: dict[str, Any] = {}
        for key, value in row.items():
            if hasattr(value, "isoformat"):
                item[key] = str(value)
            elif isinstance(value, Decimal):
                item[key] = float(value)
            else:
                item[key] = value
        item["id"] = str(item["id"])
        item["listing_id"] = str(item["listing_id"])
        out.append(item)

    return success_envelope({
        "count": len(out),
        "offers": out,
    })


@router.post(
    "/connect/offers/{offer_id}/respond",
    status_code=http_status.HTTP_200_OK,
    summary="Accept or decline an offer on the caller's own property",
)
async def connect_respond_to_offer(
    offer_id: str,
    decision: str = Body(..., embed=True),
    x_connect_session: Optional[str] = Header(default=None, alias="X-Connect-Session"),
) -> dict[str, Any]:
    """Answer one offer.

    POST, not PATCH. CORS in src/main.py allows only GET, POST, HEAD and
    OPTIONS, so a PATCH is rejected at preflight with no status code and
    nothing in the server logs — a silent failure in front of someone
    answering an offer on their house.

    Only 'accepted' and 'declined' are owner decisions. 'withdrawn' belongs to
    the buyer and 'expired' to a scheduled job; neither is reachable here.

    Accepting does NOT close the listing or touch competing offers. Nothing
    yet notifies the other buyers, and silently killing their offers with no
    word to anyone would be a worse default than leaving the listing live.
    Recording the owner's decision is what this endpoint is for.
    """
    owner_id = owner_from_session(x_connect_session)
    if owner_id is None:
        raise HTTPException(
            status_code=http_status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Sign in with your emailed link first."},
        )

    choice = (decision or "").strip().lower()
    if choice not in ("accepted", "declined"):
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail={"message": "Choose either accept or decline."},
        )

    try:
        row = respond_to_offer(owner_id, offer_id, choice)
    except Exception:
        # respond_to_offer raises only when the UPDATE itself failed. Telling
        # an owner their answer was recorded when it was not would leave them
        # acting on a decision the buyer never received.
        raise HTTPException(
            status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"message": (
                "We could not record that just now. Your answer has NOT been "
                "sent — please try again in a moment."
            )},
        )

    if row is None:
        # Already answered, withdrawn by the buyer, or not theirs. All are
        # 'nothing to do' rather than errors: a double-click or a stale tab.
        # Deliberately NOT a 404, which would let someone probe offer ids to
        # learn which exist.
        return success_envelope({
            "responded": False,
            "message": (
                "That offer is no longer waiting for an answer. Refresh to "
                "see where things stand."
            ),
        })

    logger.info("connect: offer answered", decision=choice)

    # Tell the buyer. AFTER the UPDATE has committed and unable to affect the
    # response: the owner's decision stands whatever happens to the email, and
    # an owner must not see an error because Resend was slow.
    #
    # send_offer_response_notification never raises; this wrap is belt and
    # braces for the same reason the raise-hand confirmation has one.
    #
    # Silence toward the buyer is NOT the safe default here, which is the
    # opposite of the usual instinct. A buyer who offered a quarter of a
    # million on a real house and hears nothing goes looking for the owner —
    # the disintermediation the whole redaction design exists to prevent. The
    # email is what keeps them inside the channel, and it explicitly asks them
    # not to approach the owner directly.
    notified = False
    try:
        notified = await send_offer_response_notification(offer_id)
    except Exception as e:  # pragma: no cover - defensive
        print(f"[connect] OFFER RESPONSE EMAIL FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: offer response email raised",
                     error_type=type(e).__name__, error=str(e)[:400])

    # The owner's message claims the buyer was told ONLY when they actually
    # were. `notified` is the sender's own return value, not an assumption.
    # This is the "verified buyers" lesson from earlier today: never put a
    # claim on a screen that no code performed.
    if choice == "accepted":
        told = ("The buyer has been told. " if notified
                else "We are letting the buyer know. ")
        message = (
            f"Your answer is recorded. {told}Nothing is binding until you "
            "both sign a purchase agreement, and you are free to take advice "
            "before you do. We will be in touch about next steps."
        )
    else:
        told = ("The buyer has been told. " if notified
                else "We are letting the buyer know. ")
        message = (
            f"Declined, and recorded. {told}Your property is still listed, "
            "and other buyers can still make offers."
        )

    return success_envelope({
        "responded": True,
        "offer_id": str(row["id"]),
        "status": row["status"],
        "message": message,
    })


__all__ = ["router"]
