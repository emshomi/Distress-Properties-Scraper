"""
Magic-link authentication for Govire Connect owners.

Passwordless, and deliberately separate from every other identity system in
the codebase.

=== WHY NOT app_auth.users ===
That table is investor-shaped: password_hash NOT NULL, tier NOT NULL,
subscription_status NOT NULL, plus failed_login_count and locked_until.
Three problems for a homeowner in foreclosure:

  * A required password is friction at exactly the wrong moment. Owners
    vanish for weeks and come back; a forgotten-password wall between them
    and offers waiting for them loses them entirely.
  * Assigning them a `tier` and `subscription_status` invites something
    downstream to gate them by it. They are the supply side, not a customer.
  * Login-lockout fields are built for repeated attempts on a paid account.
    Wrong model for someone who visits twice.

marketplace.owners is the identity instead: email or phone, a hashed
one-time token, nothing else required.

=== WHY NOT SUPABASE AUTH ===
auth.users has ZERO rows — Govire has never used it. marketplace.listings
originally FK'd to it, which is why that table could never hold a row (fixed
2026-07-29). Every RLS policy on the marketplace schema keyed on auth.uid(),
which returns NULL for us, so those policies matched nothing while appearing
to protect owner data. They were dropped; authorization happens here, the
same way properties.py enforces tier in Python.

=== WHY DIRECT POSTGRES AND NOT POSTGREST ===
Rewritten 2026-07-29. The marketplace schema is RLS-enabled with NO policies
and no grants to anon/authenticated — service-role only by design. PostgREST
therefore buys nothing here and adds four independent failure modes: schema
exposure, per-table exposure, the PostgREST schema cache, and Content-Profile
/ Accept-Profile headers.

All four were hit in one evening. The final state was a correctly created
table, correctly exposed schema with a green tick, correct grants — and a
flat HTTP 406 on even a plain SELECT, while the identical INSERT ran first
try in the SQL editor. Rather than keep debugging a layer that adds no value
for this schema, Connect talks to Postgres directly over DATABASE_URL, the
same way outcome_capture/ already does.

=== TOKEN DESIGN ===
  * 32 bytes from secrets.token_urlsafe — not uuid4, not random.random.
  * Stored as sha256. The plaintext exists only in the email, so a database
    read cannot impersonate an owner.
  * 30-minute expiry on the login link. Long enough to find the email on a
    phone in a difficult moment; short enough to matter.
  * Single use: cleared on verification, so a forwarded or leaked link
    cannot be replayed.
  * 30-day session afterwards. Owners should not have to re-authenticate
    every time they check whether offers have come in.

=== ENUMERATION ===
request_link() returns the same response to the caller whether or not the
address is known. Someone probing addresses to discover who is in
foreclosure learns nothing. A genuine internal failure IS reported, via
internal_error — returning success on a failed insert made a real outage
indistinguishable from normal operation and cost an evening.
"""

from __future__ import annotations

import hashlib
import os
import secrets
from contextlib import contextmanager
from urllib.parse import quote
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Optional

import httpx
import psycopg2
import psycopg2.extras

from src.config import settings
from src.services.email import resend_send
from src.utils.logger import logger


_TOKEN_BYTES = 32
_LINK_TTL_MINUTES = 30
_SESSION_TTL_DAYS = 30



@contextmanager
def pg() -> Iterator[Any]:
    """A Postgres connection with a dict cursor.

    Opens per call rather than pooling: Connect's write volume is a handful
    of requests a day, and a short-lived connection cannot go stale between
    them. Revisit if that stops being true.
    """
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError("DATABASE_URL is not set")
    conn = psycopg2.connect(dsn)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_email(email: Optional[str]) -> Optional[str]:
    if not email:
        return None
    e = email.strip().lower()
    return e if "@" in e and len(e) >= 5 else None


def _normalize_phone(phone: Optional[str]) -> Optional[str]:
    """Digits only, then require 10 (US), tolerating a leading 1.

    Owners type phone numbers every imaginable way and a rejected number is
    a lost person.
    """
    if not phone:
        return None
    digits = "".join(c for c in str(phone) if c.isdigit())
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits if len(digits) == 10 else None


# _resend_send MOVED 2026-08-11 to src/services/email.py. It was always
# shared infrastructure — its own docstring said so — and the third caller
# (the saved-search alert job, which runs on the scheduler) must not import
# a private function out of a route module. Aliased so the call sites below
# are unchanged.
_resend_send = resend_send


async def _send_magic_link(
    to_email: str, token: str, next_path: Optional[str] = None
) -> bool:
    """Email the link via Resend. NON-FATAL: a send failure is reported,
    never raised."""
    base = str(getattr(settings, "frontend_origin", None)
               or "https://govire.com").rstrip("/")
    # `next` carries the owner back to where they were. Without it the verify
    # page defaults to /connect and someone who had just filled in the offers
    # form landed on the calculator instead — their answers intact in
    # sessionStorage but invisible, with no obvious way back.
    nxt = f"&next={quote(next_path, safe='/')}" if next_path else ""
    link = f"{base}/connect/verify?token={token}{nxt}"

    body = (
        "Here is your secure link to see your property's redemption "
        "deadline and any offers waiting for you:\n\n"
        f"{link}\n\n"
        "The link works once and expires in 30 minutes. If you did not "
        "request it you can ignore this email — nothing has been shared "
        "with anyone.\n\n"
        "Govire does not buy properties and takes no part of any sale."
    )

    return await _resend_send(to_email, "Your Govire link", body,
                              context="magic_link")


async def send_listing_confirmation(
    owner_id: str,
    address: Optional[str] = None,
    city: Optional[str] = None,
) -> bool:
    """Tell an owner their property is on file. Returns True if sent.

    NON-FATAL and silent on absence. By the time this runs create_listing has
    already returned an id, so the listing exists whatever happens here. An
    owner with no email address is a SKIP, not an error: `email` is nullable
    and phone signup writes a row that SMS cannot yet deliver to, so a
    phone-only owner is reachable by nothing and must not raise.

    Deliberately does NOT say "we will email you when an offer arrives".
    Nothing sends that yet. /connect/me already makes that promise on screen
    and it is the next thing to build — repeating it here would double the
    number of places we owe someone a message we cannot send.

    Deliberately does NOT say "verified buyers", which is what this said
    until 2026-08-02. "Verified" meant nothing more than holding a basic
    subscription. To an owner in foreclosure it implies vetting Govire does
    not perform, and it is the kind of claim someone relies on when deciding
    whether to trust the offer that follows.

    It was not replaced with "subscribers" or "paid buyers" either. _OFFER_TIERS
    in middleware/investor.py is explicitly a candidate for adding "free" if
    the buy side stays empty — a one-line config change that would silently
    falsify every email already delivered. An email cannot be recalled, so it
    may only carry claims that a later config flag cannot turn into a lie.

    What buyers actually see is stated instead: county, a value band, a
    timing window. That is the reassurance "verified" was standing in for,
    and unlike "verified" it is enforced in code (routes/marketplace.py).
    Note it slightly OVERSTATES what reaches a buyer — the value band and the
    timing window each render only when the source data exists. Erring that
    way understates the owner's privacy rather than overstating it, which is
    the only safe direction for this sentence.

    Says nothing about the 72-hour minimum on offer expiry, true and enforced
    though it is. Mentioning a response window implies the owner can respond,
    and nothing accepts, declines or opens a conversation yet. That is the
    same defect as "verified buyers" in a different coat: an email asserting
    a capability the product does not have. It belongs here once
    POST /connect/offers/{id}/respond exists, and not before.

    The subject line names no distress. An email subject is visible on a lock
    screen to whoever is standing there, and an owner in foreclosure has not
    necessarily told the people around them.
    """
    try:
        with pg() as cur:
            cur.execute(
                "SELECT email FROM marketplace.owners WHERE id = %s LIMIT 1",
                (owner_id,),
            )
            row = cur.fetchone()
    except Exception as e:
        logger.error("connect: confirmation email — owner lookup FAILED",
                     error_type=type(e).__name__, error=str(e)[:400])
        return False

    to_email = _normalize_email(row["email"]) if row else None
    if not to_email:
        # Not an error worth alarming on: this is the phone-only case.
        logger.info("connect: confirmation email skipped, no address on owner")
        return False

    base = str(getattr(settings, "frontend_origin", None)
               or "https://govire.com").rstrip("/")

    # Worded to be true whether this was a first submission or an edit. The
    # route upserts and cannot cheaply tell the difference, and guessing
    # wrong in an email is worse than in a heading — the owner cannot see the
    # screen that would have corrected it.
    where = " · ".join(p for p in (address, city) if p)
    property_line = f"Property: {where}\n\n" if where else ""

    body = (
        "Your property is on file with Govire.\n\n"
        f"{property_line}"
        "What this means: buyers using Govire can see that a property is "
        "available and make an offer on it. They are shown your county, a "
        "value range and a rough timeframe — nothing more. They do not have "
        "your address, your name or your contact details, and nobody gets "
        "them unless you choose to open an offer.\n\n"
        "You are not committed to anything. You can change your answers or "
        "withdraw at any time here:\n\n"
        f"{base}/connect/me\n\n"
        "Govire does not buy properties, is not your agent, and takes no "
        "part of any sale."
    )

    return await _resend_send(
        to_email, "Your property is on file with Govire", body,
        context="listing_confirmation",
    )


async def request_link(
    email: Optional[str] = None,
    phone: Optional[str] = None,
    next_path: Optional[str] = None,
) -> dict[str, Any]:
    """Create or find an owner, mint a one-time token, and email the link."""
    norm_email = _normalize_email(email)
    norm_phone = _normalize_phone(phone)
    if not norm_email and not norm_phone:
        return {"sent": False, "reason": "invalid_contact"}

    token = secrets.token_urlsafe(_TOKEN_BYTES)
    expires = _now() + timedelta(minutes=_LINK_TTL_MINUTES)

    try:
        with pg() as cur:
            if norm_email:
                cur.execute(
                    "SELECT id FROM marketplace.owners "
                    "WHERE lower(email) = %s LIMIT 1",
                    (norm_email,),
                )
            else:
                cur.execute(
                    "SELECT id FROM marketplace.owners "
                    "WHERE phone = %s LIMIT 1",
                    (norm_phone,),
                )
            existing = cur.fetchone()

            if existing:
                cur.execute(
                    """
                    UPDATE marketplace.owners
                    SET login_token_hash = %s,
                        login_token_expires_at = %s,
                        last_seen_at = now()
                    WHERE id = %s
                    """,
                    (_hash(token), expires, existing["id"]),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO marketplace.owners
                        (email, phone, login_token_hash,
                         login_token_expires_at, last_seen_at)
                    VALUES (%s, %s, %s, %s, now())
                    RETURNING id
                    """,
                    (norm_email, norm_phone, _hash(token), expires),
                )
                cur.fetchone()
    except Exception as e:
        # print(), not logger. The structured logger emitted BLANK LINES to
        # Railway on 2026-07-29, which is why five hypotheses were guessed
        # instead of one error being read. A diagnostic that cannot be read
        # is worse than none: it creates the impression of visibility.
        print(f"[connect] OWNER UPSERT FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: owner upsert FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        return {
            "sent": False,
            "channel": "email" if norm_email else "sms",
            "internal_error": True,
        }

    if norm_email:
        ok = await _send_magic_link(norm_email, token, next_path)
        logger.info("connect: magic link requested", delivered=ok)
        if not ok:
            # The owner row and token exist, but the link never reached them.
            # Saying "sent" here would leave someone waiting for an email
            # that is not coming.
            return {"sent": False, "channel": "email", "internal_error": True}
    else:
        # SMS is not wired. The row and token exist, so adding a sender later
        # needs no schema change — but phone-only signup does not work yet.
        logger.info("connect: magic link requested for phone; SMS not wired")

    return {"sent": True, "channel": "email" if norm_email else "sms"}


def verify_link(token: str) -> Optional[dict[str, Any]]:
    """Consume a magic-link token. Returns {owner_id, session_token} or None."""
    if not token or len(token) < 20:
        return None
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT id, login_token_expires_at, email_verified
                FROM marketplace.owners
                WHERE login_token_hash = %s
                LIMIT 1
                """,
                (_hash(token),),
            )
            row = cur.fetchone()
            if not row:
                return None
            expires = row.get("login_token_expires_at")
            if not expires or expires < _now():
                logger.info("connect: magic link expired or already used")
                return None

            session = secrets.token_urlsafe(_TOKEN_BYTES)
            cur.execute(
                """
                UPDATE marketplace.owners
                SET login_token_hash = NULL,        -- single use
                    login_token_expires_at = NULL,
                    session_token_hash = %s,
                    session_expires_at = %s,
                    email_verified = true,
                    last_seen_at = now()
                WHERE id = %s
                """,
                (_hash(session),
                 _now() + timedelta(days=_SESSION_TTL_DAYS),
                 row["id"]),
            )
            # first_signin: this is the owner's first verified sign-in (a new
            # sign-up). connect_verify uses it to alert staff (Task 277).
            return {"owner_id": str(row["id"]), "session_token": session,
                    "first_signin": not bool(row.get("email_verified"))}
    except Exception as e:
        logger.error("connect: verify FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        return None


def owner_from_session(session_token: Optional[str]) -> Optional[str]:
    """Resolve a session token to an owner id, or None.

    This is the authorization check for every owner-side write — it replaces
    what RLS would have done via auth.uid(). See the module docstring.
    """
    if not session_token or len(session_token) < 20:
        return None
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT id
                FROM marketplace.owners
                WHERE session_token_hash = %s
                  AND session_expires_at > now()
                LIMIT 1
                """,
                (_hash(session_token),),
            )
            row = cur.fetchone()
            return str(row["id"]) if row else None
    except Exception as e:
        logger.error("connect: session lookup FAILED",
                     error_type=type(e).__name__, error=str(e)[:400])
        return None


def create_listing(owner_id: str, fields: dict[str, Any]) -> Optional[str]:
    """Create OR UPDATE the owner's active listing on a parcel. Returns the
    id, or None on failure.

    UPSERT, not a plain insert. There is no separate edit screen: an owner
    whose circumstances change — the tenant moves out, they decide a
    leaseback would work after all — has the offers form and nothing else.
    Before this, resubmitting produced a SECOND active listing that
    contradicted the first, and an investor had no way to tell which was
    current. Two such rows existed on parcel 0911821120148 on 2026-07-30.

    The partial unique index `listings_one_active_per_owner_parcel`
    (parcel_id, user_id) WHERE status = 'active' is what makes the conflict
    target work. The WHERE clause below must match that predicate exactly or
    Postgres cannot infer the index and raises. Partial by design: a
    withdrawn listing from six months ago must not block an owner from
    raising their hand again.

    Only the columns actually supplied are updated. An omitted field keeps
    its previous value rather than being nulled — otherwise a half-completed
    resubmission would silently erase answers the owner gave earlier.

    Column allow-list is explicit: asking_price, description and photos are
    NOT accepted. Pricing is exactly what a distressed owner does not know
    and exactly what gets them taken advantage of — the offers set the
    price. And nobody photographs a house they are ashamed of.
    """
    allowed = (
        # county_code ADDED 2026-12-06 (Task 277). It was never in this list
        # and raise-hand never sent it, so EVERY listing was written with
        # county_code NULL -- the root cause noted 2026-09-18 and still live
        # (listing on 8115 109th Pl N, Champlin, 2026-10-01). Parcel ids are
        # not unique statewide, so a listing without its county cannot be
        # joined back to its property reliably.
        "county_code",
        "parcel_id", "status", "occupancy", "condition", "primary_need",
        "leaseback_interest", "buyback_interest", "earliest_close_date",
        "preferred_close_date", "contact_preference", "contact_restrictions",
        # Whether a buyer may see the house, and on what terms. Investors
        # who cannot view a property either discount heavily or walk, so an
        # owner willing to allow access is worth materially more to them —
        # and had no way to say so. Kept separate from occupancy: a vacant
        # house can take a lockbox, a tenant-occupied one cannot guarantee
        # entry, and an owner living there may need notice.
        "viewing_access",
        # The assessed value AS IT STOOD when the owner raised their hand,
        # plus which of core.parcels' two value columns it came from and when
        # it was read. Captured rather than joined at read time: a listing is
        # a record of what was represented, so a later reassessment or loader
        # fix must not silently restate it, and an outstate listing must not
        # spontaneously acquire a valuation the day its county is onboarded.
        "assessed_value_at_listing",
        "assessed_value_source",
        "assessed_value_captured_at",
        # The evidence behind the ownership verdict: what the owner typed,
        # what it was compared against, the basis of the comparison, and when.
        # A single mutating flag collapsed five different situations into
        # 'manual_review' — most importantly it could not distinguish "this
        # name did not match" from "this county publishes no owner data at
        # all", which is true of Dakota and Washington (286,074 parcels, zero
        # rows in core.owners) and of every outstate synthetic.
        "owner_name_submitted",
        "owner_name_on_record",
        "ownership_check_basis",
        "ownership_checked_at",
        "ownership_verified",
    )
    cols = ["user_id"]
    vals: list[Any] = [owner_id]
    for key in allowed:
        # `is not None`, NOT truthiness. leaseback_interest=False means "no,
        # I do not want a leaseback" — real information an investor needs.
        # A truthiness test would silently discard it along with every other
        # deliberate 'no'.
        if key in fields and fields[key] is not None:
            cols.append(key)
            vals.append(fields[key])

    # The conflict target columns are never self-assigned in the SET clause.
    updatable = [c for c in cols if c not in ("user_id", "parcel_id")]
    set_sql = ", ".join(f"{c} = EXCLUDED.{c}" for c in updatable)
    set_sql = f"{set_sql}, updated_at = now()" if set_sql else "updated_at = now()"

    placeholders = ", ".join(["%s"] * len(vals))
    col_sql = ", ".join(cols)
    try:
        with pg() as cur:
            cur.execute(
                f"INSERT INTO marketplace.listings ({col_sql}) "
                f"VALUES ({placeholders}) "
                f"ON CONFLICT (parcel_id, user_id) WHERE status = 'active' "
                f"DO UPDATE SET {set_sql} "
                f"RETURNING id",
                vals,
            )
            row = cur.fetchone()
            return str(row["id"]) if row else None
    except Exception as e:
        # print(), not just logger. The structured logger emitted BLANK LINES
        # to Railway on 2026-07-29, so it cannot be the only diagnostic path.
        print(f"[connect] LISTING UPSERT FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: listing upsert FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        # Returns None, never the exception text. An earlier version returned
        # f"ERROR::{...}" so the reason would reach the browser while Railway
        # logs were unreadable — but the caller only tests `is None`, so that
        # string passed as a valid listing_id and the owner was told "You are
        # on file" when nothing had been saved.
        return None


# ---------------------------------------------------------------------------
# Owner-reported properties — marketplace.self_reported
#
# An owner whose county Govire does not yet cover reaches /connect, types the
# address on the notice in their hand, and is told "we do not have a record".
# Before 2026-09-17 that was the end of the road. Now they can tell us about
# the property themselves. It lands in its own table, NOT in core.parcels and
# NOT in marketplace.listings: the spine every view joins to stays clean, and
# nothing typed by a user is ever indistinguishable from a county record.
# See PLAN_owner_reported_listings.md for the reasoning.
#
# review_status starts 'pending'. A human flips it to 'live' (visible to
# buyers) or 'rejected'; when the county is onboarded and the address matches
# a real parcel, a job promotes it to a marketplace.listings row and records
# the id here. Nothing here is ever shown as a deadline: the sale date is
# what the owner stated, and is labelled as such.
# ---------------------------------------------------------------------------

_SELF_REPORT_ALLOWED = (
    "address", "city", "county", "owner_name", "situation", "amount_owed",
    "event_date", "tax_years_delinquent",
    "occupancy", "condition", "primary_need", "leaseback_interest",
    "buyback_interest", "viewing_access", "earliest_close_date",
    "preferred_close_date", "contact_preference", "contact_restrictions",
    "assessed_value_stated",
)


def create_self_report(owner_id: str, fields: dict[str, Any]) -> Optional[str]:
    """Create OR UPDATE the owner's open self-report for an address.

    Same shape as create_listing: resubmitting must not produce a second
    contradictory row. There is no unique index to lean on here (the address
    is free text), so the open row is looked up by owner + normalised
    address and updated in place; otherwise a new row is inserted. Only
    supplied (non-None) fields are written on update, so a partial
    resubmission never erases earlier answers.
    """
    cols: list[str] = []
    vals: list[Any] = []
    for key in _SELF_REPORT_ALLOWED:
        if key in fields and fields[key] is not None:
            cols.append(key)
            vals.append(fields[key])
    if "address" not in cols:
        return None

    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT id FROM marketplace.self_reported
                 WHERE user_id = %s
                   AND lower(regexp_replace(address, '\\s+', ' ', 'g'))
                     = lower(regexp_replace(%s, '\\s+', ' ', 'g'))
                   AND review_status IN ('pending', 'live')
                 ORDER BY created_at DESC
                 LIMIT 1
                """,
                (owner_id, fields["address"]),
            )
            existing = cur.fetchone()
            if existing:
                set_sql = ", ".join(f"{c} = %s" for c in cols)
                cur.execute(
                    f"UPDATE marketplace.self_reported "
                    f"SET {set_sql}, updated_at = now() "
                    f"WHERE id = %s RETURNING id",
                    vals + [existing["id"]],
                )
            else:
                col_sql = ", ".join(["user_id"] + cols)
                placeholders = ", ".join(["%s"] * (len(vals) + 1))
                cur.execute(
                    f"INSERT INTO marketplace.self_reported ({col_sql}) "
                    f"VALUES ({placeholders}) RETURNING id",
                    [owner_id] + vals,
                )
            row = cur.fetchone()
            return str(row["id"]) if row else None
    except Exception as e:
        print(f"[connect] SELF-REPORT WRITE FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: self-report write FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        return None


def get_self_reports(owner_id: str) -> list[dict[str, Any]]:
    """Every self-reported property for this owner, newest first.

    Raises on failure, like get_owner_dashboard, for the same reason: an
    owner shown 'nothing on file' when the read failed would conclude their
    report was deleted.
    """
    with pg() as cur:
        cur.execute(
            """
            SELECT r.id, r.address, r.city, r.county, r.owner_name, r.situation,
                   r.amount_owed, r.event_date, r.tax_years_delinquent,
                   r.occupancy, r.condition, r.primary_need, r.leaseback_interest,
                   r.buyback_interest, r.viewing_access, r.earliest_close_date,
                   r.preferred_close_date, r.contact_preference,
                   r.contact_restrictions, r.assessed_value_stated,
                   r.review_status, r.reviewed_at, r.promoted_listing_id,
                   r.matched_county_code, r.matched_parcel_id,
                   r.ownership_verified, r.ownership_check_basis,
                   r.created_at, r.updated_at,
                   -- Same single-round-trip rule as get_owner_dashboard.
                   COALESCE((
                     SELECT json_agg(ph ORDER BY ph.is_primary DESC,
                                                ph.display_order ASC,
                                                ph.uploaded_at ASC)
                       FROM (SELECT id, self_report_id, storage_path, caption,
                                    display_order, is_primary, uploaded_at
                               FROM marketplace.listing_photos
                              WHERE self_report_id = r.id) ph
                   ), '[]'::json) AS photos
              FROM marketplace.self_reported r
             WHERE r.user_id = %s
             ORDER BY r.created_at DESC
            """,
            (owner_id,),
        )
        rows = [dict(r) for r in (cur.fetchall() or [])]
    try:
        base, _ = _storage_creds()
    except RuntimeError:
        base = None
    if base:
        for r in rows:
            for ph in (r.get("photos") or []):
                ph["url"] = f"{base}/storage/v1/object/public/{ph['storage_path']}"
    return rows


def withdraw_self_report(owner_id: str, report_id: str) -> bool:
    """Mark an owner's own self-report withdrawn. Scoped to the owner so a
    guessed id withdraws nothing. Already-promoted rows are left alone — the
    promoted listing has its own withdraw path."""
    try:
        with pg() as cur:
            cur.execute(
                """
                UPDATE marketplace.self_reported
                   SET review_status = 'withdrawn', updated_at = now()
                 WHERE id = %s AND user_id = %s
                   AND review_status IN ('pending', 'live')
                RETURNING id
                """,
                (report_id, owner_id),
            )
            return cur.fetchone() is not None
    except Exception as e:
        print(f"[connect] SELF-REPORT WITHDRAW FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: self-report withdraw FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        return False


def get_active_listing(owner_id: str, parcel_id: str) -> Optional[dict[str, Any]]:
    """The owner's current active listing on a parcel, or None.

    Feeds the pre-filled offers form. An owner returning weeks later should
    see what buyers are currently being told about their home and change
    what they want to change — not face a blank form whose submission
    silently overwrites answers they no longer remember giving.

    Deliberately scoped to (owner_id, parcel_id): an owner can only ever
    read back their own listing, so a guessed parcel_id reveals nothing.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT id, parcel_id, occupancy, condition, primary_need,
                       leaseback_interest, buyback_interest,
                       earliest_close_date, preferred_close_date,
                       contact_preference, contact_restrictions,
                       viewing_access,
                       assessed_value_at_listing, assessed_value_source,
                       assessed_value_captured_at,
                       owner_name_submitted, owner_name_on_record,
                       ownership_check_basis, ownership_checked_at,
                       ownership_verified, status, created_at, updated_at
                FROM marketplace.listings
                WHERE user_id = %s AND parcel_id = %s AND status = 'active'
                LIMIT 1
                """,
                (owner_id, parcel_id),
            )
            row = cur.fetchone()
            return dict(row) if row else None
    except Exception as e:
        print(f"[connect] ACTIVE LISTING READ FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: active listing read FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        return None


def get_owner_dashboard(owner_id: str) -> dict[str, Any]:
    """Everything an owner can see about their own properties.

    This is what makes the hand-raise more than a dead letterbox. Until this
    existed an owner submitted a listing and had no way back in — no page
    showing where things stood, no way to know whether an offer had arrived.
    Someone months from losing their home will not keep checking a website on
    faith.

    PLURAL by design. One listing each is the common case today, but nothing
    stops an owner having two distressed properties, and a page built around
    a single row would silently hide the second.

    Withdrawn and expired listings are returned too, not just active ones. An
    owner who withdrew needs to see that it happened and that nothing is
    being shown to buyers on their behalf.

    The offer count is returned even when it is zero: 'no offers yet' is
    information, and hiding the section entirely reads as a broken page.

    A single round trip. Three sequential queries on a page an anxious person
    reloads is a page that feels broken.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT l.id,
                       l.parcel_id,
                       l.status,
                       l.occupancy,
                       l.condition,
                       l.primary_need,
                       l.leaseback_interest,
                       l.buyback_interest,
                       l.viewing_access,
                       l.contact_restrictions,
                       l.ownership_verified,
                       l.assessed_value_at_listing,
                       l.assessed_value_source,
                       l.assessed_value_captured_at,
                       l.ownership_check_basis,
                       l.ownership_checked_at,
                       l.created_at,
                       l.updated_at,
                       p.address,
                       p.city,
                       p.county_code,
                       r.redemption_expiry_date,
                       r.days_remaining,
                       r.period_source,
                       r.anchor_date,
                       r.anchor_type,
                       r.outcome,
                       (SELECT COUNT(*) FROM marketplace.offers o
                         WHERE o.listing_id = l.id) AS offer_count,
                       -- Photos aggregated in the SAME statement rather than
                       -- fetched per listing. The docstring above promises a
                       -- single round trip because "three sequential queries
                       -- on a page an anxious person reloads is a page that
                       -- feels broken", and N+1 for photos would be worse
                       -- than the three it was written against.
                       --
                       -- COALESCE to an empty array, never NULL: the UI
                       -- distinguishes "no photos yet" from "we could not
                       -- read them", and a NULL arriving as an absent field
                       -- collapses those into one.
                       COALESCE((
                         SELECT json_agg(ph ORDER BY ph.is_primary DESC,
                                                    ph.display_order ASC,
                                                    ph.uploaded_at ASC)
                           FROM (SELECT id, listing_id, storage_path, caption,
                                        display_order, is_primary, uploaded_at
                                   FROM marketplace.listing_photos
                                  WHERE listing_id = l.id) ph
                       ), '[]'::json) AS photos
                FROM marketplace.listings l
                LEFT JOIN core.parcels p
                       ON p.parcel_id = l.parcel_id
                LEFT JOIN outcomes.redemption_current r
                       ON r.parcel_id = l.parcel_id
                      AND r.county_code = p.county_code
                WHERE l.user_id = %s
                ORDER BY l.created_at DESC
                """,
                (owner_id,),
            )
            rows = [dict(r) for r in (cur.fetchall() or [])]
    except Exception as e:
        # print(), not just logger — the structured logger emitted BLANK LINES
        # to Railway on 2026-07-29, so it cannot be the only diagnostic path.
        print(f"[connect] OWNER DASHBOARD READ FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: owner dashboard read FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        # Raise rather than returning an empty list. An owner shown "you have
        # no properties" when the query failed would reasonably conclude their
        # listing had been deleted.
        raise

    # The public URL is composed HERE rather than stored, so a bucket move or
    # a project change does not require rewriting every row. storage_path is
    # the durable value; the URL is derived from it.
    #
    # A missing credential degrades to rows without URLs rather than raising:
    # an owner whose photos cannot be linked should still see their deadline,
    # their offers and their listing status. The photos are the least
    # important thing on this page.
    try:
        base, _ = _storage_creds()
    except RuntimeError:
        base = None
    if base:
        for r in rows:
            for ph in (r.get("photos") or []):
                ph["url"] = (
                    f"{base}/storage/v1/object/public/{ph['storage_path']}"
                )

    return {"listings": rows, "count": len(rows)}


def withdraw_listing(owner_id: str, listing_id: str) -> Optional[dict[str, Any]]:
    """Stop showing a listing to buyers. Returns the updated row, or None.

    The offers form has always told owners they can withdraw at any time, and
    until now nothing anywhere could do it — a promise the product did not
    keep. For someone who has been contacted by people wanting to buy their
    house cheaply, being unable to take their own information back is exactly
    the trap they were afraid of.

    Scoped to owner_id AND listing_id, so a guessed or copied id cannot
    withdraw someone else's property.

    Only acts on rows that are currently 'active'. Withdrawing something
    already withdrawn returns None rather than pretending to do work, and the
    endpoint reads that as "nothing to do" rather than an error.

    'withdrawn' rather than deletion: the record of what was submitted and
    when it stopped being shown is worth keeping, and the partial unique index
    listings_one_active_per_owner_parcel only covers status = 'active', so a
    withdrawn row does not block the same owner raising their hand on that
    property again later.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                UPDATE marketplace.listings
                SET status = 'withdrawn',
                    status_changed_at = now(),
                    updated_at = now()
                WHERE id = %s
                  AND user_id = %s
                  AND status = 'active'
                RETURNING id, parcel_id, status, status_changed_at
                """,
                (listing_id, owner_id),
            )
            row = cur.fetchone()
            return dict(row) if row else None
    except Exception as e:
        # print(), not just logger — the structured logger emitted BLANK LINES
        # to Railway on 2026-07-29, so it cannot be the only diagnostic path.
        print(f"[connect] WITHDRAW FAILED: {type(e).__name__}: {e}", flush=True)
        logger.error("connect: withdraw FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        # Raise rather than returning None. None means "nothing to withdraw",
        # and an owner told their listing was withdrawn when it is still live
        # would be a worse failure than an error message.
        raise


# ============================================================
# LISTING PHOTOS
# ============================================================
#
# WHY PHOTOS EXIST HERE AND NOT AT raise-hand.
# connect_raise_hand says, deliberately: "Photos likewise: nobody
# photographs a house they are ashamed of." That reasoning stands and is not
# being overturned -- raise-hand still accepts no photos.
#
# What this fixes is narrower. viewing_access offers 'photos_only',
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
# house numbers and street signs out of frame. That is a warning, not a
# mechanism, and it is the weakest of the three options considered. If a leak
# appears, review-before-publish is the next step and add_listing_photo is
# where the gate goes.

_PHOTO_BUCKET = "listing-photos"
_EXT = {"image/jpeg": "jpg", "image/png": "png", "image/webp": "webp"}


def _storage_creds() -> tuple[str, str]:
    """Supabase Storage base URL and service key, from the environment.

    Read the same way pg() reads DATABASE_URL rather than through settings:
    every settings access in this module is a getattr with a fallback, so the
    attribute is not reliably present, and a missing credential must fail
    loudly here rather than silently produce an unauthenticated request.
    """
    url = os.environ.get("SUPABASE_URL")
    key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
    if not url or not key:
        raise RuntimeError(
            "SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required to "
            "store listing photos"
        )
    return url.rstrip("/"), key


def add_listing_photo(
    owner_id: str,
    listing_id: str,
    data: bytes,
    mime: str,
    caption: Optional[str] = None,
    max_photos: int = 8,
) -> Optional[dict[str, Any]]:
    """Attach one photo to a listing the caller owns.

    Returns None when the listing is not theirs or does not exist -- ONE
    answer for both, so a guessed id cannot be probed for existence. Returns
    {"limit_reached": True, ...} at the cap, and {"photo": {...}} on success.

    OWNERSHIP IS CHECKED IN THE INSERT ITSELF, not in a SELECT beforehand.
    marketplace.* has RLS enabled with ZERO policies and the service role
    bypasses it, so every restriction in this codebase is enforced in Python.
    A check-then-write is a race; the INSERT ... SELECT below cannot insert a
    row whose listing does not belong to owner_id, whatever happens between
    statements.

    STORAGE FIRST, ROW SECOND, and the order matters. A row pointing at an
    object that was never written renders as a broken image on a buyer's
    screen. An object with no row is unreachable and costs a few hundred
    kilobytes. The second failure is cheaper, so the upload goes first and
    the object is deleted if the insert then finds no listing.

    THE PATH IS NOT LOCATING. listings/{listing_id}/{uuid}.{ext} -- never the
    parcel id and never the address. A storage URL ends up in browser
    history, in a shared link, in a screenshot; it must not be the thing the
    rest of the marketplace redaction exists to withhold.
    """
    ext = _EXT.get(mime)
    if ext is None:
        raise ValueError(f"unsupported mime for storage: {mime}")

    # Checked BEFORE uploading, so a listing already at the cap does not cost
    # a storage write that then has to be undone. The insert below is still
    # the authority on ownership; this is only about not wasting the upload.
    with pg() as cur:
        cur.execute(
            """
            SELECT count(*) AS n
            FROM marketplace.listing_photos p
            JOIN marketplace.listings l ON l.id = p.listing_id
            WHERE p.listing_id = %s AND l.user_id = %s
            """,
            (listing_id, owner_id),
        )
        row = cur.fetchone()
        existing = int(row["n"]) if row else 0
    if existing >= max_photos:
        return {"limit_reached": True, "photo_count": existing}

    object_name = f"{listing_id}/{secrets.token_hex(16)}.{ext}"
    storage_path = f"{_PHOTO_BUCKET}/{object_name}"
    base, key = _storage_creds()

    resp = httpx.post(
        f"{base}/storage/v1/object/{_PHOTO_BUCKET}/{object_name}",
        content=data,
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": mime,
            # An owner replacing a photo should not be able to overwrite an
            # unrelated object by racing a path. The name is random, so a
            # collision is a bug worth failing on rather than absorbing.
            "x-upsert": "false",
        },
        timeout=30.0,
    )
    if resp.status_code >= 400:
        logger.error(
            "connect: photo storage upload failed",
            status=resp.status_code, body=resp.text[:400],
        )
        raise RuntimeError(f"storage upload failed: {resp.status_code}")

    try:
        with pg() as cur:
            cur.execute(
                """
                INSERT INTO marketplace.listing_photos
                    (listing_id, storage_path, caption, display_order,
                     is_primary, uploaded_at)
                SELECT l.id, %s, %s,
                       COALESCE((SELECT max(display_order) + 1
                                   FROM marketplace.listing_photos
                                  WHERE listing_id = l.id), 0),
                       NOT EXISTS (SELECT 1
                                     FROM marketplace.listing_photos
                                    WHERE listing_id = l.id),
                       now()
                FROM marketplace.listings l
                WHERE l.id = %s AND l.user_id = %s
                RETURNING id, listing_id, storage_path, caption,
                          display_order, is_primary, uploaded_at
                """,
                (storage_path, caption, listing_id, owner_id),
            )
            inserted = cur.fetchone()
    except Exception as e:
        print(f"[connect] PHOTO INSERT FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: photo insert FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        _delete_storage_object(object_name)
        raise

    if inserted is None:
        # The listing is not theirs, or does not exist. The object is already
        # in the bucket, so it has to come back out -- otherwise anyone with a
        # session could fill the bucket by posting against guessed ids.
        _delete_storage_object(object_name)
        return None

    with pg() as cur:
        cur.execute(
            "SELECT count(*) AS n FROM marketplace.listing_photos "
            "WHERE listing_id = %s",
            (listing_id,),
        )
        row = cur.fetchone()
        count = int(row["n"]) if row else 1

    photo = dict(inserted)
    photo["url"] = f"{base}/storage/v1/object/public/{storage_path}"
    logger.info("connect: listing photo stored", listing_id=listing_id)
    return {"photo": photo, "photo_count": count}


def _delete_storage_object(object_name: str) -> None:
    """Best-effort removal. Never raises.

    Called on the failure paths of add_listing_photo, where an exception is
    already travelling. Masking that exception with a storage error would
    replace a real diagnosis with a cleanup failure.
    """
    try:
        base, key = _storage_creds()
        httpx.delete(
            f"{base}/storage/v1/object/{_PHOTO_BUCKET}/{object_name}",
            headers={"Authorization": f"Bearer {key}"},
            timeout=15.0,
        )
    except Exception as e:
        logger.error("connect: orphan photo cleanup failed",
                     object=object_name, error=str(e)[:300])


def list_listing_photos(listing_id: str) -> list[dict[str, Any]]:
    """Every photo on a listing, primary first then upload order.

    NOT scoped to an owner: the buyer-facing listing page calls this too, and
    a photo on an active listing is meant to be seen. Ownership matters for
    WRITING, which add_listing_photo and delete_listing_photo enforce.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT id, listing_id, storage_path, caption,
                       display_order, is_primary, uploaded_at
                FROM marketplace.listing_photos
                WHERE listing_id = %s
                ORDER BY is_primary DESC, display_order ASC, uploaded_at ASC
                """,
                (listing_id,),
            )
            rows = [dict(r) for r in cur.fetchall()]
    except Exception as e:
        print(f"[connect] PHOTO LIST FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: photo list FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        # An empty list, not a raise. A listing whose photos cannot be read
        # should still render its numbers -- the photos are the least
        # important thing on that page.
        return []

    try:
        base, _ = _storage_creds()
    except RuntimeError:
        return rows
    for r in rows:
        r["url"] = f"{base}/storage/v1/object/public/{r['storage_path']}"
    return rows


def add_self_report_photo(
    owner_id: str,
    report_id: str,
    data: bytes,
    mime: str,
    caption: Optional[str] = None,
    max_photos: int = 8,
) -> Optional[dict[str, Any]]:
    """add_listing_photo for an owner-reported property.

    Same table (marketplace.listing_photos, via self_report_id), same bucket,
    same ownership-in-the-INSERT rule, same storage-first order. Path prefix
    is selfreports/{id}/ so the two kinds never collide and neither reveals
    an address. When a report is later promoted to a real listing the rows
    are re-pointed, not re-uploaded.
    """
    ext = _EXT.get(mime)
    if ext is None:
        raise ValueError(f"unsupported mime for storage: {mime}")

    with pg() as cur:
        cur.execute(
            """
            SELECT count(*) AS n
            FROM marketplace.listing_photos p
            JOIN marketplace.self_reported r ON r.id = p.self_report_id
            WHERE p.self_report_id = %s AND r.user_id = %s
            """,
            (report_id, owner_id),
        )
        row = cur.fetchone()
        existing = int(row["n"]) if row else 0
    if existing >= max_photos:
        return {"limit_reached": True, "photo_count": existing}

    object_name = f"selfreports/{report_id}/{secrets.token_hex(16)}.{ext}"
    storage_path = f"{_PHOTO_BUCKET}/{object_name}"
    base, key = _storage_creds()

    resp = httpx.post(
        f"{base}/storage/v1/object/{_PHOTO_BUCKET}/{object_name}",
        content=data,
        headers={"Authorization": f"Bearer {key}", "Content-Type": mime,
                 "x-upsert": "false"},
        timeout=30.0,
    )
    if resp.status_code >= 400:
        logger.error("connect: self-report photo upload failed",
                     status=resp.status_code, body=resp.text[:400])
        raise RuntimeError(f"storage upload failed: {resp.status_code}")

    try:
        with pg() as cur:
            cur.execute(
                """
                INSERT INTO marketplace.listing_photos
                    (self_report_id, storage_path, caption, display_order,
                     is_primary, uploaded_at)
                SELECT r.id, %s, %s,
                       COALESCE((SELECT max(display_order) + 1
                                   FROM marketplace.listing_photos
                                  WHERE self_report_id = r.id), 0),
                       NOT EXISTS (SELECT 1 FROM marketplace.listing_photos
                                    WHERE self_report_id = r.id),
                       now()
                FROM marketplace.self_reported r
                WHERE r.id = %s AND r.user_id = %s
                RETURNING id, self_report_id, storage_path, caption,
                          display_order, is_primary, uploaded_at
                """,
                (storage_path, caption, report_id, owner_id),
            )
            inserted = cur.fetchone()
    except Exception as e:
        print(f"[connect] SELF-REPORT PHOTO INSERT FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: self-report photo insert FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        _delete_storage_object(object_name)
        raise

    if inserted is None:
        _delete_storage_object(object_name)
        return None

    with pg() as cur:
        cur.execute("SELECT count(*) AS n FROM marketplace.listing_photos "
                    "WHERE self_report_id = %s", (report_id,))
        row = cur.fetchone()
        count = int(row["n"]) if row else 1

    photo = dict(inserted)
    photo["url"] = f"{base}/storage/v1/object/public/{storage_path}"
    logger.info("connect: self-report photo stored", report_id=report_id)
    return {"photo": photo, "photo_count": count}


# ---------------------------------------------------------------------------
# Mailed ownership code — marketplace.ownership_codes
#
# The strongest cheap proof that the person at the keyboard controls the
# property: a letter with a six-digit code goes to the PROPERTY address via
# Lob, and only someone who receives mail there can type it back. Same idea
# as Zillow's "claim your home". Works for any county, covered or not, so it
# is the check that makes owner-reported properties trustworthy.
#
# Nothing here bypasses the name check; it stands beside it. A code that
# verifies sets ownership_verified='verified' with basis 'mail_code'.
# ---------------------------------------------------------------------------

_LOB_API = "https://api.lob.com/v1"
_CODE_TTL_DAYS = 30
_CODE_MAX_ATTEMPTS = 5
_CODE_RESEND_HOURS = 24


def _lob_key() -> str:
    key = os.environ.get("LOB_API_KEY")
    if not key:
        raise RuntimeError("LOB_API_KEY is required to mail ownership codes")
    return key


def _hash_code(code: str, row_id: str) -> str:
    # Peppered with the row id so two owners choosing the same code hash
    # differently. Not a password; six digits with 5 attempts is the guard.
    return hashlib.sha256(f"{row_id}:{code}".encode()).hexdigest()


def _lob_verify_us(address1: str, city: str, state: str, zip5: Optional[str]) -> Optional[dict[str, str]]:
    """Ask Lob's US verification for a deliverable, ZIP-completed address.
    Returns None when the address is not deliverable."""
    body: dict[str, str] = {"primary_line": address1, "city": city, "state": state}
    if zip5:
        body["zip_code"] = zip5
    r = httpx.post(f"{_LOB_API}/us_verifications", auth=(_lob_key(), ""),
                   json=body, timeout=20.0)
    if r.status_code >= 400:
        logger.error("connect: lob verify failed", status=r.status_code,
                     body=r.text[:300])
        return None
    j = r.json()
    if str(j.get("deliverability", "")).startswith("undeliverable"):
        return None
    c = j.get("components", {}) or {}
    return {
        "address1": j.get("primary_line") or address1,
        "city": c.get("city") or city,
        "state": c.get("state") or state,
        "zip": c.get("zip_code") or (zip5 or ""),
    }


def _owner_property_address(owner_id: str, listing_id: Optional[str],
                            self_report_id: Optional[str]) -> Optional[dict[str, Any]]:
    """The PROPERTY address for a listing or self-report the owner holds.
    None if it is not theirs. For a listing the address comes from
    core.parcels, never from anything the owner typed."""
    with pg() as cur:
        if self_report_id:
            cur.execute(
                """
                SELECT address AS address1, city, 'MN' AS state, NULL::text AS zip,
                       ownership_verified
                  FROM marketplace.self_reported
                 WHERE id = %s AND user_id = %s
                """,
                (self_report_id, owner_id),
            )
        else:
            cur.execute(
                """
                SELECT p.address AS address1, p.city, 'MN' AS state, p.zip,
                       l.ownership_verified
                  FROM marketplace.listings l
                  JOIN core.parcels p
                    ON p.parcel_id = l.parcel_id
                   AND (l.county_code IS NULL OR p.county_code = l.county_code)
                 WHERE l.id = %s AND l.user_id = %s
                 ORDER BY (p.county_code = l.county_code) DESC NULLS LAST
                 LIMIT 1
                """,
                (listing_id, owner_id),
            )
        row = cur.fetchone()
    return dict(row) if row else None


def request_ownership_code(owner_id: str, listing_id: Optional[str] = None,
                           self_report_id: Optional[str] = None) -> dict[str, Any]:
    """Mail a fresh code to the property. Returns a dict with 'sent' and a
    message; never raises for expected outcomes (not theirs, already
    verified, sent recently, undeliverable)."""
    if bool(listing_id) == bool(self_report_id):
        return {"sent": False, "message": "Choose one property."}

    prop = _owner_property_address(owner_id, listing_id, self_report_id)
    if prop is None:
        return {"sent": False, "message": "We could not find that property on your account."}
    if prop.get("ownership_verified") == "verified":
        return {"sent": False, "already_verified": True,
                "message": "This property is already verified."}

    with pg() as cur:
        cur.execute(
            """
            SELECT sent_at FROM marketplace.ownership_codes
             WHERE user_id = %s
               AND COALESCE(listing_id::text, '') = COALESCE(%s, '')
               AND COALESCE(self_report_id::text, '') = COALESCE(%s, '')
               AND verified_at IS NULL AND expires_at > now()
             ORDER BY sent_at DESC LIMIT 1
            """,
            (owner_id, listing_id, self_report_id),
        )
        last = cur.fetchone()
    if (last and not _lob_key().startswith("test_")
            and (datetime.now(timezone.utc) - last["sent_at"]) < timedelta(hours=_CODE_RESEND_HOURS)):
        return {"sent": False, "recent": True,
                "message": "A letter is already on its way. Give it a few days, "
                           "then request another if it has not arrived."}

    if _lob_key().startswith("test_"):
        # A Lob TEST key never verifies real addresses (it only answers to
        # special test inputs), so the check would wrongly say undeliverable.
        # In test mode use the address as held; the letter is rendered, never
        # printed. Live keys verify for real.
        addr = {"address1": prop["address1"], "city": prop["city"],
                "state": prop["state"], "zip": (prop.get("zip") or "55447")[:5]}
    else:
        addr = _lob_verify_us(prop["address1"], prop["city"], prop["state"], prop.get("zip"))
    if addr is None:
        return {"sent": False, "undeliverable": True,
                "message": "The postal service does not deliver to that address as "
                           "written. Check the address, or contact us."}

    code = f"{secrets.randbelow(1_000_000):06d}"
    row_id = None
    with pg() as cur:
        cur.execute(
            """
            INSERT INTO marketplace.ownership_codes
                (user_id, listing_id, self_report_id, code_hash,
                 mail_address1, mail_city, mail_state, mail_zip)
            VALUES (%s, %s, %s, 'pending', %s, %s, %s, %s)
            RETURNING id
            """,
            (owner_id, listing_id, self_report_id,
             addr["address1"], addr["city"], addr["state"], addr["zip"]),
        )
        row_id = str(cur.fetchone()["id"])
        cur.execute("UPDATE marketplace.ownership_codes SET code_hash = %s WHERE id = %s",
                    (_hash_code(code, row_id), row_id))

    html = f"""<html><head><meta charset="utf-8"><style>
body{{font-family:Helvetica,Arial,sans-serif;font-size:11pt;color:#111;margin:0}}
.page{{padding:3.9in 0.9in 0.75in 0.9in}}
.code{{font-size:30pt;font-weight:800;letter-spacing:.15em;margin:.3in 0}}
.small{{font-size:9pt;color:#555}}
</style></head><body><div class="page">
<p><b>govire</b></p>
<p>Someone with the email on file for this property asked us to confirm they
receive mail here. If that was you, enter this code on your Govire property
page:</p>
<div class="code">{code}</div>
<p>It expires in {_CODE_TTL_DAYS} days. If you did not ask for this, you can
ignore it &mdash; nothing changes without the code.</p>
<p class="small">Govire is a free service for Minnesota homeowners. We do not
buy properties, are not your agent, and take no part of any sale.
Patnu Consulting LLC, 3500 Vicksburg Ln N, Ste 400-127, Plymouth MN 55447.</p>
</div></body></html>"""

    try:
        r = httpx.post(
            f"{_LOB_API}/letters", auth=(_lob_key(), ""),
            json={
                "description": f"govire-ownership-{row_id}",
                "to": {"name": "Resident", "address_line1": addr["address1"],
                       "address_city": addr["city"], "address_state": addr["state"],
                       "address_zip": addr["zip"], "address_country": "US"},
                "from": {"name": "Govire", "company": "Patnu Consulting LLC",
                         "address_line1": "3500 Vicksburg Ln N", "address_line2": "Ste 400-127",
                         "address_city": "Plymouth", "address_state": "MN", "address_zip": "55447"},
                "file": html, "color": False, "double_sided": False,
                "address_placement": "top_first_page", "use_type": "operational",
                "metadata": {"ownership_code_id": row_id},
            },
            headers={"Idempotency-Key": f"govire-ownership-{row_id}"},
            timeout=30.0,
        )
    except Exception as e:
        logger.error("connect: lob letter failed", error=str(e)[:300])
        r = None
    if r is None or r.status_code >= 400:
        if r is not None:
            logger.error("connect: lob letter rejected", status=r.status_code,
                         body=r.text[:300])
        with pg() as cur:
            cur.execute("DELETE FROM marketplace.ownership_codes WHERE id = %s", (row_id,))
        return {"sent": False, "message": "We could not send the letter just now. "
                                          "Please try again in a moment."}

    letter_id = r.json().get("id")
    with pg() as cur:
        cur.execute("UPDATE marketplace.ownership_codes SET lob_letter_id = %s WHERE id = %s",
                    (letter_id, row_id))
    logger.info("connect: ownership code mailed", code_id=row_id)
    return {"sent": True, "expires_days": _CODE_TTL_DAYS,
            "message": "A letter with your code is on its way to the property. "
                       "It usually arrives in 3–5 business days."}


def verify_ownership_code(owner_id: str, code: str, listing_id: Optional[str] = None,
                          self_report_id: Optional[str] = None) -> dict[str, Any]:
    """Check a typed code against the open one for this property."""
    code = "".join(ch for ch in (code or "") if ch.isdigit())
    if len(code) != 6 or bool(listing_id) == bool(self_report_id):
        return {"verified": False, "message": "Enter the six-digit code from the letter."}

    with pg() as cur:
        cur.execute(
            """
            SELECT id, code_hash, attempts, expires_at
              FROM marketplace.ownership_codes
             WHERE user_id = %s
               AND COALESCE(listing_id::text, '') = COALESCE(%s, '')
               AND COALESCE(self_report_id::text, '') = COALESCE(%s, '')
               AND verified_at IS NULL
             ORDER BY sent_at DESC LIMIT 1
            """,
            (owner_id, listing_id, self_report_id),
        )
        row = cur.fetchone()
        if row is None:
            return {"verified": False, "message": "No code has been sent for this property yet."}
        if row["expires_at"] < datetime.now(timezone.utc):
            return {"verified": False, "expired": True,
                    "message": "That code has expired. Request a new letter."}
        if row["attempts"] >= _CODE_MAX_ATTEMPTS:
            return {"verified": False, "locked": True,
                    "message": "Too many tries. Request a new letter."}

        ok = secrets.compare_digest(row["code_hash"], _hash_code(code, str(row["id"])))
        if not ok:
            cur.execute("UPDATE marketplace.ownership_codes SET attempts = attempts + 1 "
                        "WHERE id = %s", (row["id"],))
            left = _CODE_MAX_ATTEMPTS - row["attempts"] - 1
            return {"verified": False, "attempts_left": max(left, 0),
                    "message": "That code does not match."}

        cur.execute("UPDATE marketplace.ownership_codes SET verified_at = now() WHERE id = %s",
                    (row["id"],))
        if self_report_id:
            cur.execute(
                """UPDATE marketplace.self_reported
                      SET ownership_verified = 'verified', ownership_check_basis = 'mail_code',
                          ownership_checked_at = now(), updated_at = now()
                    WHERE id = %s AND user_id = %s""",
                (self_report_id, owner_id),
            )
        else:
            cur.execute(
                """UPDATE marketplace.listings
                      SET ownership_verified = 'verified', ownership_check_basis = 'mail_code',
                          ownership_checked_at = now(), updated_at = now()
                    WHERE id = %s AND user_id = %s""",
                (listing_id, owner_id),
            )
    logger.info("connect: ownership verified by mail code")
    return {"verified": True, "message": "Verified. Thank you."}


def ownership_code_status(owner_id: str) -> dict[str, dict[str, Any]]:
    """Latest open or verified code per property, keyed by the property id,
    for the dashboard."""
    with pg() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (COALESCE(listing_id, self_report_id))
                   COALESCE(listing_id, self_report_id)::text AS prop_id,
                   sent_at, expires_at, verified_at, attempts
              FROM marketplace.ownership_codes
             WHERE user_id = %s
             ORDER BY COALESCE(listing_id, self_report_id), sent_at DESC
            """,
            (owner_id,),
        )
        out: dict[str, dict[str, Any]] = {}
        for r in cur.fetchall() or []:
            out[r["prop_id"]] = {
                "sent_at": str(r["sent_at"]), "expires_at": str(r["expires_at"]),
                "verified_at": str(r["verified_at"]) if r["verified_at"] else None,
                "attempts_left": max(_CODE_MAX_ATTEMPTS - int(r["attempts"]), 0),
            }
    return out


def delete_listing_photo(owner_id: str, photo_id: str) -> bool:
    """Remove one photo, row and object. True if something was removed.

    Scoped through the listing to owner_id, so a copied photo id cannot
    delete someone else's picture.

    ROW FIRST, OBJECT SECOND -- the opposite order to add_listing_photo, and
    for the same reason. Deleting the object first would leave a row pointing
    at nothing, which renders as a broken image; deleting the row first
    leaves at worst an unreachable file.

    The upload screen promises a photo can be removed at any time. An owner
    who cannot take their own information back is in exactly the position
    withdraw_listing was written to fix.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                DELETE FROM marketplace.listing_photos p
                WHERE p.id = %s
                  AND (
                    EXISTS (SELECT 1 FROM marketplace.listings l
                             WHERE l.id = p.listing_id AND l.user_id = %s)
                    OR EXISTS (SELECT 1 FROM marketplace.self_reported r
                                WHERE r.id = p.self_report_id AND r.user_id = %s)
                  )
                RETURNING p.storage_path
                """,
                (photo_id, owner_id, owner_id),
            )
            row = cur.fetchone()
    except Exception as e:
        print(f"[connect] PHOTO DELETE FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: photo delete FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        raise

    if row is None:
        return False

    path = str(row["storage_path"])
    prefix = f"{_PHOTO_BUCKET}/"
    _delete_storage_object(
        path[len(prefix):] if path.startswith(prefix) else path
    )
    return True


def get_offers_for_owner(owner_id: str) -> list[dict[str, Any]]:
    """Every offer on every listing this owner holds. Newest first.

    Until this existed /connect/me returned an offer COUNT and nothing else.
    An owner was told "2 offers waiting" and shown no way to read them — worse
    than silence, because it names something they cannot reach.

    WHAT THE OWNER SEES, and what they do not:

    * Amount, proposed closing date, financing type, preapproval flag,
      contingencies, expiry and the buyer's notes. All of it. This is the
      owner's own property and their own decision; withholding the terms from
      the person being asked to accept them would be indefensible.

    * NOT the buyer's identity. No buyer_user_id, no email, no name. Identity
      disclosure is progressive and belongs to the deal room, not to the
      moment an offer lands. The buyer cannot identify the property either —
      the redaction in routes/marketplace.py is the same wall from the other
      side.

    `notes` IS included here, unlike in send_offer_notification, and the
    difference is deliberate. Free buyer text in an inbox routes around the
    monitored channel; the same text on an authenticated page the owner chose
    to open is exactly the context they need before answering.

    Scoped through listings.user_id, so this can only ever return offers on
    the caller's own properties. A guessed offer id reveals nothing because
    ids are never accepted as input here.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT o.id,
                       o.listing_id,
                       o.offer_amount,
                       o.proposed_close_date,
                       o.financing_type,
                       o.is_preapproved,
                       o.preapproval_lender,
                       o.contingencies,
                       o.status,
                       o.expires_at,
                       o.notes,
                       o.created_at,
                       o.responded_at,
                       l.parcel_id,
                       p.address,
                       p.city
                FROM marketplace.offers o
                JOIN marketplace.listings l ON l.id = o.listing_id
                LEFT JOIN core.parcels p ON p.parcel_id = l.parcel_id
                WHERE l.user_id = %s
                ORDER BY o.created_at DESC
                """,
                (owner_id,),
            )
            return [dict(r) for r in (cur.fetchall() or [])]
    except Exception as e:
        # print(), not just logger — the structured logger emitted BLANK LINES
        # to Railway on 2026-07-29, so it cannot be the only diagnostic path.
        print(f"[connect] OFFERS READ FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: offers read FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        # Raise rather than returning []. An owner shown "no offers" when the
        # query failed would reasonably conclude the buyer had withdrawn.
        raise


def respond_to_offer(owner_id: str, offer_id: str,
                     decision: str) -> Optional[dict[str, Any]]:
    """Accept or decline one offer. Returns the updated row, or None.

    Scoped to the offer AND the owner's ownership of its listing, so a copied
    or guessed offer id cannot answer someone else's offer.

    Only acts on rows still 'submitted'. A second click, a stale tab, or a
    buyer who withdrew in the meantime returns None rather than overwriting a
    decision — and an accepted offer can never be flipped to declined by a
    page the owner left open yesterday.

    Deliberately does NOT change the listing's own status, even though
    listings_status_check permits 'offer_accepted'. Accepting one offer while
    others are pending is a state change with consequences for those other
    buyers, and nothing yet tells them. Recording the owner's decision and
    leaving the listing live is honest; silently killing competing offers with
    no notification is not. That is a follow-on, not a default.

    Does not touch marketplace.conversations either. Those tables still FK to
    auth.users (zero rows) and messages.from_user_id is a single uuid that
    must hold either an owner or an investor — a schema decision, not a
    routing one.
    """
    if decision not in ("accepted", "declined"):
        # The route validates first; this is the second line of defence. Only
        # these two are owner-initiated — 'withdrawn' belongs to the buyer and
        # 'expired' to a scheduled job.
        return None

    try:
        with pg() as cur:
            cur.execute(
                """
                UPDATE marketplace.offers o
                SET status = %s,
                    responded_at = now()
                FROM marketplace.listings l
                WHERE l.id = o.listing_id
                  AND o.id = %s
                  AND l.user_id = %s
                  AND o.status = 'submitted'
                RETURNING o.id, o.listing_id, o.status, o.responded_at,
                          o.offer_amount
                """,
                (decision, offer_id, owner_id),
            )
            row = cur.fetchone()
            return dict(row) if row else None
    except Exception as e:
        print(f"[connect] OFFER RESPONSE FAILED: {type(e).__name__}: {e}",
              flush=True)
        logger.error("connect: offer response FAILED",
                     error_type=type(e).__name__, error=str(e)[:800])
        # Raise rather than returning None. None means "nothing to respond
        # to"; an owner told their acceptance was recorded when it was not
        # would act on a decision the buyer never received.
        raise


async def send_offer_notification(listing_id: str) -> bool:
    """Tell an owner an offer has arrived. Returns True if sent.

    NON-FATAL and silent on absence, like the other senders. This runs after
    the offer row is committed, so the offer exists whatever happens here.

    WHAT THIS EMAIL DOES NOT CONTAIN, and why:

    * The offer AMOUNT. Deliberate. `_options` in connect.py tells owners
      that getting more than one offer is the single biggest thing they can
      do, and a figure in an inbox on the day the first one lands invites
      exactly the isolated yes that advice exists to prevent. On the status
      page the number sits beside the assessed value, the outcome bands and
      the sell-versus-foreclose gap — the context that protects them. The
      email's job is to bring them to that context, not replace it.

    * `notes`. Uncontrolled buyer free text. The whole architecture rests on
      nobody reaching the owner until the owner opens an offer; forwarding a
      buyer's prose to their inbox routes straight past that. Same reason
      excludes preapproval_lender.

    * `expires_at`. A response deadline set by the buyer. Saying one exists
      is service; counting it down in an inbox is delivering the buyer's
      pressure for them. The date belongs on the page.

    So: an offer arrived, how many are on file, and a link.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT o.email,
                       l.parcel_id,
                       (SELECT COUNT(*)
                          FROM marketplace.offers f
                         WHERE f.listing_id = l.id) AS offer_count
                FROM marketplace.listings l
                JOIN marketplace.owners o ON o.id = l.user_id
                WHERE l.id = %s
                LIMIT 1
                """,
                (listing_id,),
            )
            row = cur.fetchone()
    except Exception as e:
        logger.error("connect: offer email — lookup FAILED",
                     error_type=type(e).__name__, error=str(e)[:400])
        return False

    if not row:
        # A listing_id with no listing, or a listing whose owner row is gone.
        # listings_owner_fk is ON DELETE SET NULL, so an orphaned listing is
        # a real state rather than an impossible one.
        logger.error("connect: offer email — no listing/owner for id")
        return False

    to_email = _normalize_email(row["email"])
    if not to_email:
        logger.info("connect: offer email skipped, no address on owner")
        return False

    count = int(row["offer_count"] or 0)
    base = str(getattr(settings, "frontend_origin", None)
               or "https://govire.com").rstrip("/")

    # Plural handled explicitly. "1 offers" in the first email an owner in
    # foreclosure receives from us reads as an automated system that is not
    # paying attention, which is the opposite of what this product is for.
    if count > 1:
        headline = (
            f"Another offer has come in on your property. "
            f"You now have {count} offers waiting."
        )
    else:
        headline = "An offer has come in on your property."

    body = (
        f"{headline}\n\n"
        "You can see the amount, the proposed closing date and the terms "
        "here:\n\n"
        f"{base}/connect/me\n\n"
        "We have deliberately left the figures out of this email. They are "
        "worth reading next to your property's assessed value and what "
        "comparable properties actually sold for, which are on that page.\n\n"
        "Nothing is decided by an offer arriving. You are not committed to "
        "anything, the buyer does not have your name or contact details, "
        "and you can ignore it or withdraw at any time.\n\n"
        "Govire does not buy properties, is not your agent, and takes no "
        "part of any sale."
    )

    return await _resend_send(
        to_email, "There is an offer waiting on your property", body,
        context="offer_notification",
    )


async def send_offer_response_notification(offer_id: str) -> bool:
    """Tell a BUYER their offer was accepted or declined. Returns True if sent.

    NON-FATAL and silent on absence, like every other sender here. This runs
    after the owner's decision is committed, so their answer stands whatever
    happens to the email. A Resend outage must never turn a recorded
    acceptance into an error on the owner's screen.

    WHY THIS EXISTS (2026-08-02): the owner learned an offer had arrived and
    the buyer learned NOTHING about the answer. Exactly the dead end that
    /connect/offers was built to fix, mirrored.

    Silence is not the safe option here, which is the opposite of the usual
    instinct. A buyer who has offered a quarter of a million pounds on a real
    house and hears nothing does not wait quietly — they go looking for the
    owner, which is the disintermediation the entire redaction design exists
    to prevent. The email is what keeps them inside the channel.

    WHAT IT DOES NOT CONTAIN:

    * The property. No address, no city, no parcel_id, no county. The
      redaction rule in routes/marketplace.py is not relaxed because the offer
      was accepted — an accepted buyer who can identify the house can still
      bypass the monitored channel, and has more reason to. The buyer knows
      which offer this is from the amount and the date.

    * The owner. No name, no email, no contact route. Identity disclosure is
      progressive and belongs to the deal room.

    * Any instruction to act. The accept wording commits GOVIRE to making
      contact — "we will contact you" — rather than inviting the buyer to
      chase. A buyer told to act with nowhere to act goes around us.

    Takes only an offer_id, deliberately. It cannot be handed an amount, an
    address or an owner, so no future caller can leak one into the message.
    """
    try:
        with pg() as cur:
            cur.execute(
                """
                SELECT o.status,
                       o.offer_amount,
                       o.proposed_close_date,
                       u.email AS buyer_email
                FROM marketplace.offers o
                LEFT JOIN app_auth.users u ON u.id = o.buyer_user_id
                WHERE o.id = %s
                LIMIT 1
                """,
                (offer_id,),
            )
            row = cur.fetchone()
    except Exception as e:
        logger.error("connect: offer response email — lookup FAILED",
                     error_type=type(e).__name__, error=str(e)[:400])
        return False

    if not row:
        logger.error("connect: offer response email — no offer for id")
        return False

    # buyer_user_id is ON DELETE SET NULL, so an offer whose buyer closed
    # their account is a real state rather than an impossible one.
    to_email = _normalize_email(row.get("buyer_email"))
    if not to_email:
        logger.info("connect: offer response email skipped, no buyer address")
        return False

    status = (row.get("status") or "").strip().lower()
    if status not in ("accepted", "declined"):
        # Only owner decisions are announced. 'withdrawn' is the buyer's own
        # action and 'expired' will be a scheduled job with its own wording.
        logger.info("connect: offer response email skipped, status not a "
                    "decision")
        return False

    amount = row.get("offer_amount")
    try:
        amount_str = f"${round(float(amount)):,}" if amount is not None else None
    except (TypeError, ValueError):
        amount_str = None

    close_date = row.get("proposed_close_date")
    # The buyer identifies their own offer from these two facts, which is why
    # the property does not need naming.
    which = " · ".join(
        p for p in (
            f"Offer: {amount_str}" if amount_str else None,
            f"Proposed closing: {close_date}" if close_date else None,
        ) if p
    )
    which_line = f"{which}\n\n" if which else ""

    if status == "accepted":
        subject = "Your offer was accepted"
        body = (
            "The owner has accepted your offer.\n\n"
            f"{which_line}"
            "We will contact you to arrange next steps. You do not need to do "
            "anything right now, and please do not try to contact the owner "
            "directly — everything goes through Govire until both sides have "
            "agreed to share details.\n\n"
            "Nothing is binding until a purchase agreement is signed.\n\n"
            "Govire does not buy properties, is not your agent, and takes no "
            "part of any sale."
        )
    else:
        subject = "Your offer was not accepted"
        body = (
            "The owner has declined your offer.\n\n"
            f"{which_line}"
            "No reason is given and none is owed — owners here are working to "
            "a deadline and often have more than one offer in front of "
            "them.\n\n"
            "Other properties are available, and this one may be listed "
            "again.\n\n"
            "Govire does not buy properties, is not your agent, and takes no "
            "part of any sale."
        )

    return await _resend_send(
        to_email, subject, body, context="offer_response",
    )


__all__ = [
    "pg",
    "request_link",
    "verify_link",
    "owner_from_session",
    "create_listing",
    "get_active_listing",
    "get_owner_dashboard",
    "withdraw_listing",
    "add_listing_photo",
    "list_listing_photos",
    "delete_listing_photo",
    "get_offers_for_owner",
    "respond_to_offer",
    "send_listing_confirmation",
    "send_offer_notification",
    "send_offer_response_notification",
]
