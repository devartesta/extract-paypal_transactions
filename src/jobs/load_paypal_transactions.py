# src/jobs/load_paypal_transactions.py
import os
import json
import time
import hashlib
from datetime import datetime, timedelta, timezone, date
from typing import Any, Dict, List, Optional, Tuple

import requests
import psycopg2
from psycopg2.extras import execute_values


# ============================================================
# Config
# ============================================================

PAYPAL_ENV = os.getenv("PAYPAL_ENV", "live").lower().strip()
BASE_URL = "https://api-m.paypal.com" if PAYPAL_ENV == "live" else "https://api-m.sandbox.paypal.com"

PAYPAL_CLIENT_ID = os.getenv("PAYPAL_CLIENT_ID")
PAYPAL_CLIENT_SECRET = os.getenv("PAYPAL_CLIENT_SECRET")
if not PAYPAL_CLIENT_ID or not PAYPAL_CLIENT_SECRET:
    raise SystemExit("Missing PAYPAL_CLIENT_ID / PAYPAL_CLIENT_SECRET env vars")

# MODE:
# - incremental: last HOURS_BACK hours (must be <= 744 hours to avoid 31-day limit)
# - backfill: month-by-month between BACKFILL_FROM and BACKFILL_TO (inclusive)
MODE = os.getenv("MODE", "incremental").lower().strip()

HOURS_BACK = int(os.getenv("HOURS_BACK", "72"))
PAGE_SIZE = int(os.getenv("PAGE_SIZE", "500"))
MAX_PAGES = int(os.getenv("MAX_PAGES", "5000"))  # per window/month safety

BACKFILL_FROM = os.getenv("BACKFILL_FROM")  # YYYY-MM-DD
BACKFILL_TO = os.getenv("BACKFILL_TO")      # YYYY-MM-DD
MONTH_STEP = int(os.getenv("MONTH_STEP", "1"))

# Postgres (Railway standard)
PGHOST = os.getenv("PGHOST")
PGDATABASE = os.getenv("PGDATABASE")
PGUSER = os.getenv("PGUSER")
PGPASSWORD = os.getenv("PGPASSWORD")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGSSLMODE = os.getenv("PGSSLMODE", "require")

for k in ("PGHOST", "PGDATABASE", "PGUSER", "PGPASSWORD"):
    if not os.getenv(k):
        raise SystemExit(f"Missing {k} env var")


# ============================================================
# Event code labels/categories (expand over time)
# ============================================================

EVENT_CODE_DICT: Dict[str, Tuple[str, str]] = {
    # Fees / adjustments
    "T0006": ("PayPal Fee", "fee"),
    "T0001": ("Balance Adjustment", "adjustment"),
    "T0000": ("Other / Adjustment", "adjustment"),
    "T0003": ("Dispute / Chargeback (generic)", "dispute"),

    # Transfers / withdrawals
    "T0400": ("General Withdrawal / Transfer", "transfer"),
    "T0403": ("Transfer (variant)", "transfer"),
    "T0300": ("Transfer / Withdrawal", "transfer"),
    "T0011": ("Bank Transfer / Funding", "transfer"),

    # Payments
    "T1107": ("Payment Received", "payment"),
    "T1106": ("Payment Sent", "payment"),
    "T1105": ("Payment (generic)", "payment"),
    "T1108": ("Payment (variant)", "payment"),

    # Refunds / reversals
    "T1110": ("Refund", "refund"),
    "T1111": ("Chargeback / Reversal", "chargeback"),
    "T1114": ("Reversal / Dispute (variant)", "dispute"),

    # FX
    "T0200": ("Currency Conversion", "fx"),
    "T1503": ("Currency Conversion Fee / FX", "fx"),

    # Other
    "T0114": ("Authorization", "auth"),
    "T1201": ("Payout / MassPay", "payout"),
    "T1900": ("Other (Unclassified)", "other"),
}


# ============================================================
# Helpers
# ============================================================

def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(dt_str: str) -> datetime:
    return datetime.fromisoformat(dt_str.replace("Z", "+00:00"))


def safe_float(x: Any) -> Optional[float]:
    try:
        return None if x is None else float(x)
    except Exception:
        return None


def money(obj: Optional[Dict[str, Any]]) -> Tuple[Optional[float], Optional[str]]:
    if not obj:
        return None, None
    val = obj.get("value")
    ccy = obj.get("currency_code") or obj.get("currency")
    return safe_float(val), ccy


def mk_row_id(tx_id: str, event_code: str, ts: datetime, tx_amount: Optional[float], fee: Optional[float]) -> str:
    base = f"{tx_id}|{event_code}|{ts.isoformat()}|tx={tx_amount}|fee={fee}"
    return hashlib.sha1(base.encode("utf-8")).hexdigest()


def month_start(d: date) -> date:
    return date(d.year, d.month, 1)


def add_months(d: date, months: int) -> date:
    y = d.year + (d.month - 1 + months) // 12
    m = (d.month - 1 + months) % 12 + 1
    return date(y, m, 1)


def daterange_months(from_d: date, to_d: date, step_months: int = 1):
    cur = month_start(from_d)
    end = to_d
    while cur <= end:
        nxt = add_months(cur, step_months)
        yield cur, nxt  # [cur, nxt)
        cur = nxt


def yyyymm_from_date(d: date) -> str:
    return f"{d.year:04d}{d.month:02d}"


# ============================================================
# PayPal API
# ============================================================

def paypal_post_token(retries: int = 4) -> str:
    url = f"{BASE_URL}/v1/oauth2/token"
    for attempt in range(1, retries + 1):
        r = requests.post(
            url,
            auth=(PAYPAL_CLIENT_ID, PAYPAL_CLIENT_SECRET),
            headers={"Accept": "application/json", "Accept-Language": "en_US"},
            data={"grant_type": "client_credentials"},
            timeout=60,
        )
        if r.status_code in (429, 500, 502, 503, 504) and attempt < retries:
            time.sleep(1.5 * attempt)
            continue
        if r.status_code >= 400:
            print("PayPal token error status:", r.status_code)
            try:
                print(json.dumps(r.json(), indent=2))
            except Exception:
                print(r.text[:2000])
            r.raise_for_status()
        return r.json()["access_token"]
    raise RuntimeError("Failed to obtain PayPal access token after retries")


def paypal_get_reporting_transactions(token: str, params: Dict[str, Any], retries: int = 4) -> Dict[str, Any]:
    url = f"{BASE_URL}/v1/reporting/transactions"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    for attempt in range(1, retries + 1):
        r = requests.get(url, headers=headers, params=params, timeout=60)

        if r.status_code in (429, 500, 502, 503, 504) and attempt < retries:
            time.sleep(1.5 * attempt)
            continue

        if r.status_code >= 400:
            print("\n=== PayPal Reporting API Error ===")
            print("Status:", r.status_code)
            print("URL:", r.url)
            try:
                print("Body:", json.dumps(r.json(), indent=2))
            except Exception:
                print("Body (text):", r.text[:4000])
            print("=== End PayPal Error ===\n")
            r.raise_for_status()

        return r.json()

    raise RuntimeError("PayPal reporting request failed after retries")


# ============================================================
# Postgres
# ============================================================

DDL_SQL = """
create schema if not exists paypal;

create table if not exists paypal.transactions (
  row_id text primary key,

  transaction_id text,
  invoice_id text,

  transaction_ts timestamptz not null,
  transaction_date date not null,
  yyyymm text not null,

  transaction_event_code text,
  balance_impact text,
  transaction_status text,

  transaction_amount numeric(18,6),
  transaction_amount_currency text,
  fee numeric(18,6),

  shipping_amount numeric(18,6),
  shipping_currency text,
  tax_amount numeric(18,6),
  tax_currency text,
  available_balance numeric(18,6),
  available_balance_currency text,
  ending_balance numeric(18,6),
  ending_balance_currency text,

  sender_email text,
  receiver_email text,

  -- full order-related blocks for easy querying
  payer jsonb,
  shipping jsonb,
  cart jsonb,
  transaction jsonb,
  items jsonb,
  custom jsonb,
  shopify_shop_id bigint,
  shopify_session_id text,

  subject text,
  note text,

  raw jsonb not null,
  extracted_at timestamptz not null default now()
);

create index if not exists idx_paypal_tx_ts on paypal.transactions(transaction_ts);
create index if not exists idx_paypal_tx_id on paypal.transactions(transaction_id);
create index if not exists idx_paypal_invoice_id on paypal.transactions(invoice_id);
create index if not exists idx_paypal_yyyymm on paypal.transactions(yyyymm);

-- GIN indexes for JSON exploration
create index if not exists idx_paypal_tx_cart_gin on paypal.transactions using gin (cart);
create index if not exists idx_paypal_tx_items_gin on paypal.transactions using gin (items);
create index if not exists idx_paypal_tx_payer_gin on paypal.transactions using gin (payer);
create index if not exists idx_paypal_tx_shipping_gin on paypal.transactions using gin (shipping);
create index if not exists idx_paypal_tx_transaction_gin on paypal.transactions using gin (transaction);

create table if not exists paypal.event_code_map (
  event_code text primary key,
  label text not null,
  category text not null,
  first_seen timestamptz not null default now(),
  last_seen timestamptz not null default now()
);

create or replace view paypal.v_transactions_readable as
select
  t.transaction_ts,
  t.transaction_date,
  t.yyyymm,

  t.transaction_id,
  t.invoice_id,

  t.sender_email,
  t.receiver_email,

  t.transaction_event_code as type_code,
  coalesce(m.label, t.transaction_event_code) as type_label,
  m.category as type_category,

  t.transaction_status as status_code,
  t.balance_impact,

  -- money fields that matter
  t.transaction_amount,
  t.transaction_amount_currency,
  t.fee as fee_amount,

  case
    when t.transaction_amount is null then null
    when upper(coalesce(t.balance_impact,'')) = 'CREDIT' then abs(t.transaction_amount)
    when upper(coalesce(t.balance_impact,'')) = 'DEBIT' then -abs(t.transaction_amount)
    else t.transaction_amount
  end as amount_signed,

  t.shipping_amount,
  t.tax_amount,

  t.available_balance,
  t.ending_balance,

  -- order info as json
  t.payer,
  t.shipping,
  t.items,
  t.custom,
  t.shopify_shop_id,
  t.shopify_session_id,

  -- requested
  t.subject,
  t.note,
  t.raw,

  t.extracted_at
from paypal.transactions t
left join paypal.event_code_map m
  on m.event_code = t.transaction_event_code
order by t.transaction_ts desc;
"""

UPSERT_TX_SQL = """
insert into paypal.transactions (
  row_id,
  transaction_id, invoice_id,
  transaction_ts, transaction_date, yyyymm,
  transaction_event_code, balance_impact, transaction_status,

  transaction_amount, transaction_amount_currency,
  fee,

  shipping_amount, shipping_currency,
  tax_amount, tax_currency,
  available_balance, available_balance_currency,
  ending_balance, ending_balance_currency,

  sender_email, receiver_email,

  payer, shipping, cart, transaction, items, custom,
  shopify_shop_id, shopify_session_id,

  subject, note,
  raw
) values %s
on conflict (row_id) do update set
  transaction_id = excluded.transaction_id,
  invoice_id = excluded.invoice_id,
  transaction_ts = excluded.transaction_ts,
  transaction_date = excluded.transaction_date,
  yyyymm = excluded.yyyymm,
  transaction_event_code = excluded.transaction_event_code,
  balance_impact = excluded.balance_impact,
  transaction_status = excluded.transaction_status,

  transaction_amount = excluded.transaction_amount,
  transaction_amount_currency = excluded.transaction_amount_currency,
  fee = excluded.fee,

  shipping_amount = excluded.shipping_amount,
  shipping_currency = excluded.shipping_currency,
  tax_amount = excluded.tax_amount,
  tax_currency = excluded.tax_currency,
  available_balance = excluded.available_balance,
  available_balance_currency = excluded.available_balance_currency,
  ending_balance = excluded.ending_balance,
  ending_balance_currency = excluded.ending_balance_currency,

  sender_email = excluded.sender_email,
  receiver_email = excluded.receiver_email,

  payer = excluded.payer,
  shipping = excluded.shipping,
  cart = excluded.cart,
  transaction = excluded.transaction,
  items = excluded.items,
  custom = excluded.custom,
  shopify_shop_id = excluded.shopify_shop_id,
  shopify_session_id = excluded.shopify_session_id,

  subject = excluded.subject,
  note = excluded.note,
  raw = excluded.raw,
  extracted_at = now();
"""

UPSERT_CODES_SQL = """
insert into paypal.event_code_map (event_code, label, category, first_seen, last_seen)
values %s
on conflict (event_code) do update set
  last_seen = now(),
  -- don't overwrite custom labels/categories once edited in DB
  label = case
    when paypal.event_code_map.label = paypal.event_code_map.event_code then excluded.label
    else paypal.event_code_map.label
  end,
  category = case
    when paypal.event_code_map.category = 'other' then excluded.category
    else paypal.event_code_map.category
  end;
"""


def pg_conn():
    return psycopg2.connect(
        host=PGHOST,
        port=PGPORT,
        dbname=PGDATABASE,
        user=PGUSER,
        password=PGPASSWORD,
        sslmode=PGSSLMODE,
    )


def ensure_schema():
    with pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(DDL_SQL)
    print("✅ Ensured paypal schema + tables + view exist")


def upsert_transactions(rows: List[Tuple]) -> int:
    if not rows:
        return 0
    with pg_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, UPSERT_TX_SQL, rows, page_size=500)
    return len(rows)


def upsert_event_codes(event_codes: List[str]) -> int:
    if not event_codes:
        return 0

    rows: List[Tuple] = []
    now = datetime.now(timezone.utc)
    for code in event_codes:
        label, category = EVENT_CODE_DICT.get(code, (code, "other"))
        rows.append((code, label, category, now, now))

    with pg_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, UPSERT_CODES_SQL, rows, page_size=500)

    return len(rows)


# ============================================================
# Parse
# ============================================================

def extract_subject_note(tx_info: Dict[str, Any]) -> Tuple[Optional[str], Optional[str]]:
    subject = tx_info.get("transaction_subject") or tx_info.get("subject")
    note = tx_info.get("transaction_note") or tx_info.get("note") or tx_info.get("memo")
    return subject, note


def parse_custom_field(custom_field_str: Optional[str]) -> Tuple[Optional[dict], Optional[int], Optional[str]]:
    """
    custom_field sometimes contains a JSON string like:
      "{\"shop_id\":751927347,\"session_id\":\"...\"}"
    """
    if not custom_field_str:
        return None, None, None

    custom_obj: Optional[dict] = None
    shop_id: Optional[int] = None
    session_id: Optional[str] = None

    try:
        custom_obj = json.loads(custom_field_str)
        if isinstance(custom_obj, dict):
            shop_id = custom_obj.get("shop_id")
            session_id = custom_obj.get("session_id")
        else:
            custom_obj = {"value": custom_obj}
    except Exception:
        custom_obj = {"raw": custom_field_str}

    return custom_obj, shop_id, session_id


def build_rows(transaction_details: List[Dict[str, Any]]) -> Tuple[List[Tuple], List[str]]:
    rows: List[Tuple] = []
    codes: List[str] = []

    for item in transaction_details:
        tx_info = item.get("transaction_info") or {}
        payer_info = item.get("payer_info") or {}
        payee_info = item.get("payee_info") or {}
        cart_info = item.get("cart_info") or {}
        shipping_info = item.get("shipping_info") or {}

        transaction_id = tx_info.get("transaction_id")
        if not transaction_id:
            continue

        event_code = tx_info.get("transaction_event_code")
        balance_impact = tx_info.get("balance_impact")
        status = tx_info.get("transaction_status")

        ts_str = tx_info.get("transaction_initiation_date") or tx_info.get("transaction_updated_date")
        if not ts_str:
            continue

        ts = parse_iso(ts_str)
        d = ts.date()
        yyyymm = yyyymm_from_date(d)

        # Main amount (this matters)
        tx_amount, tx_amount_ccy = money(tx_info.get("transaction_amount"))

        # Fee (store as-is; often negative)
        fee, _fee_ccy = money(tx_info.get("fee_amount"))

        # Optional extra amounts
        ship_amount, ship_ccy = money(tx_info.get("shipping_amount"))
        tax_amount, tax_ccy = money(tx_info.get("tax_amount"))

        # Balances (reconciliation)
        avail_bal, avail_ccy = money(tx_info.get("available_balance"))
        ending_bal, ending_ccy = money(tx_info.get("ending_balance"))

        invoice_id = (
            tx_info.get("invoice_id")
            or tx_info.get("invoice_number")
            or (cart_info.get("invoice_number") if isinstance(cart_info, dict) else None)
            or (cart_info.get("invoice_id") if isinstance(cart_info, dict) else None)
        )

        sender_email = payer_info.get("email_address") or payer_info.get("payer_email")
        receiver_email = payee_info.get("email_address") or payee_info.get("payee_email")

        subject, note = extract_subject_note(tx_info)

        # Items details stored as JSON (order-level info)
        items_details = None
        if isinstance(cart_info, dict):
            items_details = cart_info.get("item_details")
        if items_details is None:
            items_details = []

        # Parse custom_field -> JSON + extracted ids (best-effort)
        custom_obj, shop_id, session_id = parse_custom_field(tx_info.get("custom_field"))

        row_id = mk_row_id(transaction_id, event_code or "", ts, tx_amount, fee)

        rows.append((
            row_id,

            transaction_id, invoice_id,

            ts, d, yyyymm,

            event_code, balance_impact, status,

            tx_amount, tx_amount_ccy,
            fee,

            ship_amount, ship_ccy,
            tax_amount, tax_ccy,
            avail_bal, avail_ccy,
            ending_bal, ending_ccy,

            sender_email, receiver_email,

            json.dumps(payer_info),
            json.dumps(shipping_info),
            json.dumps(cart_info),
            json.dumps(tx_info),
            json.dumps(items_details),
            json.dumps(custom_obj) if custom_obj is not None else None,
            shop_id,
            session_id,

            subject, note,

            json.dumps(item),
        ))

        if event_code:
            codes.append(event_code)

    codes = sorted(set(codes))
    return rows, codes


# ============================================================
# Windows
# ============================================================

def incremental_window() -> Tuple[datetime, datetime]:
    end_dt = datetime.now(timezone.utc)
    start_dt = end_dt - timedelta(hours=HOURS_BACK)
    return start_dt, end_dt


def backfill_month_windows() -> List[Tuple[datetime, datetime, str]]:
    if not BACKFILL_FROM or not BACKFILL_TO:
        raise SystemExit("MODE=backfill requires BACKFILL_FROM and BACKFILL_TO (YYYY-MM-DD)")

    from_d = datetime.fromisoformat(BACKFILL_FROM).date()
    to_d = datetime.fromisoformat(BACKFILL_TO).date()

    windows: List[Tuple[datetime, datetime, str]] = []
    for start_d, end_d_excl in daterange_months(from_d, to_d, step_months=MONTH_STEP):
        end_clamp = min(end_d_excl, to_d + timedelta(days=1))
        start_dt = datetime.combine(start_d, datetime.min.time(), tzinfo=timezone.utc)
        end_dt = datetime.combine(end_clamp, datetime.min.time(), tzinfo=timezone.utc)
        label = f"{start_d.year:04d}-{start_d.month:02d}"
        windows.append((start_dt, end_dt, label))
    return windows


# ============================================================
# Runner
# ============================================================

def run_window(token: str, start_dt: datetime, end_dt: datetime):
    total_tx = 0
    total_codes = 0

    for page in range(1, MAX_PAGES + 1):
        params = {
            "start_date": iso_z(start_dt),
            "end_date": iso_z(end_dt),
            "page_size": PAGE_SIZE,
            "page": page,
            "fields": "all",
        }

        data = paypal_get_reporting_transactions(token, params=params)
        txs = data.get("transaction_details") or []
        if not txs:
            if page == 1:
                print("No transactions in this window.")
            break

        rows, codes = build_rows(txs)

        up_tx = upsert_transactions(rows)
        up_codes = upsert_event_codes(codes)

        total_tx += up_tx
        total_codes += up_codes

        print(f"Page {page}: got={len(txs)} | up_tx={up_tx} | up_codes={up_codes} | total_tx={total_tx}")

    if total_tx > 0 and total_tx == MAX_PAGES * PAGE_SIZE:
        print("⚠️ MAX_PAGES*PAGE_SIZE reached; consider increasing MAX_PAGES for this window.")

    print(f"✅ Window done: upserted_tx={total_tx} | upserted_event_codes={total_codes}")


def run():
    ensure_schema()

    token = paypal_post_token()
    print(f"✅ Token OK (len={len(token)}) | env={PAYPAL_ENV} | base={BASE_URL}")

    if MODE == "backfill":
        windows = backfill_month_windows()
        print(f"🧱 Backfill months: {len(windows)} | from={BACKFILL_FROM} to={BACKFILL_TO}")

        for (start_dt, end_dt, label) in windows:
            print(f"\n=== Month {label} | {iso_z(start_dt)} → {iso_z(end_dt)} ===")
            run_window(token, start_dt, end_dt)

    else:
        start_dt, end_dt = incremental_window()
        # PayPal limit is 31 days => HOURS_BACK should be <= 744
        if (end_dt - start_dt).days > 31:
            raise SystemExit("HOURS_BACK too large: PayPal does not allow > 31 days range. Use MODE=backfill.")

        print(f"⏱ Window: {iso_z(start_dt)} → {iso_z(end_dt)}")
        run_window(token, start_dt, end_dt)

    print("\n✅ DONE.")
    print("👉 Query view: select * from paypal.v_transactions_readable limit 200;")


if __name__ == "__main__":
    run()
