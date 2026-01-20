create schema if not exists paypal;

create table if not exists paypal.transactions (
  row_id text primary key,

  transaction_id text,
  transaction_ts timestamptz not null,
  transaction_date date not null,
  yyyymm text not null,
  timezone text,

  name text,
  type text,
  status text,

  currency text,
  gross numeric(18,6),
  fee numeric(18,6),
  net numeric(18,6),

  sender_email text,
  receiver_email text,

  subject text,
  note text,

  transaction_event_code text,
  invoice_number text,
  custom_number text,
  reference_tx_id text,

  raw jsonb not null,
  extracted_at timestamptz not null default now()
);

create index if not exists idx_paypal_tx_id on paypal.transactions(transaction_id);
create index if not exists idx_paypal_ts on paypal.transactions(transaction_ts);
create index if not exists idx_paypal_date on paypal.transactions(transaction_date);
create index if not exists idx_paypal_yyyymm on paypal.transactions(yyyymm);
