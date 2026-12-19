"""Emit the private PostgREST schema for a single self-hosted account."""

import argparse
from uuid import UUID


def personal_schema(owner: UUID) -> str:
    owner = UUID(str(owner))
    settings = ",\n    ".join(
        f"{provider}_{field} text"
        for provider in ("gemini", "openai", "deepseek", "anthropic")
        for field in ("api_key", "model", "base_url")
    )
    return f"""BEGIN;
SET LOCAL search_path = personal, pg_catalog;
CREATE TABLE IF NOT EXISTS user_settings (
    user_id uuid PRIMARY KEY REFERENCES auth.users(id), chat_provider text,
    {settings},
    custom_providers jsonb, tickflow_api_key text CHECK (tickflow_api_key IS NULL),
    tushare_token text CHECK (tushare_token IS NULL), feishu_webhook text,
    wecom_webhook text, dingtalk_webhook text, tg_bot_token text, tg_chat_id text
);
CREATE TABLE IF NOT EXISTS portfolios (
    portfolio_id text PRIMARY KEY, free_cash numeric NOT NULL DEFAULT 0,
    total_equity numeric, updated_at timestamptz
);
CREATE TABLE IF NOT EXISTS portfolio_positions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), portfolio_id text NOT NULL,
    code text NOT NULL, name text, shares numeric NOT NULL CHECK (shares > 0),
    cost_price numeric NOT NULL CHECK (cost_price >= 0), buy_dt date, stop_loss numeric,
    UNIQUE (portfolio_id, code)
);
INSERT INTO user_settings(user_id) VALUES ('{owner}') ON CONFLICT DO NOTHING;
INSERT INTO portfolios(portfolio_id) VALUES ('USER_LIVE:{owner}') ON CONFLICT DO NOTHING;
{_owner_permissions(owner)}
NOTIFY pgrst, 'reload schema';
COMMIT;"""


def _owner_permissions(owner: UUID) -> str:
    subject = "current_setting('request.jwt.claims', true)::jsonb->>'sub'"
    clauses = []
    for table in ("user_settings", "portfolios", "portfolio_positions"):
        key = f"user_id = '{owner}'" if table == "user_settings" else f"portfolio_id = 'USER_LIVE:{owner}'"
        operations = "SELECT, INSERT, UPDATE" + (", DELETE" if table == "portfolio_positions" else "")
        clauses.append(f"""ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS owner_only ON {table};
CREATE POLICY owner_only ON {table} TO wstock_personal USING ({subject} = '{owner}' AND {key});
GRANT {operations} ON {table} TO wstock_personal;""")
    # Local feature access and analytics opt-out never modify an upstream membership.
    clauses.append(f"""CREATE OR REPLACE VIEW planet_members AS
SELECT id AS user_id, created_at, NULL::date AS expires_on FROM auth.users
WHERE id = '{owner}' AND {subject} = '{owner}';
CREATE OR REPLACE VIEW analytics_excluded_users AS SELECT user_id FROM planet_members;
GRANT SELECT ON planet_members, analytics_excluded_users TO wstock_personal;""")
    return "\n".join(clauses)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("owner", type=UUID)
    print(personal_schema(parser.parse_args().owner))
