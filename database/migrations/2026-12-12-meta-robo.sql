-- Token do usuário do sistema da agência ("robô") e as contas que ele atende.
-- Aplicada sozinha pelo ensure_db (app.py) no primeiro request de cada worker.
-- Server-only: RLS ligado e zero policies (ver convenção de RLS).

CREATE TABLE IF NOT EXISTS meta_robo (
    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),   -- uma linha só
    access_token TEXT NOT NULL,                         -- cifrado (token_crypto)
    meta_user_id TEXT NOT NULL,
    contas JSONB NOT NULL DEFAULT '{}'::jsonb,          -- {id da conta: nome}
    escopos TEXT,
    expires_at TIMESTAMPTZ,                             -- NULL = não vence
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE meta_robo ENABLE ROW LEVEL SECURITY;
