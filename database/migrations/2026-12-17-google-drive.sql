-- Acesso de leitura ao Google Drive de cada usuário (Subir criativos puxa vídeos do Drive).
-- Aplicada sozinha pelo ensure_db (app.py) no primeiro request de cada worker.
-- Server-only: RLS ligado e zero policies (ver convenção de RLS).

CREATE TABLE IF NOT EXISTS google_drive_tokens (
    user_id UUID PRIMARY KEY REFERENCES app_users(id) ON DELETE CASCADE,
    refresh_token TEXT NOT NULL,            -- cifrado (token_crypto)
    email TEXT,                             -- conta Google conectada, só para mostrar na tela
    conectado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE google_drive_tokens ENABLE ROW LEVEL SECURITY;
