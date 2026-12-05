-- Cache persistente das semanas encerradas de série diária da Meta.
-- Aplicada sozinha pelo ensure_db (app.py) no primeiro request de cada worker.
-- Server-only: RLS ligado e zero policies (ver convenção de RLS).
-- Linhas vencidas há mais de 7 dias são apagadas pelo sweep do ensure_db.

CREATE TABLE IF NOT EXISTS meta_insights_cache (
    cache_key TEXT PRIMARY KEY,            -- sha256(caminho + parâmetros, sem token)
    rows JSONB NOT NULL,                   -- linhas cruas do /insights
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL        -- 6 h (semana recente) ou 30 dias (> 28 dias)
);

ALTER TABLE meta_insights_cache ENABLE ROW LEVEL SECURITY;

CREATE INDEX IF NOT EXISTS idx_meta_insights_cache_expires
    ON meta_insights_cache (expires_at);
