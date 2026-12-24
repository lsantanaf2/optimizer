-- Sequência em que a pessoa otimiza as contas de um cliente (seletor de conta).
-- Formato: [{"nome": "Cliente", "contas": ["123", "456"]}]
-- Roda sozinha no primeiro request do worker (app.py, ensure_db).
ALTER TABLE app_users ADD COLUMN IF NOT EXISTS sequencias_contas jsonb NOT NULL DEFAULT '[]'::jsonb;
