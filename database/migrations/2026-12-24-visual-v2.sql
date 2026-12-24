-- Versão nova do visual (V2): quem tem true vê o botão "Usar nova versão".
-- Roda sozinha no primeiro request do worker (app.py, ensure_db).
ALTER TABLE app_users ADD COLUMN IF NOT EXISTS visual_v2 boolean NOT NULL DEFAULT false;
