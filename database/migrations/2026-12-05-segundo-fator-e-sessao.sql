-- Segundo fator (Google Authenticator) e sessão revogável.
--
-- Auditoria de 2026-12-05: login era só e-mail + senha, e o cookie de sessão
-- (assinado, sem estado no servidor) não tinha como ser derrubado — nem por
-- logout nem por troca de senha. Agora:
--   sessao_versao      número gravado no cookie; subir derruba todas as sessões
--   totp_segredo       segredo do Authenticator, cifrado (token_crypto)
--   totp_pendente      segredo gerado no pareamento, antes do 1º código certo
--   totp_ultimo_passo  último passo de 30 s aceito (o mesmo código não vale 2x)
--   totp_recuperacao   hashes dos 8 códigos de recuperação (uso único)
--   totp_falhas / totp_bloqueado_ate   5 códigos errados seguidos → 15 min
--
-- Também aplicada no boot por ensure_db (app.py), como as outras leves.
--
-- Perdeu celular E códigos: zerar e parear de novo no próximo login
--   UPDATE app_users SET totp_segredo = NULL, totp_pendente = NULL,
--          totp_ativado_em = NULL, totp_recuperacao = NULL,
--          sessao_versao = sessao_versao + 1
--   WHERE email = '<email>';

ALTER TABLE app_users
    ADD COLUMN IF NOT EXISTS sessao_versao integer NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS totp_segredo text,
    ADD COLUMN IF NOT EXISTS totp_pendente text,
    ADD COLUMN IF NOT EXISTS totp_ativado_em timestamptz,
    ADD COLUMN IF NOT EXISTS totp_ultimo_passo bigint,
    ADD COLUMN IF NOT EXISTS totp_recuperacao jsonb,
    ADD COLUMN IF NOT EXISTS totp_falhas integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS totp_bloqueado_ate timestamptz;
