-- ============================================================
-- Migration: WhatsApp como produto — clientes, parceiros, equipe e assinatura
-- Data: 2026-12-12
-- Idempotente. Aplicada sozinha pelo ensure_db (app.py), que chama
-- modules/wa/esquema.py — este arquivo é o registro datado do mesmo DDL.
--
-- wa_orgs      quem é dono dos números: a casa (interna, uma só), cliente
--              direto ou parceiro que revende (clientes dele em parceiro_id)
-- wa_membros   quem entra no painel de cada cliente (um usuário, um cliente)
-- wa_convites  convite por link; só o hash do token fica guardado
-- wa_pagamentos o que foi recebido de cada cliente
-- wa_contas.org_id  todo número passa a ter dono; leitura sempre filtra por ele
--
-- app_users.escopo ('wa' = só enxerga o WhatsApp) é do Optimizer e entra pelo
-- bloco do segundo fator em app.py, porque o login depende dela.
--
-- Server-only: RLS ligado e ZERO policies. Nunca FORCE ROW LEVEL SECURITY.
-- ============================================================

ALTER TABLE app_users ADD COLUMN IF NOT EXISTS escopo text;

CREATE TABLE IF NOT EXISTS wa_orgs (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    nome           TEXT NOT NULL,
    interna        BOOLEAN NOT NULL DEFAULT FALSE,
    tipo           TEXT NOT NULL DEFAULT 'cliente' CHECK (tipo IN ('cliente', 'parceiro')),
    parceiro_id    UUID REFERENCES wa_orgs (id), -- quem revende para este cliente
    plano          TEXT NOT NULL DEFAULT 'teste',
    situacao       TEXT NOT NULL DEFAULT 'teste' CHECK (situacao IN
                       ('teste', 'ativa', 'bloqueada', 'cancelada')),
    valido_ate     TIMESTAMPTZ,              -- fim do teste ou do período pago
    max_numeros    INTEGER,                  -- NULL = o do plano
    max_usuarios   INTEGER,                  -- NULL = o do plano
    valor_mensal   NUMERIC(10, 2),           -- NULL = o do plano
    link_pagamento TEXT,
    contato_nome   TEXT,
    contato_email  TEXT,
    contato_fone   TEXT,
    documento      TEXT,
    obs            TEXT,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_wa_orgs_interna ON wa_orgs (interna) WHERE interna;

CREATE INDEX IF NOT EXISTS idx_wa_orgs_parceiro ON wa_orgs (parceiro_id) WHERE parceiro_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS wa_membros (
    org_id         UUID NOT NULL REFERENCES wa_orgs (id) ON DELETE CASCADE,
    user_id        UUID NOT NULL UNIQUE,
    papel          TEXT NOT NULL DEFAULT 'atendente' CHECK (papel IN ('dono', 'atendente')),
    termos_versao  TEXT,
    termos_em      TIMESTAMPTZ,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, user_id)
);

CREATE TABLE IF NOT EXISTS wa_convites (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id      UUID NOT NULL REFERENCES wa_orgs (id) ON DELETE CASCADE,
    email       TEXT NOT NULL,
    papel       TEXT NOT NULL DEFAULT 'atendente' CHECK (papel IN ('dono', 'atendente')),
    token_hash  TEXT NOT NULL UNIQUE,
    criado_por  UUID,
    criado_em   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expira_em   TIMESTAMPTZ NOT NULL,
    usado_em    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_wa_convites_org ON wa_convites (org_id) WHERE usado_em IS NULL;

CREATE TABLE IF NOT EXISTS wa_pagamentos (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id          UUID NOT NULL REFERENCES wa_orgs (id) ON DELETE CASCADE,
    valor           NUMERIC(10, 2) NOT NULL,
    valido_ate      TIMESTAMPTZ NOT NULL,
    forma           TEXT,
    referencia      TEXT,                    -- id da cobrança no gateway, se houver
    obs             TEXT,
    registrado_por  UUID,
    criado_em       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_wa_pagamentos_ref ON wa_pagamentos (referencia) WHERE referencia IS NOT NULL;

ALTER TABLE wa_contas ADD COLUMN IF NOT EXISTS org_id UUID REFERENCES wa_orgs (id);

CREATE INDEX IF NOT EXISTS idx_wa_contas_org ON wa_contas (org_id);

INSERT INTO wa_orgs (nome, interna, plano, situacao) SELECT 'Uso interno', TRUE, 'interno', 'ativa' WHERE NOT EXISTS (SELECT 1 FROM wa_orgs WHERE interna);

UPDATE wa_contas SET org_id = (SELECT id FROM wa_orgs WHERE interna) WHERE org_id IS NULL;

ALTER TABLE wa_orgs ENABLE ROW LEVEL SECURITY;

ALTER TABLE wa_membros ENABLE ROW LEVEL SECURITY;

ALTER TABLE wa_convites ENABLE ROW LEVEL SECURITY;

ALTER TABLE wa_pagamentos ENABLE ROW LEVEL SECURITY;
