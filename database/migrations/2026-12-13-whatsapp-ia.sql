-- WhatsApp: pré-atendimento por IA (v2.97.0)
--
-- Registro do que o modules/wa/esquema.py aplica sozinho na subida (idempotente).
-- A chave da IA é do cliente e fica cifrada; roteiro, base de conhecimento, resumos
-- e registro de execuções são nossos. RLS ligado e zero policies, como o resto.

ALTER TABLE wa_orgs ADD COLUMN IF NOT EXISTS ia_liberada BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE wa_orgs SET ia_liberada = TRUE WHERE interna AND NOT ia_liberada;

ALTER TABLE wa_mensagens ADD COLUMN IF NOT EXISTS por_ia BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS wa_ia_config (
    org_id         UUID PRIMARY KEY REFERENCES wa_orgs (id) ON DELETE CASCADE,
    provedor       TEXT NOT NULL CHECK (provedor IN ('anthropic', 'openai')),
    modelo         TEXT NOT NULL,
    chave          TEXT NOT NULL,            -- cifrada; nunca volta para a tela
    chave_final    TEXT,                     -- 4 últimos caracteres, para reconhecer
    ultimo_erro    TEXT,
    ultimo_erro_em TIMESTAMPTZ,
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS wa_ia_agentes (
    conta_id       UUID PRIMARY KEY REFERENCES wa_contas (id) ON DELETE CASCADE,
    modo           TEXT NOT NULL DEFAULT 'desligado' CHECK (modo IN
                       ('desligado', 'rascunho', 'automatico')),
    roteiro        TEXT NOT NULL DEFAULT 'sdr',
    nome           TEXT,
    empresa        TEXT,
    instrucoes     TEXT,
    passagem       TEXT,
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS wa_ia_conhecimento (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conta_id       UUID NOT NULL REFERENCES wa_contas (id) ON DELETE CASCADE,
    titulo         TEXT NOT NULL,
    texto          TEXT NOT NULL,
    criado_por     UUID,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wa_ia_conhecimento ON wa_ia_conhecimento (conta_id);

CREATE TABLE IF NOT EXISTS wa_ia_conversas (
    contato_id     UUID PRIMARY KEY REFERENCES wa_contatos (id) ON DELETE CASCADE,
    conta_id       UUID NOT NULL,
    estado         TEXT NOT NULL DEFAULT 'ia' CHECK (estado IN ('ia', 'humano')),
    motivo         TEXT,
    resumo         TEXT,
    dados          JSONB NOT NULL DEFAULT '[]'::jsonb,
    rascunho       TEXT,
    rascunho_em    TIMESTAMPTZ,
    pendente_desde TIMESTAMPTZ,
    runner_ate     TIMESTAMPTZ,
    falhas         INTEGER NOT NULL DEFAULT 0,
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wa_ia_fila ON wa_ia_conversas (pendente_desde) WHERE pendente_desde IS NOT NULL;

CREATE TABLE IF NOT EXISTS wa_ia_execucoes (
    id             BIGSERIAL PRIMARY KEY,
    conta_id       UUID NOT NULL,
    contato_id     UUID,
    modelo         TEXT,
    resultado      TEXT NOT NULL,            -- respondeu, passou, rascunho, erro, descartada, teste
    tokens_entrada INTEGER,
    tokens_saida   INTEGER,
    erro           TEXT,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wa_ia_execucoes ON wa_ia_execucoes (conta_id, criado_em);

ALTER TABLE wa_ia_config ENABLE ROW LEVEL SECURITY;
ALTER TABLE wa_ia_agentes ENABLE ROW LEVEL SECURITY;
ALTER TABLE wa_ia_conhecimento ENABLE ROW LEVEL SECURITY;
ALTER TABLE wa_ia_conversas ENABLE ROW LEVEL SECURITY;
ALTER TABLE wa_ia_execucoes ENABLE ROW LEVEL SECURITY;
