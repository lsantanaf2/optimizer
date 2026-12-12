"""
Tabelas do WhatsApp (`wa_*`). Aplicadas sozinhas no primeiro request de cada
worker; o registro datado fica em database/migrations/2026-12-12-whatsapp.sql.

Nenhuma chave estrangeira aponta para fora do módulo (nem `app_users`, nem
`crm_leads`): é o que deixa o pacote sair do Optimizer sem migração de dados.
Server-only: RLS ligado e zero policies. Nunca FORCE.
"""

import logging

from modules.wa import portas

logger = logging.getLogger(__name__)

TABELAS = ('wa_contas', 'wa_contatos', 'wa_mensagens', 'wa_templates',
           'wa_campanhas', 'wa_campanha_envios')

DDL = (
    # Um número conectado. Mais de um número (ou de um cliente) = mais linhas.
    """
    CREATE TABLE IF NOT EXISTS wa_contas (
        id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        nome             TEXT NOT NULL,
        waba_id          TEXT NOT NULL,
        phone_number_id  TEXT NOT NULL UNIQUE,
        numero           TEXT,
        nome_verificado  TEXT,
        qualidade        TEXT,
        access_token     TEXT NOT NULL,              -- cifrado
        escopos          TEXT,
        token_expira_em  TIMESTAMPTZ,                -- NULL = não vence
        webhook_assinado_em TIMESTAMPTZ,             -- quando a conta foi ligada ao nosso app
        webhook_visto_em TIMESTAMPTZ,                -- último evento que chegou de verdade
        margem_pct       NUMERIC(6, 2) NOT NULL DEFAULT 0,   -- pedágio sobre o preço da Meta
        owner_id         UUID,
        ativo            BOOLEAN NOT NULL DEFAULT TRUE,
        criado_em        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        atualizado_em    TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )""",
    # Uma pessoa por número conectado. `chave` é a identidade: telefone sem o
    # 9º dígito (a Meta devolve o mesmo celular brasileiro com e sem ele) ou,
    # para quem só tem nome de usuário, 'u:' + o ID que a Meta dá.
    """
    CREATE TABLE IF NOT EXISTS wa_contatos (
        id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        conta_id           UUID NOT NULL REFERENCES wa_contas (id) ON DELETE CASCADE,
        chave              TEXT NOT NULL,
        wa_id              TEXT,
        bsuid              TEXT,
        username           TEXT,
        nome               TEXT,                     -- o que nós sabemos
        nome_perfil        TEXT,                     -- o que a pessoa pôs no WhatsApp
        optout_em          TIMESTAMPTZ,              -- pediu para não receber marketing
        optout_motivo      TEXT,
        ultima_entrada_em  TIMESTAMPTZ,              -- última mensagem DELA: abre 24h
        ultima_msg_em      TIMESTAMPTZ,
        ultima_msg_previa  TEXT,
        ultima_msg_direcao TEXT,
        nao_lidas          INTEGER NOT NULL DEFAULT 0,
        criado_em          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (conta_id, chave)
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_contatos_conversa "
    "ON wa_contatos (conta_id, ultima_msg_em DESC) WHERE ultima_msg_em IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_wa_contatos_bsuid "
    "ON wa_contatos (conta_id, bsuid) WHERE bsuid IS NOT NULL",
    """
    CREATE TABLE IF NOT EXISTS wa_mensagens (
        id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        seq           BIGINT GENERATED ALWAYS AS IDENTITY,   -- desempata o mesmo segundo
        conta_id      UUID NOT NULL REFERENCES wa_contas (id) ON DELETE CASCADE,
        contato_id    UUID NOT NULL REFERENCES wa_contatos (id) ON DELETE CASCADE,
        direcao       TEXT NOT NULL CHECK (direcao IN ('entrada', 'saida')),
        wamid         TEXT UNIQUE,                   -- id da Meta; é o que impede duplicar
        tipo          TEXT NOT NULL,
        corpo         TEXT,
        midia_id      TEXT,
        midia_mime    TEXT,
        responde_a    TEXT,
        template_nome TEXT,
        campanha_id   UUID,
        status        TEXT NOT NULL CHECK (status IN
                          ('recebida', 'enviando', 'enviada', 'entregue', 'lida', 'falhou')),
        erro_codigo   INTEGER,
        erro_texto    TEXT,
        categoria     TEXT,                          -- marketing | utility | service…
        cobravel      BOOLEAN,                       -- o que a Meta disse no webhook
        tipo_preco    TEXT,
        autor_id      UUID,
        extra         JSONB NOT NULL DEFAULT '{}'::jsonb,
        criado_em     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        entregue_em   TIMESTAMPTZ,
        lida_em       TIMESTAMPTZ
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_mensagens_conversa "
    "ON wa_mensagens (contato_id, criado_em DESC)",
    "CREATE INDEX IF NOT EXISTS idx_wa_mensagens_campanha "
    "ON wa_mensagens (campanha_id) WHERE campanha_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_wa_mensagens_custo "
    "ON wa_mensagens (conta_id, criado_em) WHERE direcao = 'saida'",
    # Espelho dos modelos da Meta. A aprovação é dela; aqui se cria, envia para
    # análise e acompanha.
    """
    CREATE TABLE IF NOT EXISTS wa_templates (
        id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        conta_id         UUID NOT NULL REFERENCES wa_contas (id) ON DELETE CASCADE,
        meta_id          TEXT,
        nome             TEXT NOT NULL,
        idioma           TEXT NOT NULL,
        categoria        TEXT,
        status           TEXT NOT NULL DEFAULT 'PENDING',
        motivo           TEXT,
        componentes      JSONB NOT NULL DEFAULT '[]'::jsonb,
        sincronizado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (conta_id, nome, idioma)
    )""",
    """
    CREATE TABLE IF NOT EXISTS wa_campanhas (
        id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        conta_id        UUID NOT NULL REFERENCES wa_contas (id) ON DELETE CASCADE,
        nome            TEXT NOT NULL,
        template_id     UUID NOT NULL REFERENCES wa_templates (id),
        valores_corpo   JSONB NOT NULL DEFAULT '[]'::jsonb,
        valor_cabecalho TEXT,
        nome_padrao     TEXT,                        -- usado quando o contato não tem nome
        status          TEXT NOT NULL DEFAULT 'rascunho' CHECK (status IN
                            ('rascunho', 'enviando', 'pausada', 'concluida', 'cancelada')),
        pausa_motivo    TEXT,
        teste_em        TIMESTAMPTZ,                 -- um envio de teste deu certo
        runner          TEXT,                        -- quem está enviando agora
        runner_ate      TIMESTAMPTZ,                 -- até quando esse "quem" vale
        criado_por      UUID,
        criado_em       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        iniciado_em     TIMESTAMPTZ,
        concluido_em    TIMESTAMPTZ
    )""",
    # A fila. Um destinatário por linha; 'incerto' = caiu no meio e não se
    # repete sozinho, porque repetir pode ser mandar (e pagar) duas vezes.
    """
    CREATE TABLE IF NOT EXISTS wa_campanha_envios (
        id           BIGSERIAL PRIMARY KEY,
        campanha_id  UUID NOT NULL REFERENCES wa_campanhas (id) ON DELETE CASCADE,
        contato_id   UUID NOT NULL REFERENCES wa_contatos (id) ON DELETE CASCADE,
        nome         TEXT,
        status       TEXT NOT NULL DEFAULT 'pendente' CHECK (status IN
                         ('pendente', 'enviando', 'enviado', 'falhou', 'pulado', 'incerto')),
        mensagem_id  UUID,
        erro         TEXT,
        tentado_em   TIMESTAMPTZ,
        UNIQUE (campanha_id, contato_id)
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_envios_fila "
    "ON wa_campanha_envios (campanha_id, id) WHERE status = 'pendente'",
) + tuple(f'ALTER TABLE {t} ENABLE ROW LEVEL SECURITY' for t in TABELAS)


def garantir():
    """Cria o que falta, numa transação só. Idempotente.

    A trava é porque os workers sobem juntos: dois CREATE TABLE IF NOT EXISTS
    simultâneos da mesma tabela dão erro de chave duplicada no catálogo.
    """
    with portas.get_cursor() as cur:
        cur.execute('SELECT pg_advisory_xact_lock(20261212)')
        for comando in DDL:
            cur.execute(comando)
