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
           'wa_campanhas', 'wa_campanha_envios',
           'wa_orgs', 'wa_membros', 'wa_convites', 'wa_pagamentos',
           'wa_ia_config', 'wa_ia_agentes', 'wa_ia_conhecimento', 'wa_ia_conversas',
           'wa_ia_execucoes', 'wa_listas', 'wa_lista_pessoas')

DDL = (
    # Quem é dono dos números. `interna` é a casa (uma só): sem cobrança, sem
    # limite, a única que enxerga o CRM. `parceiro` revende: os clientes dele
    # apontam para ele em `parceiro_id` e usam o limite do plano dele.
    """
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
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_wa_orgs_interna ON wa_orgs (interna) WHERE interna",
    "CREATE INDEX IF NOT EXISTS idx_wa_orgs_parceiro ON wa_orgs (parceiro_id) "
    "WHERE parceiro_id IS NOT NULL",
    # Quem entra no painel do cliente. Um usuário, um cliente.
    """
    CREATE TABLE IF NOT EXISTS wa_membros (
        org_id         UUID NOT NULL REFERENCES wa_orgs (id) ON DELETE CASCADE,
        user_id        UUID NOT NULL UNIQUE,
        papel          TEXT NOT NULL DEFAULT 'atendente' CHECK (papel IN ('dono', 'atendente')),
        termos_versao  TEXT,
        termos_em      TIMESTAMPTZ,
        criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (org_id, user_id)
    )""",
    # Convite por link: só o hash fica aqui; o link aparece uma vez.
    """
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
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_convites_org ON wa_convites (org_id) WHERE usado_em IS NULL",
    # O que foi recebido de cada cliente (lançado à mão ou pelo gateway).
    """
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
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_wa_pagamentos_ref ON wa_pagamentos (referencia) "
    "WHERE referencia IS NOT NULL",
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
    # Número sem cliente não aparece para ninguém: toda leitura filtra por org_id.
    "ALTER TABLE wa_contas ADD COLUMN IF NOT EXISTS org_id UUID REFERENCES wa_orgs (id)",
    "CREATE INDEX IF NOT EXISTS idx_wa_contas_org ON wa_contas (org_id)",
    # A casa nasce sozinha e herda os números de antes de existir cliente.
    "INSERT INTO wa_orgs (nome, interna, plano, situacao) "
    "SELECT 'Uso interno', TRUE, 'interno', 'ativa' "
    "WHERE NOT EXISTS (SELECT 1 FROM wa_orgs WHERE interna)",
    "UPDATE wa_contas SET org_id = (SELECT id FROM wa_orgs WHERE interna) WHERE org_id IS NULL",

    # ── Pré-atendimento por IA ──
    # A chave é do cliente (cifrada); roteiro, base, resumos e registro são nossos.
    "ALTER TABLE wa_orgs ADD COLUMN IF NOT EXISTS ia_liberada BOOLEAN NOT NULL DEFAULT FALSE",
    "UPDATE wa_orgs SET ia_liberada = TRUE WHERE interna AND NOT ia_liberada",
    "ALTER TABLE wa_mensagens ADD COLUMN IF NOT EXISTS por_ia BOOLEAN NOT NULL DEFAULT FALSE",
    """
    CREATE TABLE IF NOT EXISTS wa_ia_config (
        org_id         UUID PRIMARY KEY REFERENCES wa_orgs (id) ON DELETE CASCADE,
        provedor       TEXT NOT NULL CHECK (provedor IN ('anthropic', 'openai')),
        modelo         TEXT NOT NULL,
        chave          TEXT NOT NULL,            -- cifrada; nunca volta para a tela
        chave_final    TEXT,                     -- 4 últimos caracteres, para reconhecer
        ultimo_erro    TEXT,
        ultimo_erro_em TIMESTAMPTZ,
        atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )""",
    # Um agente por número.
    """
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
    )""",
    """
    CREATE TABLE IF NOT EXISTS wa_ia_conhecimento (
        id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        conta_id       UUID NOT NULL REFERENCES wa_contas (id) ON DELETE CASCADE,
        titulo         TEXT NOT NULL,
        texto          TEXT NOT NULL,
        criado_por     UUID,
        criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_ia_conhecimento ON wa_ia_conhecimento (conta_id)",
    # O que a IA sabe de cada conversa. `pendente_desde` é a fila: preenchido =
    # o contato escreveu e ninguém respondeu ainda. `estado` 'humano' = a IA saiu.
    """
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
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_ia_fila ON wa_ia_conversas (pendente_desde) "
    "WHERE pendente_desde IS NOT NULL",
    """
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
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_ia_execucoes ON wa_ia_execucoes (conta_id, criado_em)",
    # Lista de pessoas que o cliente sobe para disparar. É da empresa (vale para
    # qualquer número dela). Os totais são a conferência feita na subida.
    """
    CREATE TABLE IF NOT EXISTS wa_listas (
        id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        org_id            UUID NOT NULL REFERENCES wa_orgs (id) ON DELETE CASCADE,
        nome              TEXT NOT NULL,
        arquivo           TEXT,
        linhas            INTEGER NOT NULL DEFAULT 0,
        validos           INTEGER NOT NULL DEFAULT 0,
        brasil            INTEGER NOT NULL DEFAULT 0,
        fora              INTEGER NOT NULL DEFAULT 0,
        invalidos         INTEGER NOT NULL DEFAULT 0,
        repetidos         INTEGER NOT NULL DEFAULT 0,
        corrigidos        INTEGER NOT NULL DEFAULT 0,
        sem_nome          INTEGER NOT NULL DEFAULT 0,
        paises            JSONB NOT NULL DEFAULT '[]'::jsonb,
        invalidos_amostra JSONB NOT NULL DEFAULT '[]'::jsonb,
        criado_por        UUID,
        criado_em         TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_wa_listas_org ON wa_listas (org_id, criado_em DESC)",
    # `chave` é a identidade do telefone (core.chave_telefone): a mesma pessoa
    # não entra duas vezes e casa com wa_contatos para achar quem pediu para sair.
    """
    CREATE TABLE IF NOT EXISTS wa_lista_pessoas (
        lista_id  UUID NOT NULL REFERENCES wa_listas (id) ON DELETE CASCADE,
        chave     TEXT NOT NULL,
        wa_id     TEXT NOT NULL,
        nome      TEXT,
        pais      TEXT,
        PRIMARY KEY (lista_id, chave)
    )""",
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
