"""
Quem paga e quem entra: clientes, parceiros, equipe, convites, plano e uso.

Três tipos de dono de número (`wa_orgs`):

- a **casa** (`interna`): nós. Sem cobrança, sem limite, administra todo mundo.
- **cliente**: compra direto da casa, tem plano e validade próprios.
- **parceiro**: gestor ou agência que revende. Tem plano e validade próprios
  e cria os clientes dele (`parceiro_id`), que usam o limite do parceiro e
  não têm cobrança com a casa. Parceiro parado = clientes dele sem envio.

"Agora" é sempre o do banco: vencimento e carência são comparados em SQL.
Este arquivo não importa `core` (é o `core` que importa daqui).
"""

import hashlib
import json
import logging
import os
import re
import secrets

from modules.wa import portas
from modules.wa.erros import ErroDeUso, ErroGeral, SemPermissao

logger = logging.getLogger(__name__)

TERMOS_VERSAO = '2026-12-12'
TESTE_DIAS = 14
CARENCIA_DIAS = 5           # depois de vencer, quantos dias ainda envia
CONVITE_DIAS = 7
SENHA_MIN = 10
FUSO = 'America/Sao_Paulo'

# Limites e preço de tabela. `None` = sem limite. O valor é referência para a
# tela; o que vale para cada cliente pode ser trocado no cadastro dele.
# WA_PLANOS (JSON) troca a tabela inteira sem deploy.
_PLANOS_PADRAO = {
    'teste':     {'nome': 'Teste grátis', 'numeros': 1, 'usuarios': 2, 'valor': 0},
    'essencial': {'nome': 'Essencial', 'numeros': 1, 'usuarios': 3, 'valor': 97},
    'equipe':    {'nome': 'Equipe', 'numeros': 3, 'usuarios': 10, 'valor': 197},
    'agencia':   {'nome': 'Agência', 'numeros': 10, 'usuarios': 30, 'valor': 497},
    'parceiro':  {'nome': 'Atendido por parceiro', 'numeros': None, 'usuarios': None, 'valor': 0},
    'interno':   {'nome': 'Uso interno', 'numeros': None, 'usuarios': None, 'valor': 0},
}
_SO_DA_CASA = ('parceiro', 'interno')       # não aparecem para escolher
SITUACOES = ('teste', 'ativa', 'bloqueada', 'cancelada')
PAPEIS = ('dono', 'atendente')

_EMAIL = re.compile(r'^[^@\s]{1,64}@[^@\s]+\.[^@\s]{2,}$')


def planos():
    tabela = {k: dict(v) for k, v in _PLANOS_PADRAO.items()}
    bruto = (os.getenv('WA_PLANOS') or '').strip()
    if bruto:
        try:
            for chave, dados in json.loads(bruto).items():
                tabela[chave] = {**tabela.get(chave, {'nome': chave, 'numeros': 1, 'usuarios': 1,
                                                      'valor': 0}), **dados}
        except (ValueError, AttributeError, TypeError) as e:
            logger.error(f'[wa] WA_PLANOS ilegível, usando a tabela padrão: {e}')
    return tabela


def planos_a_venda():
    return [{'chave': k, **v} for k, v in planos().items() if k not in _SO_DA_CASA]


# ── Leitura ──────────────────────────────────────────────────────────────────

_ORG = f"""o.id, o.nome, o.interna, o.tipo, o.parceiro_id, o.plano, o.situacao, o.valido_ate,
    o.max_numeros, o.max_usuarios, o.valor_mensal, o.link_pagamento, o.contato_nome,
    o.contato_email, o.contato_fone, o.documento, o.obs, o.criado_em, o.ia_liberada,
    (o.valido_ate IS NOT NULL AND o.valido_ate < NOW()) AS vencida,
    (o.valido_ate IS NOT NULL
        AND o.valido_ate + make_interval(days => {int(CARENCIA_DIAS)}) < NOW()) AS sem_carencia,
    CEIL(EXTRACT(EPOCH FROM (o.valido_ate - NOW())) / 86400.0)::int AS dias"""

_MES = (f"date_trunc('month', NOW() AT TIME ZONE '{FUSO}') AT TIME ZONE '{FUSO}'")


def _limpo(row):
    if row is None:
        return None
    saida = {}
    for k, v in dict(row).items():
        if hasattr(v, 'isoformat'):
            v = v.isoformat()
        elif v.__class__.__name__ == 'UUID':
            v = str(v)
        elif v.__class__.__name__ == 'Decimal':
            v = float(v)
        saida[k] = v
    return saida


def _dias(n):
    return 'hoje' if n <= 0 else ('amanhã' if n == 1 else f'em {n} dias')


def _acesso_proprio(o):
    """(entra, envia, aviso) olhando só para a própria conta."""
    if o['interna']:
        return True, True, None
    situacao, dias = o['situacao'], o['dias']
    if situacao == 'cancelada':
        return False, False, 'Conta cancelada. Fale com o suporte.'
    if situacao == 'bloqueada':
        return True, False, 'Conta bloqueada: dá para ler, mas não para enviar. Fale com o suporte.'
    if situacao == 'teste':
        if o['vencida']:
            return True, False, 'O teste grátis acabou. Assine para voltar a enviar.'
        if dias is not None and dias <= 3:
            return True, True, f'O teste grátis acaba {_dias(dias)}.'
        return True, True, None
    if o['sem_carencia']:
        return True, False, 'Assinatura vencida. Regularize o pagamento para voltar a enviar.'
    if o['vencida']:
        return True, True, (f'A assinatura venceu. Os envios param {CARENCIA_DIAS} dias '
                            'depois do vencimento.')
    if dias is not None and dias <= 5:
        return True, True, f'A assinatura vence {_dias(dias)}.'
    return True, True, None


def _montar(row, parceiro=None):
    o = _limpo(row)
    entra, envia, aviso = _acesso_proprio(o)
    if o['parceiro_id']:
        parceiro = parceiro or _linha(o['parceiro_id'])
        p_entra, p_envia, _ = _acesso_proprio(_limpo(parceiro)) if parceiro else (False, False, None)
        if not p_entra:
            entra, envia, aviso = False, False, 'Conta suspensa. Fale com quem atende você.'
        elif envia and not p_envia:
            envia, aviso = False, 'Envios suspensos. Fale com quem atende você.'
    tabela = planos()
    plano = tabela.get(o['plano']) or tabela['teste']
    o['plano_nome'] = plano['nome']
    o['limites'] = {
        'numeros': o['max_numeros'] if o['max_numeros'] is not None else plano['numeros'],
        'usuarios': o['max_usuarios'] if o['max_usuarios'] is not None else plano['usuarios'],
        'valor': o['valor_mensal'] if o['valor_mensal'] is not None else plano['valor'],
    }
    o['acesso'] = {'entra': entra, 'envia': envia, 'aviso': aviso}
    if o['parceiro_id']:        # a IA do cliente de parceiro é a do parceiro
        o['ia_liberada'] = bool(parceiro and parceiro['ia_liberada'])
    return o


def _linha(org_id):
    return portas.fetch_one(f'SELECT {_ORG} FROM wa_orgs o WHERE o.id = %s', (str(org_id),))


def obter(org_id):
    row = _linha(org_id) if org_id else None
    return _montar(row) if row else None


def da_casa():
    row = portas.fetch_one(f'SELECT {_ORG} FROM wa_orgs o WHERE o.interna')
    return _montar(row) if row else None


def _pagador(org):
    """Quem tem o plano: o parceiro, se houver; senão a própria conta."""
    return obter(org['parceiro_id']) if org.get('parceiro_id') else org


_ARVORE = '(SELECT id FROM wa_orgs WHERE id = %s OR parceiro_id = %s)'


# ── Quem é quem no pedido ────────────────────────────────────────────────────

def contexto(user_id, eh_da_casa, org_pedida=None):
    """De quem são os dados que este usuário vê agora.

    `org_pedida` é a conta em que a casa ou um parceiro entrou para dar
    suporte; só vale se a pessoa de fato administra aquela conta.
    Devolve None para quem não tem conta nenhuma.
    """
    if eh_da_casa:
        base, papel = da_casa(), 'dono'
    else:
        m = portas.fetch_one('SELECT org_id, papel FROM wa_membros WHERE user_id = %s',
                             (str(user_id),))
        base, papel = (obter(m['org_id']), m['papel']) if m else (None, None)
    if not base:
        return None
    gere = bool(eh_da_casa or (base['tipo'] == 'parceiro' and papel == 'dono'))
    ctx = {'org': base, 'papel': papel, 'da_casa': bool(eh_da_casa), 'gere': gere,
           'base': base, 'suporte': False}
    if org_pedida and gere and str(org_pedida) != base['id']:
        alvo = obter(org_pedida)
        if (alvo and not alvo['interna'] and alvo['acesso']['entra']
                and (eh_da_casa or alvo['parceiro_id'] == base['id'])):
            ctx.update(org=alvo, papel='dono', suporte=True)
    return ctx


_PERTENCE = {
    'conta': 'SELECT 1 AS x FROM wa_contas WHERE id = %s AND org_id = %s',
    'contato': """SELECT 1 AS x FROM wa_contatos t JOIN wa_contas c ON c.id = t.conta_id
                  WHERE t.id = %s AND c.org_id = %s""",
    'mensagem': """SELECT 1 AS x FROM wa_mensagens t JOIN wa_contas c ON c.id = t.conta_id
                   WHERE t.id = %s AND c.org_id = %s""",
    'campanha': """SELECT 1 AS x FROM wa_campanhas t JOIN wa_contas c ON c.id = t.conta_id
                   WHERE t.id = %s AND c.org_id = %s""",
    'lista': 'SELECT 1 AS x FROM wa_listas WHERE id = %s AND org_id = %s',
}


def pertence(org_id, tipo, item_id):
    return portas.fetch_one(_PERTENCE[tipo], (str(item_id), str(org_id))) is not None


# ── Travas ───────────────────────────────────────────────────────────────────

def exigir_envio(org_id):
    """Levanta se a conta não pode enviar agora (vencida, bloqueada, sem dono)."""
    org = obter(org_id)
    if not org:
        raise ErroGeral('Este número não está ligado a nenhuma conta.')
    if not org['acesso']['envia']:
        raise ErroGeral(org['acesso']['aviso'] or 'Envio indisponível.')


def exigir_vaga_de_numero(org_id):
    org = obter(org_id)
    if not org:
        raise ErroDeUso('Conta não encontrada.')
    if not org['acesso']['envia']:
        raise ErroDeUso(org['acesso']['aviso'] or 'Conta sem acesso.')
    pagador = _pagador(org)
    limite = pagador['limites']['numeros']
    if limite is None:
        return
    usados = portas.fetch_one(
        f'SELECT COUNT(*) AS n FROM wa_contas WHERE ativo AND org_id IN {_ARVORE}',
        (pagador['id'], pagador['id']))['n']
    if usados >= limite:
        raise ErroDeUso(f'O plano {pagador["plano_nome"]} permite {limite} número(s) e todos '
                        'estão em uso. Desative um ou mude de plano.')


def _exigir_vaga_de_usuario(cur, org):
    pagador = _pagador(org)
    limite = pagador['limites']['usuarios']
    if limite is None:
        return
    cur.execute(
        f"""SELECT (SELECT COUNT(*) FROM wa_membros WHERE org_id IN {_ARVORE})
                 + (SELECT COUNT(*) FROM wa_convites
                    WHERE usado_em IS NULL AND expira_em > NOW() AND org_id IN {_ARVORE}) AS n""",
        (pagador['id'], pagador['id'], pagador['id'], pagador['id']))
    if cur.fetchone()['n'] >= limite:
        raise ErroDeUso(f'O plano {pagador["plano_nome"]} permite {limite} pessoa(s), contando '
                        'os convites em aberto.')


# ── Equipe e convites ────────────────────────────────────────────────────────

def _email(bruto):
    email = (bruto or '').strip().lower()
    if not _EMAIL.match(email) or len(email) > 200:
        raise ErroDeUso('E-mail inválido.')
    return email


def _hash(token):
    return hashlib.sha256((token or '').encode()).hexdigest()


def equipe(org_id):
    membros = [_limpo(r) for r in portas.fetch_all(
        'SELECT user_id, papel, criado_em FROM wa_membros WHERE org_id = %s ORDER BY criado_em',
        (str(org_id),))]
    emails = portas.emails([m['user_id'] for m in membros])
    for m in membros:
        m['email'] = emails.get(m['user_id'], '(conta removida)')
    convites = [_limpo(r) for r in portas.fetch_all(
        """SELECT id, email, papel, expira_em FROM wa_convites
           WHERE org_id = %s AND usado_em IS NULL AND expira_em > NOW() ORDER BY criado_em""",
        (str(org_id),))]
    return {'membros': membros, 'convites': convites}


def convidar(org_id, email, papel, por=None):
    """Cria o convite e devolve o token do link. O token não fica guardado:
    quem perder o link pede outro."""
    email = _email(email)
    if papel not in PAPEIS:
        raise ErroDeUso('Papel inválido.')
    org = obter(org_id)
    if not org or org['interna']:
        raise ErroDeUso('A equipe da casa entra pelo cadastro do Optimizer, não por convite.')
    if not org['acesso']['entra']:
        raise ErroDeUso(org['acesso']['aviso'])
    token = secrets.token_urlsafe(32)
    with portas.get_cursor() as cur:
        cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (f'wa-equipe-{org["id"]}',))
        # Convite repetido troca o link em vez de gastar outra vaga.
        cur.execute('DELETE FROM wa_convites WHERE org_id = %s AND email = %s '
                    'AND usado_em IS NULL', (org['id'], email))
        _exigir_vaga_de_usuario(cur, org)
        cur.execute(
            f"""INSERT INTO wa_convites (org_id, email, papel, token_hash, criado_por, expira_em)
                VALUES (%s, %s, %s, %s, %s, NOW() + make_interval(days => {int(CONVITE_DIAS)}))""",
            (org['id'], email, papel, _hash(token), por))
    logger.warning(f'[wa] convite de {papel} para a conta {org["id"]} criado por {por}.')
    return token


def cancelar_convite(org_id, convite_id):
    portas.execute('DELETE FROM wa_convites WHERE id = %s AND org_id = %s AND usado_em IS NULL',
                   (str(convite_id), str(org_id)))


def convite_aberto(token):
    """O que mostrar na página do convite, ou None se não vale mais."""
    row = portas.fetch_one(
        """SELECT c.email, c.papel, o.nome AS org_nome FROM wa_convites c
           JOIN wa_orgs o ON o.id = c.org_id
           WHERE c.token_hash = %s AND c.usado_em IS NULL AND c.expira_em > NOW()
             AND o.situacao <> 'cancelada'""", (_hash(token),))
    return dict(row) if row else None


def aceitar_convite(token, senha, aceitou_termos):
    """Cria o usuário, liga ao cliente e gasta o convite, tudo junto."""
    if not aceitou_termos:
        raise ErroDeUso('É preciso aceitar os termos de uso.')
    if len(senha or '') < SENHA_MIN:
        raise ErroDeUso(f'A senha precisa ter pelo menos {SENHA_MIN} caracteres.')
    with portas.get_cursor() as cur:
        cur.execute(
            """SELECT c.id, c.org_id, c.email, c.papel FROM wa_convites c
               JOIN wa_orgs o ON o.id = c.org_id
               WHERE c.token_hash = %s AND c.usado_em IS NULL AND c.expira_em > NOW()
                 AND o.situacao <> 'cancelada' FOR UPDATE OF c""", (_hash(token),))
        convite = cur.fetchone()
        if not convite:
            raise ErroDeUso('Convite inválido ou vencido. Peça um novo.')
        user_id = portas.reativar_usuario(cur, convite['email'], senha)
        if not user_id:
            if portas.email_em_uso(convite['email']):
                raise ErroDeUso('Esse e-mail já tem uma conta. Fale com o suporte.')
            user_id = portas.criar_usuario(cur, convite['email'], senha)
        cur.execute(
            """INSERT INTO wa_membros (org_id, user_id, papel, termos_versao, termos_em)
               VALUES (%s, %s, %s, %s, NOW())""",
            (convite['org_id'], user_id, convite['papel'], TERMOS_VERSAO))
        cur.execute('UPDATE wa_convites SET usado_em = NOW() WHERE id = %s', (convite['id'],))
    logger.warning(f'[wa] convite aceito: usuário {user_id} entrou na conta {convite["org_id"]}.')
    return convite['email']


def reabrir_acesso(org_id, user_id, por):
    """Senha esquecida ou celular perdido: tira o acesso atual e devolve um
    convite novo para o mesmo e-mail e papel. Ao aceitar, a pessoa volta com
    senha e segundo fator novos (portas.reativar_usuario)."""
    membro = portas.fetch_one('SELECT papel FROM wa_membros WHERE org_id = %s AND user_id = %s',
                              (str(org_id), str(user_id)))
    email = portas.emails([str(user_id)]).get(str(user_id))
    if not membro or not email:
        raise ErroDeUso('Essa pessoa não está na equipe.')
    remover_membro(org_id, user_id, por, pela_gestao=True)
    return convidar(org_id, email, membro['papel'], por)


def remover_membro(org_id, user_id, por, pela_gestao=False):
    """`pela_gestao`: a casa (ou o parceiro) mexendo na equipe do cliente pode
    tirar o único dono, para trocar quem responde pela conta."""
    if str(user_id) == str(por):
        raise ErroDeUso('Você não pode remover a si mesmo.')
    with portas.get_cursor() as cur:
        cur.execute('SELECT papel FROM wa_membros WHERE org_id = %s AND user_id = %s FOR UPDATE',
                    (str(org_id), str(user_id)))
        membro = cur.fetchone()
        if not membro:
            raise ErroDeUso('Essa pessoa não está na equipe.')
        if membro['papel'] == 'dono' and not pela_gestao:
            cur.execute("SELECT COUNT(*) AS n FROM wa_membros WHERE org_id = %s AND papel = 'dono'",
                        (str(org_id),))
            if cur.fetchone()['n'] <= 1:
                raise ErroDeUso('A conta precisa de pelo menos um dono.')
        cur.execute('DELETE FROM wa_membros WHERE org_id = %s AND user_id = %s',
                    (str(org_id), str(user_id)))
        portas.desligar_usuario(cur, user_id)
    logger.warning(f'[wa] usuário {user_id} removido da conta {org_id} por {por}.')


# ── Uso ──────────────────────────────────────────────────────────────────────

def uso(org_id):
    """O mês corrente (de Brasília) da conta: o que saiu, o que entrou e o que ocupa."""
    org_id = str(org_id)
    linhas = portas.fetch_all(
        f"""SELECT COALESCE(m.categoria, 'sem categoria') AS categoria, COUNT(*) AS enviadas,
                   COUNT(*) FILTER (WHERE m.cobravel) AS cobradas
            FROM wa_mensagens m JOIN wa_contas c ON c.id = m.conta_id
            WHERE c.org_id = %s AND m.direcao = 'saida' AND m.status <> 'falhou'
              AND m.criado_em >= {_MES}
            GROUP BY 1 ORDER BY 1""", (org_id,))
    resto = portas.fetch_one(
        f"""SELECT (SELECT COUNT(*) FROM wa_mensagens m JOIN wa_contas c ON c.id = m.conta_id
                    WHERE c.org_id = %s AND m.direcao = 'entrada' AND m.criado_em >= {_MES}) AS recebidas,
                   (SELECT COUNT(*) FROM wa_contas WHERE org_id = %s AND ativo) AS numeros,
                   (SELECT COUNT(*) FROM wa_membros WHERE org_id = %s) AS usuarios""",
        (org_id, org_id, org_id))
    return {'categorias': [dict(r) for r in linhas],
            'enviadas': sum(r['enviadas'] for r in linhas), **dict(resto)}


# ── Administração (a casa e os parceiros) ────────────────────────────────────

def _gestor(ctx):
    """None = a casa (vê todos). Senão, o id do parceiro (vê só os dele)."""
    if not ctx or not ctx['gere']:
        raise SemPermissao('Só quem administra clientes pode fazer isso.')
    return None if ctx['da_casa'] else ctx['base']['id']


def exigir_gestao(ctx, org_id):
    """A conta `org_id` é administrada por quem está pedindo? Devolve a conta."""
    gestor = _gestor(ctx)
    org = obter(org_id)
    if not org or org['interna'] or (gestor and org['parceiro_id'] != gestor):
        raise SemPermissao('Cliente não encontrado.')
    return org


def listar(ctx):
    gestor = _gestor(ctx)
    filtro, params = ('o.parceiro_id = %s', (gestor,)) if gestor else ('NOT o.interna', ())
    linhas = portas.fetch_all(
        f"""SELECT {_ORG}, p.nome AS parceiro_nome,
                   (SELECT COUNT(*) FROM wa_contas c WHERE c.org_id = o.id AND c.ativo) AS numeros,
                   (SELECT COUNT(*) FROM wa_membros m WHERE m.org_id = o.id) AS usuarios,
                   (SELECT COUNT(*) FROM wa_orgs f WHERE f.parceiro_id = o.id) AS clientes,
                   (SELECT COUNT(*) FROM wa_mensagens m JOIN wa_contas c ON c.id = m.conta_id
                    WHERE c.org_id = o.id AND m.direcao = 'saida' AND m.status <> 'falhou'
                      AND m.criado_em >= {_MES}) AS enviadas_mes
            FROM wa_orgs o LEFT JOIN wa_orgs p ON p.id = o.parceiro_id
            WHERE {filtro}
            ORDER BY COALESCE(p.nome, o.nome), o.parceiro_id NULLS FIRST, o.nome""", params)
    saida = []
    for r in linhas:
        extra = {k: r[k] for k in ('parceiro_nome', 'numeros', 'usuarios', 'clientes', 'enviadas_mes')}
        saida.append({**_montar(r), **extra})
    return saida


def _texto(dados, chave, maximo=200):
    valor = (dados.get(chave) or '').strip()
    return valor[:maximo] or None


def _inteiro(dados, chave):
    valor = dados.get(chave)
    if valor in (None, ''):
        return None
    try:
        numero = int(valor)
    except (TypeError, ValueError):
        raise ErroDeUso('Limite inválido.') from None
    if not 0 <= numero <= 10000:
        raise ErroDeUso('Limite inválido.')
    return numero


def _dinheiro(dados, chave):
    valor = dados.get(chave)
    if valor in (None, ''):
        return None
    try:
        numero = round(float(str(valor).replace(',', '.')), 2)
    except (TypeError, ValueError):
        raise ErroDeUso('Valor inválido.') from None
    if not 0 <= numero <= 1000000:
        raise ErroDeUso('Valor inválido.')
    return numero


def _link(dados, chave):
    valor = _texto(dados, chave, 500)
    if valor and not valor.lower().startswith('https://'):
        raise ErroDeUso('O link de pagamento precisa começar com https://')
    return valor


_DATA = re.compile(r'^\d{4}-\d{2}-\d{2}$')
# Data digitada é de Brasília: vale até o fim daquele dia lá, não em UTC.
_FIM_DO_DIA = f"(((%s::date + 1)::timestamp AT TIME ZONE '{FUSO}') - INTERVAL '1 second')"


def criar(ctx, dados, por=None):
    """Cria o cliente (ou parceiro) e, se veio e-mail, o convite do dono."""
    gestor = _gestor(ctx)
    nome = _texto(dados, 'nome', 120)
    if not nome:
        raise ErroDeUso('Dê um nome ao cliente.')
    email_dono = _email(dados['email']) if (dados.get('email') or '').strip() else None
    if gestor:
        if not ctx['base']['acesso']['envia']:
            raise ErroDeUso(ctx['base']['acesso']['aviso'] or 'Conta sem acesso.')
        tipo, plano, situacao, dias = 'cliente', 'parceiro', 'ativa', None
    else:
        tipo = 'parceiro' if dados.get('tipo') == 'parceiro' else 'cliente'
        plano = dados.get('plano') or 'teste'
        if plano not in planos() or plano in _SO_DA_CASA:
            raise ErroDeUso('Plano inválido.')
        situacao = 'teste' if plano == 'teste' else 'ativa'
        dias = TESTE_DIAS if plano == 'teste' else 30
    row = portas.execute_returning(
        """INSERT INTO wa_orgs (nome, tipo, parceiro_id, plano, situacao, valido_ate,
                                contato_nome, contato_email, contato_fone, documento, obs)
           VALUES (%s, %s, %s, %s, %s, NOW() + make_interval(days => %s), %s, %s, %s, %s, %s)
           RETURNING id""",
        (nome, tipo, gestor, plano, situacao, dias, _texto(dados, 'contato_nome'),
         email_dono or _texto(dados, 'contato_email'), _texto(dados, 'contato_fone', 40),
         _texto(dados, 'documento', 40), _texto(dados, 'obs', 2000)))
    org_id = str(row['id'])
    logger.warning(f'[wa] conta {org_id} ({tipo}) criada por {por}.')
    token = convidar(org_id, email_dono, 'dono', por) if email_dono else None
    return {'org': obter(org_id), 'convite': token}


def atualizar(ctx, org_id, dados, por=None):
    gestor = _gestor(ctx)
    org = exigir_gestao(ctx, org_id)
    campos, valores = [], []

    def por_campo(coluna, valor):
        campos.append(f'{coluna} = %s')
        valores.append(valor)

    if 'nome' in dados:
        nome = _texto(dados, 'nome', 120)
        if not nome:
            raise ErroDeUso('Dê um nome ao cliente.')
        por_campo('nome', nome)
    for chave, maximo in (('contato_nome', 200), ('contato_email', 200), ('contato_fone', 40),
                          ('documento', 40), ('obs', 2000)):
        if chave in dados:
            por_campo(chave, _texto(dados, chave, maximo))
    if 'situacao' in dados:
        situacao = dados['situacao']
        permitidas = ('ativa', 'bloqueada', 'cancelada') if gestor else SITUACOES
        if situacao not in permitidas:
            raise ErroDeUso('Situação inválida.')
        por_campo('situacao', situacao)
    if not gestor:       # plano, limite, preço e validade são só da casa
        if 'plano' in dados:
            if dados['plano'] not in planos() or dados['plano'] == 'interno':
                raise ErroDeUso('Plano inválido.')
            por_campo('plano', dados['plano'])
        if 'tipo' in dados and not org['parceiro_id']:
            por_campo('tipo', 'parceiro' if dados['tipo'] == 'parceiro' else 'cliente')
        if 'max_numeros' in dados:
            por_campo('max_numeros', _inteiro(dados, 'max_numeros'))
        if 'max_usuarios' in dados:
            por_campo('max_usuarios', _inteiro(dados, 'max_usuarios'))
        if 'valor_mensal' in dados:
            por_campo('valor_mensal', _dinheiro(dados, 'valor_mensal'))
        if 'link_pagamento' in dados:
            por_campo('link_pagamento', _link(dados, 'link_pagamento'))
        if 'ia_liberada' in dados and not org['parceiro_id']:
            por_campo('ia_liberada', bool(dados['ia_liberada']))
        if 'valido_ate' in dados:
            data = (dados.get('valido_ate') or '').strip()
            if not data:
                campos.append('valido_ate = NULL')
            elif _DATA.match(data):
                campos.append(f'valido_ate = {_FIM_DO_DIA}')
                valores.append(data)
            else:
                raise ErroDeUso('Data inválida.')
    if campos:
        try:
            portas.execute(f'UPDATE wa_orgs SET {", ".join(campos)}, atualizado_em = NOW() '
                           'WHERE id = %s', (*valores, org['id']))
        except Exception as e:
            if 'date' in str(e).lower():
                raise ErroDeUso('Data inválida.') from None
            raise
        logger.warning(f'[wa] conta {org["id"]} alterada por {por}: '
                       f'{", ".join(c.split(" =")[0] for c in campos)}.')
    return obter(org['id'])


def registrar_pagamento(ctx, org_id, dados, por=None):
    """Lança um pagamento recebido e empurra a validade. Só a casa."""
    if not ctx or not ctx['da_casa']:
        raise SemPermissao('Só a casa lança pagamento.')
    org = exigir_gestao(ctx, org_id)
    if org['parceiro_id']:
        raise ErroDeUso('Este cliente é de um parceiro: a cobrança é com o parceiro.')
    valor = _dinheiro(dados, 'valor')
    if valor is None:
        raise ErroDeUso('Informe o valor recebido.')
    try:
        meses = int(dados.get('meses') or 1)
    except (TypeError, ValueError):
        meses = 0
    if not 1 <= meses <= 24:
        raise ErroDeUso('Meses: de 1 a 24.')
    with portas.get_cursor() as cur:
        # Quem ainda está em dia soma a partir do vencimento; quem atrasou ou
        # estava em teste, a partir de agora.
        cur.execute(
            """UPDATE wa_orgs SET
                   valido_ate = GREATEST(
                       CASE WHEN situacao = 'ativa' THEN COALESCE(valido_ate, NOW()) ELSE NOW() END,
                       NOW()) + make_interval(months => %s),
                   situacao = 'ativa', atualizado_em = NOW()
               WHERE id = %s RETURNING valido_ate""", (meses, org['id']))
        ate = cur.fetchone()['valido_ate']
        cur.execute(
            """INSERT INTO wa_pagamentos (org_id, valor, valido_ate, forma, referencia, obs,
                                          registrado_por)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            (org['id'], valor, ate, _texto(dados, 'forma', 40), _texto(dados, 'referencia', 120),
             _texto(dados, 'obs', 500), por))
    logger.warning(f'[wa] pagamento de {valor} lançado na conta {org["id"]} por {por}.')
    return obter(org['id'])


def pagamentos(org_id, limite=24):
    return [_limpo(r) for r in portas.fetch_all(
        """SELECT valor, valido_ate, forma, obs, criado_em FROM wa_pagamentos
           WHERE org_id = %s ORDER BY criado_em DESC LIMIT %s""", (str(org_id), int(limite)))]
