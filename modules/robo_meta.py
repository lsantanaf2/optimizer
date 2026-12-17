"""
Token do robô da agência (usuário do sistema "Optimizer" no portfólio SK).

Convive com o token pessoal: o robô atende só as contas de anúncio atribuídas
a ele no portfólio, e as demais seguem no token de antes. Assim os clientes
migram um a um, sem trocar tudo de uma vez.

Uma linha só em `meta_robo`, com o token cifrado. A lista de contas é lida da
Meta ao salvar o token e no botão "Atualizar contas" — nunca no meio de um
request de dashboard.
"""

import json
import logging
import os
import time

from modules.database import execute, fetch_one
from modules.meta_client import GRAPH_BASE, meta_get, meta_get_paginated
from modules.token_crypto import decrypt_token, encrypt_token

logger = logging.getLogger(__name__)

_TTL = 60                       # s por worker; salvar/remover chega aos outros nesse prazo
_cache = {'dados': None, 'at': None}

# Sem ads_management o robô não cria anúncio; as outras só limitam telas.
ESCOPO_OBRIGATORIO = 'ads_management'
ESCOPOS_DESEJADOS = ('ads_read', 'pages_show_list', 'pages_manage_ads',
                     'pages_read_engagement', 'instagram_basic', 'leads_retrieval')


class ErroRobo(Exception):
    """Motivo, já em português, para o token não ter sido aceito."""


def _so_digitos(conta):
    return str(conta or '').strip().removeprefix('act_')


def _carregar():
    """{'token', 'contas': {id: nome}} ou None. Erro de banco não entra no cache."""
    agora = time.monotonic()
    if _cache['at'] is not None and agora - _cache['at'] < _TTL:
        return _cache['dados']
    try:
        row = fetch_one("""SELECT access_token, contas FROM meta_robo
                           WHERE id = 1 AND (expires_at IS NULL OR expires_at > NOW())""")
        dados = {'token': decrypt_token(row['access_token']),
                 'contas': row['contas'] or {}} if row else None
    except Exception as e:
        logger.error(f'[robo] token não lido: {e}')
        return None
    _cache.update(dados=dados, at=agora)
    return dados


def _esquecer():
    _cache.update(dados=None, at=None)


def token_da_conta(conta):
    """Token do robô se a conta está com ele; senão None (vale o token pessoal)."""
    conta = _so_digitos(conta)
    if not conta:
        return None
    dados = _carregar()
    return dados['token'] if dados and conta in dados['contas'] else None


def token_geral():
    """Token do robô para o que não é de uma conta só (listas de contas e páginas).

    Vale para quem não conectou o Facebook: o Optimizer funciona só com as
    contas do robô.
    """
    dados = _carregar()
    return dados['token'] if dados else None


def contas_do_robo(campos='name,account_id,account_status'):
    """Contas do robô lidas da Meta agora, para somar às listas do token pessoal.

    Conta que só o robô enxerga (cliente que entrou só pela SK) não vem no
    /me/adaccounts da pessoa. Sem robô ou com a Meta falhando, devolve [] e a
    lista segue só com as contas da pessoa.
    """
    dados = _carregar()
    if not dados:
        return []
    try:
        return meta_get_paginated(f'{GRAPH_BASE}/me/adaccounts', {
            'fields': campos, 'limit': 200, 'access_token': dados['token']})
    except Exception as e:
        logger.warning(f'[robo] contas não lidas para a lista: {e}')
        return []


def _contas_do_token(token):
    lista = meta_get_paginated(f'{GRAPH_BASE}/me/adaccounts', {
        'fields': 'name,account_id', 'limit': 200, 'access_token': token})
    return {c['account_id']: c.get('name') or c['account_id'] for c in lista}


def salvar(token):
    """Confere o token na Meta e guarda. Levanta ErroRobo se não serve."""
    app_id, app_secret = os.getenv('APP_ID'), os.getenv('APP_SECRET')
    info = meta_get(f'{GRAPH_BASE}/debug_token', {
        'input_token': token, 'access_token': f'{app_id}|{app_secret}'}).get('data') or {}
    if not info.get('is_valid'):
        raise ErroRobo('A Meta não reconhece esse token. Gere outro e cole inteiro.')
    if str(info.get('app_id')) != str(app_id):
        raise ErroRobo('Esse token é de outro app. Gere de novo escolhendo o app OPT V2.')
    if info.get('type') != 'SYSTEM_USER':
        raise ErroRobo('Esse token é de uma pessoa, não do robô.')
    escopos = info.get('scopes') or []
    if ESCOPO_OBRIGATORIO not in escopos:
        raise ErroRobo(f'Faltou a permissão {ESCOPO_OBRIGATORIO}. Gere de novo marcando ela.')
    contas = _contas_do_token(token)
    if not contas:
        raise ErroRobo('O robô não tem nenhuma conta de anúncios atribuída.')
    # expires_at 0 = não vence
    execute("""INSERT INTO meta_robo (id, access_token, meta_user_id, contas, escopos, expires_at)
               VALUES (1, %s, %s, %s, %s, to_timestamp(%s))
               ON CONFLICT (id) DO UPDATE SET
                   access_token = EXCLUDED.access_token, meta_user_id = EXCLUDED.meta_user_id,
                   contas = EXCLUDED.contas, escopos = EXCLUDED.escopos,
                   expires_at = EXCLUDED.expires_at, updated_at = NOW()""",
            (encrypt_token(token), str(info.get('user_id') or ''), json.dumps(contas),
             ','.join(sorted(escopos)), info.get('expires_at') or None))
    _esquecer()


def atualizar_contas():
    """Relê da Meta as contas atribuídas ao robô."""
    dados = _carregar()
    if not dados:
        raise ErroRobo('O robô não está conectado.')
    execute('UPDATE meta_robo SET contas = %s, updated_at = NOW() WHERE id = 1',
            (json.dumps(_contas_do_token(dados['token'])),))
    _esquecer()


def remover():
    execute('DELETE FROM meta_robo WHERE id = 1')
    _esquecer()


def situacao():
    """Para a tela Minha Conta. Nunca inclui o token."""
    try:
        row = fetch_one('SELECT contas, escopos, expires_at FROM meta_robo WHERE id = 1')
    except Exception as e:
        logger.error(f'[robo] situação não lida: {e}')
        return None
    if not row:
        return None
    escopos = (row['escopos'] or '').split(',')
    return {'contas': sorted((row['contas'] or {}).items(), key=lambda c: c[1].casefold()),
            'vence': row['expires_at'].strftime('%d/%m/%Y') if row['expires_at'] else None,
            'faltam': [e for e in ESCOPOS_DESEJADOS if e not in escopos]}
