"""
Versão nova do visual (V3) e as sequências de contas do seletor.

A versão nova é a padrão de quem está logado. Quem preferir a antiga escolhe em
Minha Conta; a escolha fica no cookie `versao` do navegador.

Na versão nova, cada template que existe em templates/v2/ entra no lugar do
antigo de mesmo nome. Tela ainda não refeita abre a antiga dentro do menu novo:
o {% extends "base.html" %} dela cai em v2/base.html. Rotas e APIs são as mesmas.
Link público de dash (cliente, sem login) continua na antiga.
"""

import json
import logging
import os

from flask import Blueprint, has_request_context, jsonify, redirect, request, session, url_for
from flask.templating import Environment

logger = logging.getLogger(__name__)

visual_bp = Blueprint('visual', __name__)

COOKIE = 'versao'
_PASTA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'templates', 'v2')
_REFEITOS = frozenset(
    os.path.relpath(os.path.join(pasta, n), _PASTA).replace(os.sep, '/')
    for pasta, _, nomes in os.walk(_PASTA) for n in nomes if n.endswith('.html'))


def ligada():
    if not has_request_context():
        return False
    return bool(session.get('user_id')) and (
        request.cookies.get(COOKIE) != 'antiga' or _cliente_do_whatsapp())


def _cliente_do_whatsapp():
    """Cliente do produto WhatsApp só conhece a versão nova: não tem botão de
    troca nem tela antiga para comparar. Erro de banco = não."""
    from modules.auth import so_whatsapp
    try:
        return so_whatsapp()
    except Exception as e:
        logger.warning(f'[visual] escopo não lido: {e}')
        return False


def _entrada(nome):
    """Login e código: ainda sem sessão, vale a escolha deste navegador."""
    return nome.startswith('auth/') and has_request_context() and request.cookies.get(COOKIE) != 'antiga'


class Ambiente(Environment):
    """Ambiente do Jinja que troca o template antigo pelo refeito, por requisição."""

    def get_template(self, name, parent=None, globals=None):
        if isinstance(name, str) and name in _REFEITOS and (ligada() or _entrada(name)):
            name = 'v2/' + name
        return super().get_template(name, parent, globals)


# ── Trocar de versão ─────────────────────────────────────────────────────────

def _caminho_local(destino):
    """Só caminho deste site: '//outro.com' e '/\\outro.com' sairiam dele."""
    destino = destino or '/'
    if not destino.startswith('/') or destino[1:2] in ('/', '\\') or any(ord(c) < 32 for c in destino):
        return '/'
    return destino


@visual_bp.route('/visual', methods=['POST'])
def trocar():
    if not session.get('user_id'):
        return redirect(url_for('index'))
    resp = redirect(_caminho_local(request.form.get('voltar')), code=303)
    resp.set_cookie(COOKIE, 'antiga' if request.form.get('versao') == 'antiga' else 'nova',
                    max_age=365 * 86400, httponly=True, samesite='Lax',
                    secure=os.getenv('SESSION_INSEGURA') != '1')
    return resp


# ── Sequências de contas ─────────────────────────────────────────────────────
# Contas de um cliente na ordem em que a pessoa otimiza. Ficam em
# app_users.sequencias_contas: [{"nome": "Cliente", "contas": ["123", "456"]}]

def _limpar_sequencias(entrada):
    """Só nome curto e números de conta, sem repetir. None = formato errado."""
    if not isinstance(entrada, list) or len(entrada) > 50:
        return None
    saida = []
    for s in entrada:
        if not isinstance(s, dict) or not isinstance(s.get('contas'), list):
            return None
        nome = str(s.get('nome') or '').strip()[:60]
        contas = list(dict.fromkeys(str(c).replace('act_', '') for c in s['contas'][:60]))
        if not all(c.isascii() and c.isdigit() for c in contas):
            return None
        if nome and contas:
            saida.append({'nome': nome, 'contas': contas})
    return saida


@visual_bp.route('/api/sequencias', methods=['GET', 'PUT'])
def sequencias():
    uid = session.get('user_id')
    if not uid:
        return jsonify({'error': 'Não autenticado'}), 401
    from modules.database import execute, fetch_one
    if request.method == 'PUT':
        limpas = _limpar_sequencias((request.get_json(silent=True) or {}).get('sequencias'))
        if limpas is None:
            return jsonify({'error': 'Sequência inválida.'}), 400
        execute('UPDATE app_users SET sequencias_contas = %s::jsonb WHERE id = %s', (json.dumps(limpas), uid))
        return jsonify({'sequencias': limpas})
    row = fetch_one('SELECT sequencias_contas FROM app_users WHERE id = %s', (uid,))
    return jsonify({'sequencias': (row or {}).get('sequencias_contas') or []})
