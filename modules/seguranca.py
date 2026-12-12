"""
Proteções transversais do app: cookie de sessão, origem dos POSTs, cabeçalhos
e limpeza de segredos nas respostas públicas. Tudo instalado por `instalar(app)`.

Por que cada peça existe (auditoria de 2026-12-05):

- Segredo na resposta: o `requests` põe a URL inteira na mensagem de erro de
  conexão — com `access_token=` junto. As dashs públicas devolviam `str(e)`
  ao visitante, então uma falha de rede da Meta entregava o token da agência
  (ads_management em todas as contas) a quem tinha o link de um cliente.
- Origem: sem SameSite nem checagem de origem, uma página de terceiro podia
  postar um formulário para /campanha/<id>/duplicate-adset com o cookie do
  usuário logado (Firefox e Safari não aplicam Lax por padrão).
- Cabeçalhos: sem X-Frame-Options a Turbinada podia ser embutida num site
  alheio e o clique em "pausar" induzido; sem HSTS o primeiro acesso por http
  fica exposto.
"""

import logging
import os
import re
from datetime import timedelta
from urllib.parse import urlparse

from flask import jsonify, request, session

logger = logging.getLogger(__name__)

# ── Segredos em texto ─────────────────────────────────────────────────────────

_PARAM_SECRETO = re.compile(
    r'(access_token|fb_exchange_token|input_token|client_secret|appsecret_proof|refresh_token)'
    r'=([^&\s"\'<>\\]+)',
    re.IGNORECASE,
)
_TOKEN_META = re.compile(r'EAA[A-Za-z0-9]{20,}')
_BEARER = re.compile(r'(Bearer\s+)[A-Za-z0-9._\-]{12,}', re.IGNORECASE)


def sem_segredos(texto):
    """Troca tokens e segredos por *** — para mensagem de erro, log e resposta."""
    if texto is None:
        return texto
    s = str(texto)
    s = _PARAM_SECRETO.sub(r'\1=***', s)
    s = _TOKEN_META.sub('EAA***', s)
    return _BEARER.sub(r'\1***', s)


# ── Onde o visitante é anônimo/externo ────────────────────────────────────────

_PREFIXOS_PUBLICOS = ('/dash/', '/api/dash/')


def _resposta_publica():
    return request.path.startswith(_PREFIXOS_PUBLICOS) or not session.get('user_id')


_TIPOS_TEXTO = ('text/', 'application/json', 'application/javascript')


def _limpar_resposta(resp):
    """Tira segredos do corpo de respostas que vão para visitante externo."""
    if resp.direct_passthrough:
        return resp
    ctype = (resp.headers.get('Content-Type') or '').lower()
    if not ctype.startswith(_TIPOS_TEXTO):
        return resp

    if resp.is_streamed:
        original = resp.response

        def _filtrado():
            for pedaco in original:
                if isinstance(pedaco, bytes):
                    yield sem_segredos(pedaco.decode('utf-8', 'replace')).encode('utf-8')
                else:
                    yield sem_segredos(pedaco)
        resp.response = _filtrado()
        return resp

    corpo = resp.get_data(as_text=True)
    limpo = sem_segredos(corpo)
    if limpo != corpo:
        logger.error(f'[seguranca] segredo removido da resposta de {request.path}')
        resp.set_data(limpo)
    return resp


# ── Origem dos POSTs (anti-CSRF) ──────────────────────────────────────────────

_METODOS_SEGUROS = frozenset({'GET', 'HEAD', 'OPTIONS'})

# Recebem POST de outro domínio por desenho e não dependem da sessão:
# captura de lead das LPs, beacon de visita, Apps Script do corretor e o
# callback de exclusão de dados da Meta.
_ENDPOINTS_ISENTOS = frozenset({
    'crm.captura_lead',
    'crm.captura_parcial',
    'crm.captura_preflight',
    'visitor_api.registrar_hit',
    'lead_corretor.lead_corretor',
    'compliance.data_deletion_callback',
})

_HOST_PRODUCAO = 'optimizer.xn--trfego-qta.com'


def _hosts_confiaveis():
    hosts = {request.host, _HOST_PRODUCAO}
    redirect_uri = os.getenv('REDIRECT_URI') or ''
    if redirect_uri:
        hosts.add(urlparse(redirect_uri).netloc)
    for extra in (os.getenv('HOSTS_CONFIAVEIS') or '').split(','):
        if extra.strip():
            hosts.add(extra.strip())
    return {h.lower() for h in hosts if h}


def _checar_origem():
    """Recusa POST/PATCH/DELETE vindo de página de outro site.

    O navegador manda Origin em todo POST entre sites; sem Origin, vale o
    Referer. Sem nenhum dos dois (cliente de servidor, navegador antigo) a
    requisição passa: o SameSite=Lax do cookie cobre esse resto.
    """
    if request.method in _METODOS_SEGUROS or request.endpoint in _ENDPOINTS_ISENTOS:
        return None
    origem = request.headers.get('Origin') or request.headers.get('Referer')
    if not origem:
        return None
    host = (urlparse(origem).netloc or '').lower()
    if host and host in _hosts_confiaveis():
        return None
    logger.warning(f'[seguranca] {request.method} {request.path} recusado: origem {origem!r}')
    return jsonify({'success': False, 'error': 'Origem não permitida.'}), 403


# Corpo máximo nas rotas abertas a qualquer um (captura, webhooks, login).
# O resto do app recebe upload de vídeo e não tem teto aqui.
_CORPO_MAX_PUBLICO = 64 * 1024


def _limitar_corpo():
    if request.method in _METODOS_SEGUROS:
        return None
    if request.endpoint not in _ENDPOINTS_ISENTOS and request.blueprint != 'auth':
        return None
    if (request.content_length or 0) > _CORPO_MAX_PUBLICO:
        logger.warning(f'[seguranca] {request.path}: corpo de {request.content_length} bytes recusado')
        return jsonify({'success': False, 'error': 'Requisição grande demais.'}), 413
    return None


# ── Cabeçalhos ────────────────────────────────────────────────────────────────

# Páginas que podem ser embutidas em site de terceiro: LPs, propostas e as
# dashs de cliente. O resto (painel, Turbinada, CRM) só no próprio domínio.
_PODE_EMBUTIR = ('/lp/', '/obrigado', '/preview/', '/static/', '/dash/', '/api/')


def _cabecalhos(resp):
    h = resp.headers
    h.setdefault('Strict-Transport-Security', 'max-age=31536000')
    h.setdefault('X-Content-Type-Options', 'nosniff')
    h.setdefault('Referrer-Policy', 'strict-origin-when-cross-origin')
    # CSP mínima: barra <base> injetado (que redirecionaria todo link e script
    # relativo da página) e plugin/objeto. A CSP que barra <script> injetado
    # exige tirar os onclick inline dos templates — ainda não feita.
    h.setdefault('Content-Security-Policy', "base-uri 'self'; object-src 'none'")
    if not request.path.startswith(_PODE_EMBUTIR):
        h.setdefault('X-Frame-Options', 'SAMEORIGIN')
    return resp


# ── Instalação ────────────────────────────────────────────────────────────────

SESSAO_INATIVA_MAX = timedelta(hours=12)


def instalar(app):
    app.config.update(
        SESSION_COOKIE_SECURE=os.getenv('SESSION_INSEGURA') != '1',
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE='Lax',
        # Sessão permanente expira após 12 h sem uso (renova a cada request).
        PERMANENT_SESSION_LIFETIME=SESSAO_INATIVA_MAX,
        SESSION_REFRESH_EACH_REQUEST=True,
    )
    app.before_request(_limitar_corpo)
    app.before_request(_checar_origem)

    @app.after_request
    def _pos(resp):
        _cabecalhos(resp)
        try:
            if _resposta_publica():
                _limpar_resposta(resp)
        except Exception as e:      # nunca derruba a resposta por causa do filtro
            logger.error(f'[seguranca] filtro de resposta falhou: {e}')
        return resp
