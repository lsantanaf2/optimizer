"""
Cliente mínimo da Evolution API (stack em /var/www/whatsapp na mesma VPS).

O container do optimizer não está na rede Docker do Evolution (wa-net), e o
127.0.0.1 de dentro do container é ele mesmo, não a VPS. Por isso a chamada
sai pelo domínio público, que passa pelo nginx e chega no 127.0.0.1:8080 da
VPS. A autenticação é a apikey no header — sem ela o Evolution responde 401.

    EVOLUTION_URL       — padrão https://wa.xn--trfego-qta.com
    EVOLUTION_API_KEY   — segredo, no deploy.sh da VPS (o mesmo do .env da stack wa)
    EVOLUTION_INSTANCIA — padrão monitor01

Sem a chave o módulo se declara desligado e não quebra nada.
"""

import logging
import os

import requests

logger = logging.getLogger(__name__)

TIMEOUT = 20


def _base():
    return (os.environ.get('EVOLUTION_URL') or 'https://wa.xn--trfego-qta.com').rstrip('/')


def _chave():
    return (os.environ.get('EVOLUTION_API_KEY') or '').strip()


def instancia():
    return (os.environ.get('EVOLUTION_INSTANCIA') or 'monitor01').strip()


def habilitado():
    return bool(_chave())


def estado_sessao():
    """'open' quando o WhatsApp está conectado. Qualquer outra coisa é problema.

    Devolve (estado, detalhe). Erro de rede vira ('inacessivel', motivo) — é o
    caso do Evolution fora do ar, que nenhum webhook avisaria.
    """
    try:
        r = requests.get(f'{_base()}/instance/connectionState/{instancia()}',
                         headers={'apikey': _chave()}, timeout=TIMEOUT)
    except requests.RequestException as e:
        return 'inacessivel', str(e)[:200]
    if r.status_code != 200:
        return 'inacessivel', f'HTTP {r.status_code}: {r.text[:200]}'
    try:
        return (r.json().get('instance') or {}).get('state') or 'desconhecido', None
    except ValueError:
        return 'desconhecido', r.text[:200]


def enviar_texto(destino, texto):
    """Manda texto para um número (5511...) ou grupo (...@g.us).

    Devolve (ok, id_ou_erro). O id é o key.id da mensagem: guardado, separa
    o que o robô mandou do que foi digitado no celular ou no WhatsApp Web.
    """
    try:
        r = requests.post(
            f'{_base()}/message/sendText/{instancia()}',
            headers={'apikey': _chave(), 'Content-Type': 'application/json'},
            json={'number': destino, 'text': texto},
            timeout=TIMEOUT,
        )
    except requests.RequestException as e:
        return False, f'rede: {str(e)[:200]}'
    if r.status_code not in (200, 201):
        return False, f'HTTP {r.status_code}: {r.text[:300]}'
    try:
        return True, ((r.json().get('key') or {}).get('id'))
    except ValueError:
        return True, None
