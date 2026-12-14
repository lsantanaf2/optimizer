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


# ─────────────────────────────────────────────────────────────────────────────
# Leitura de conversa
# ─────────────────────────────────────────────────────────────────────────────
# O Evolution só guarda mensagens desde 14/12/2026 (DATABASE_SAVE_* no compose
# da stack). Mídia não é guardada: vem o tipo e a legenda, não o arquivo.

TIMEOUT_LEITURA = 8


def jids_do_telefone(telefone):
    """Endereços possíveis de um número no WhatsApp.

    Celular brasileiro pode estar registrado com ou sem o nono dígito,
    conforme o DDD e a idade da conta. São a mesma pessoa.
    """
    n = ''.join(c for c in str(telefone or '') if c.isdigit())
    if not n:
        return []
    numeros = [n]
    if n.startswith('55') and len(n) == 13 and n[4] == '9':
        numeros.append(n[:4] + n[5:])
    elif n.startswith('55') and len(n) == 12 and n[4] in '6789':
        numeros.append(n[:4] + '9' + n[4:])
    return [f'{x}@s.whatsapp.net' for x in numeros]


def _buscar(jid, limite):
    # remoteJid E remoteJidAlt, sempre os dois: no Evolution a busca é um OU, e
    # um campo ausente vira condição vazia, que casa com a conversa de todo mundo.
    r = requests.post(
        f'{_base()}/chat/findMessages/{instancia()}',
        headers={'apikey': _chave(), 'Content-Type': 'application/json'},
        json={'where': {'key': {'remoteJid': jid, 'remoteJidAlt': jid}},
              'page': 1, 'offset': limite},
        timeout=TIMEOUT_LEITURA,
    )
    r.raise_for_status()
    return ((r.json().get('messages') or {}).get('records')) or []


_MIDIA = {
    'imageMessage': '📷 Foto', 'videoMessage': '🎥 Vídeo', 'audioMessage': '🎤 Áudio',
    'documentMessage': '📄 Documento', 'stickerMessage': 'Figurinha',
    'contactMessage': '👤 Contato', 'contactsArrayMessage': '👤 Contatos',
    'locationMessage': '📍 Localização',
}
_IGNORAR = {'reactionMessage', 'protocolMessage', 'senderKeyDistributionMessage',
            'pollUpdateMessage', 'editedMessage'}


def _texto(registro):
    """Texto legível da mensagem, ou None para o que não é conversa."""
    tipo = registro.get('messageType')
    if tipo in _IGNORAR:
        return None
    m = registro.get('message') or {}
    if m.get('conversation'):
        return m['conversation']
    for chave, rotulo in _MIDIA.items():
        if chave in m or tipo == chave:
            c = m.get(chave) if isinstance(m.get(chave), dict) else {}
            extra = c.get('caption') or (c.get('fileName') if chave == 'documentMessage' else None)
            return f'{rotulo}: {extra}' if extra else rotulo
    return 'Mensagem de um tipo que o CRM não mostra'


def conversa(telefone, limite=50):
    """Últimas `limite` mensagens trocadas com o número, em ordem de chegada.

    Devolve (mensagens, tem_mais).

    Erro de rede ou HTTP sobe como requests.RequestException.
    """
    telefones = set(jids_do_telefone(telefone))
    achadas = {}
    lids = set()
    # Folga: reações e avisos internos vêm na busca e não são conversa.
    pedir = limite + 15
    cheia = False

    def guardar(registros, permitidos):
        for reg in registros:
            key = reg.get('key') or {}
            jid, alt = key.get('remoteJid') or '', key.get('remoteJidAlt') or ''
            # Conferência própria, sem confiar no filtro do Evolution.
            if jid not in permitidos and alt not in permitidos:
                continue
            if any(x.endswith('@g.us') for x in (jid, alt)):
                continue
            # Um telefone diferente no par quer dizer outra pessoa.
            if any(x.endswith('@s.whatsapp.net') and x not in telefones for x in (jid, alt)):
                continue
            lids.update(x for x in (jid, alt) if x.endswith('@lid'))
            achadas[key.get('id') or reg.get('id')] = reg

    for jid in sorted(telefones):
        registros = _buscar(jid, pedir)
        cheia = cheia or len(registros) >= pedir
        guardar(registros, telefones)
    # Parte das mensagens pode trazer só o código interno (@lid), sem o número.
    for lid in sorted(lids)[:2]:
        registros = _buscar(lid, pedir)
        cheia = cheia or len(registros) >= pedir
        guardar(registros, {lid})

    saida = []
    for ident, reg in achadas.items():
        texto = _texto(reg)
        if texto is None:
            continue
        saida.append({'id': ident, 'de_mim': bool((reg.get('key') or {}).get('fromMe')),
                      'texto': texto, 'ts': int(reg.get('messageTimestamp') or 0)})
    saida.sort(key=lambda m: m['ts'])
    return saida[-limite:], cheia or len(saida) > limite
