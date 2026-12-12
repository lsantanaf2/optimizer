"""
Cliente da WhatsApp Cloud API. Só `requests`: sem banco e sem Flask.

O token vai no cabeçalho Authorization, nunca na URL — URL acaba em log de
proxy e em mensagem de erro do `requests`.

Não passa pelo freio do `meta_client`: aquele freio existe para a API de
anúncios, que tem cota por conta de anúncio. Aqui o limite é outro (mensagens
por segundo por número) e quem dosa é o disparo, um envio de cada vez.
"""

import os
import re

import requests

VERSAO = (os.environ.get('WA_GRAPH_VERSION') or 'v25.0').strip()
BASE = f'https://graph.facebook.com/{VERSAO}'
TIMEOUT = 20

# Como reagir a cada erro da Meta num disparo. O que não está em nenhum grupo
# conta como falha só daquele destinatário.
ERROS_DE_LIMITE = frozenset({4, 80007, 130429, 131048, 131056})
ERROS_DE_CONTA = frozenset({10, 190, 200, 368, 131031, 131042, 131045, 133010})
ERROS_DE_MODELO = frozenset({132000, 132001, 132005, 132007, 132012, 132015, 132016})
FORA_DA_JANELA = 131047


class ErroWhatsApp(Exception):
    """Falha de uma chamada. `incerto` = a Meta pode ter recebido mesmo assim."""

    def __init__(self, mensagem, *, codigo=None, http=None, incerto=False):
        super().__init__(mensagem)
        self.codigo = codigo
        self.http = http
        self.incerto = incerto

    @property
    def para_o_disparo(self):
        """O erro vale para todos os destinatários, não só para este."""
        return self.codigo in ERROS_DE_LIMITE | ERROS_DE_CONTA | ERROS_DE_MODELO


def _erro_da_resposta(resp):
    try:
        err = (resp.json() or {}).get('error') or {}
    except ValueError:
        return ErroWhatsApp(f'HTTP {resp.status_code}: {resp.text[:200]}', http=resp.status_code)
    detalhe = ((err.get('error_data') or {}).get('details')
               or err.get('error_user_msg') or err.get('message') or 'sem detalhe')
    return ErroWhatsApp(f'{detalhe} (código {err.get("code")})',
                        codigo=err.get('code'), http=resp.status_code)


def _chamar(metodo, caminho, token, *, json=None, params=None, timeout=TIMEOUT):
    url = caminho if caminho.startswith('http') else f'{BASE}/{caminho.lstrip("/")}'
    cabecalhos = {'Authorization': f'Bearer {token}'} if token else {}
    try:
        resp = requests.request(metodo, url, headers=cabecalhos, json=json,
                                params=params, timeout=timeout)
    except requests.ConnectTimeout:
        raise ErroWhatsApp('A Meta não respondeu à conexão.') from None
    except requests.RequestException as e:
        # Caiu depois de conectar: o pedido pode ter chegado. Quem manda
        # mensagem não pode repetir sozinho.
        raise ErroWhatsApp(f'Falha de rede ({type(e).__name__}).', incerto=True) from None
    if not resp.ok:
        raise _erro_da_resposta(resp)
    try:
        return resp.json()
    except ValueError:
        raise ErroWhatsApp('A Meta respondeu algo que não é JSON.', incerto=True) from None


def _paginado(caminho, token, params, max_paginas=20):
    itens, proximo = [], caminho
    for _ in range(max_paginas):
        corpo = _chamar('GET', proximo, token, params=params)
        itens.extend(corpo.get('data') or [])
        proximo = (corpo.get('paging') or {}).get('next')
        params = None                       # o `next` já traz os parâmetros
        if not proximo:
            break
    return itens


# ── Envio ────────────────────────────────────────────────────────────────────

_BSUID = re.compile(r'^[A-Z]{2}\.[A-Za-z0-9.]+$')


def _destino(destino):
    """Telefone vai em `to`; ID de usuário (quem usa nome de usuário), em `recipient`."""
    destino = str(destino or '').strip()
    if _BSUID.match(destino):
        return {'recipient': destino}
    return {'to': re.sub(r'\D', '', destino)}


def _resultado_do_envio(corpo):
    msg = (corpo.get('messages') or [{}])[0]
    contato = (corpo.get('contacts') or [{}])[0]
    if not msg.get('id'):
        raise ErroWhatsApp('A Meta aceitou o pedido mas não devolveu o id da mensagem.',
                           incerto=True)
    return {'wamid': msg['id'], 'wa_id': contato.get('wa_id'), 'bsuid': contato.get('user_id')}


def enviar_texto(token, phone_number_id, destino, texto, *, responde_a=None):
    """Texto livre. Só passa dentro da janela de 24h aberta pelo contato."""
    corpo = {'messaging_product': 'whatsapp', 'recipient_type': 'individual',
             **_destino(destino), 'type': 'text',
             'text': {'body': texto, 'preview_url': 'http' in texto}}
    if responde_a:
        corpo['context'] = {'message_id': responde_a}
    return _resultado_do_envio(_chamar('POST', f'{phone_number_id}/messages', token, json=corpo))


def enviar_template(token, phone_number_id, destino, nome, idioma, componentes=None):
    """Modelo aprovado. É o único jeito de falar fora da janela de 24h."""
    modelo = {'name': nome, 'language': {'code': idioma}}
    if componentes:
        modelo['components'] = componentes
    corpo = {'messaging_product': 'whatsapp', 'recipient_type': 'individual',
             **_destino(destino), 'type': 'template', 'template': modelo}
    return _resultado_do_envio(_chamar('POST', f'{phone_number_id}/messages', token, json=corpo))


def marcar_lida(token, phone_number_id, wamid):
    _chamar('POST', f'{phone_number_id}/messages', token,
            json={'messaging_product': 'whatsapp', 'status': 'read', 'message_id': wamid})


# ── Modelos ──────────────────────────────────────────────────────────────────

_VARIAVEL = re.compile(r'\{\{\s*(\d+)\s*\}\}')
_NOME_MODELO = re.compile(r'^[a-z0-9_]{1,512}$')
CATEGORIAS = ('MARKETING', 'UTILITY', 'AUTHENTICATION')
_CAMPOS_MODELO = 'id,name,language,status,category,components,rejected_reason,quality_score'


def variaveis(texto):
    """Números das variáveis {{n}} de um texto, em ordem e sem repetir."""
    return sorted({int(n) for n in _VARIAVEL.findall(texto or '')})


def listar_templates(token, waba_id):
    return _paginado(f'{waba_id}/message_templates', token,
                     {'fields': _CAMPOS_MODELO, 'limit': 100})


def _exemplos(texto, exemplos, onde):
    nums = variaveis(texto)
    if nums != list(range(1, len(nums) + 1)):
        raise ValueError(f'As variáveis do {onde} precisam ser {{{{1}}}}, {{{{2}}}}… em sequência.')
    exemplos = [str(e).strip() for e in (exemplos or []) if str(e).strip()]
    if len(exemplos) != len(nums):
        raise ValueError(f'O {onde} tem {len(nums)} variável(is): dê um exemplo para cada. '
                         'A Meta reprova modelo sem exemplo.')
    return exemplos


def montar_novo_template(*, nome, categoria, idioma, corpo, exemplos_corpo=None,
                         cabecalho=None, exemplo_cabecalho=None, rodape=None, botoes=None):
    """Corpo do pedido de criação, já conferido. Levanta ValueError em português.

    `botoes`: [{'tipo': 'resposta', 'texto': ...} | {'tipo': 'link', 'texto': ..., 'url': ...}]
    """
    nome = (nome or '').strip()
    if not _NOME_MODELO.match(nome):
        raise ValueError('Nome do modelo: só letras minúsculas, números e sublinhado.')
    categoria = (categoria or '').upper()
    if categoria not in ('MARKETING', 'UTILITY'):
        raise ValueError('Categoria deve ser MARKETING ou UTILITY.')
    corpo = (corpo or '').strip()
    if not corpo:
        raise ValueError('Escreva o texto da mensagem.')
    if len(corpo) > 1024:
        raise ValueError('O texto passa de 1024 caracteres.')
    if _VARIAVEL.match(corpo) or re.search(r'\{\{\s*\d+\s*\}\}$', corpo):
        raise ValueError('O texto não pode começar nem terminar com uma variável.')

    componentes = []
    cabecalho = (cabecalho or '').strip()
    if cabecalho:
        if len(cabecalho) > 60:
            raise ValueError('O cabeçalho passa de 60 caracteres.')
        if len(variaveis(cabecalho)) > 1:
            raise ValueError('O cabeçalho aceita no máximo uma variável.')
        comp = {'type': 'HEADER', 'format': 'TEXT', 'text': cabecalho}
        ex = _exemplos(cabecalho, [exemplo_cabecalho] if exemplo_cabecalho else [], 'cabeçalho')
        if ex:
            comp['example'] = {'header_text': ex}
        componentes.append(comp)

    comp = {'type': 'BODY', 'text': corpo}
    ex = _exemplos(corpo, exemplos_corpo, 'texto')
    if ex:
        comp['example'] = {'body_text': [ex]}
    componentes.append(comp)

    rodape = (rodape or '').strip()
    if rodape:
        if len(rodape) > 60:
            raise ValueError('O rodapé passa de 60 caracteres.')
        componentes.append({'type': 'FOOTER', 'text': rodape})

    lista = []
    for b in botoes or []:
        texto = (b.get('texto') or '').strip()
        if not texto:
            continue
        if len(texto) > 25:
            raise ValueError(f'Botão "{texto}": máximo de 25 caracteres.')
        if b.get('tipo') == 'link':
            url = (b.get('url') or '').strip()
            if not url.startswith('https://'):
                raise ValueError(f'Botão "{texto}": o link precisa começar com https://')
            if variaveis(url):
                raise ValueError(f'Botão "{texto}": link com variável ainda não é aceito aqui.')
            lista.append({'type': 'URL', 'text': texto, 'url': url})
        else:
            lista.append({'type': 'QUICK_REPLY', 'text': texto})
    if len(lista) > 10:
        raise ValueError('Máximo de 10 botões.')
    if lista:
        componentes.append({'type': 'BUTTONS', 'buttons': lista})

    return {'name': nome, 'language': (idioma or 'pt_BR').strip(), 'category': categoria,
            'components': componentes}


def criar_template(token, waba_id, pedido):
    """Manda o modelo para análise da Meta. Devolve {'id', 'status', 'category'}."""
    return _chamar('POST', f'{waba_id}/message_templates', token, json=pedido)


def componentes_de_envio(componentes_do_modelo, valores_corpo=None, valor_cabecalho=None):
    """Monta `components` do envio a partir da definição do modelo e dos valores.

    Confere a contagem aqui para o erro aparecer antes de gastar a chamada.
    """
    saida = []
    for comp in componentes_do_modelo or []:
        tipo = (comp.get('type') or '').upper()
        if tipo == 'HEADER' and (comp.get('format') or 'TEXT').upper() == 'TEXT':
            if variaveis(comp.get('text')):
                if not (valor_cabecalho or '').strip():
                    raise ValueError('Falta o valor da variável do cabeçalho.')
                saida.append({'type': 'header',
                              'parameters': [{'type': 'text', 'text': valor_cabecalho.strip()}]})
        elif tipo == 'HEADER':
            raise ValueError('Modelo com imagem, vídeo ou documento no cabeçalho '
                             'ainda não é enviado por aqui.')
        elif tipo == 'BODY':
            n = len(variaveis(comp.get('text')))
            valores = [str(v).strip() for v in (valores_corpo or [])]
            if len(valores) != n or not all(valores):
                raise ValueError(f'O modelo pede {n} valor(es) no texto e vieram '
                                 f'{len([v for v in valores if v])}.')
            if n:
                saida.append({'type': 'body',
                              'parameters': [{'type': 'text', 'text': v} for v in valores]})
    return saida


def texto_renderizado(componentes_do_modelo, valores_corpo=None, valor_cabecalho=None):
    """O texto que o contato vai ler, para guardar no histórico da conversa."""
    partes = []
    for comp in componentes_do_modelo or []:
        tipo = (comp.get('type') or '').upper()
        texto = comp.get('text') or ''
        if tipo == 'HEADER' and texto:
            partes.append(_VARIAVEL.sub(lambda _m: valor_cabecalho or '', texto))
        elif tipo == 'BODY':
            valores = list(valores_corpo or [])
            partes.append(_VARIAVEL.sub(
                lambda m: str(valores[int(m.group(1)) - 1])
                if int(m.group(1)) <= len(valores) else m.group(0), texto))
        elif tipo == 'FOOTER' and texto:
            partes.append(texto)
    return '\n'.join(p for p in partes if p)


# ── Conta, número e webhook ──────────────────────────────────────────────────

ESCOPOS = ('whatsapp_business_messaging', 'whatsapp_business_management')


def info_token(token, app_id, app_secret):
    """O que a Meta diz do token (validade, app, escopos, contas alcançadas)."""
    return _chamar('GET', 'debug_token', None, params={
        'input_token': token, 'access_token': f'{app_id}|{app_secret}'}).get('data') or {}


def wabas_do_token(info):
    """IDs das contas WhatsApp Business que o token alcança."""
    ids = []
    for g in info.get('granular_scopes') or []:
        if g.get('scope') in ESCOPOS:
            ids.extend(str(i) for i in g.get('target_ids') or [])
    return sorted(set(ids))


def waba(token, waba_id):
    try:
        return _chamar('GET', str(waba_id), token, params={'fields': 'id,name,currency'})
    except ErroWhatsApp:
        return _chamar('GET', str(waba_id), token)


CAMPOS_NUMERO = ('id,display_phone_number,verified_name,quality_rating,platform_type,'
                 'status,code_verification_status,name_status')


def numeros(token, waba_id):
    try:
        return _paginado(f'{waba_id}/phone_numbers', token, {'fields': CAMPOS_NUMERO})
    except ErroWhatsApp as e:
        if e.codigo != 100:                 # 100 = campo desconhecido nesta versão
            raise
        return _paginado(f'{waba_id}/phone_numbers', token, None)


def numero(token, phone_number_id):
    try:
        return _chamar('GET', str(phone_number_id), token, params={'fields': CAMPOS_NUMERO})
    except ErroWhatsApp as e:
        if e.codigo != 100:
            raise
        return _chamar('GET', str(phone_number_id), token)


def registrar_numero(token, phone_number_id, pin):
    """Liga o número na Cloud API. O PIN de 6 dígitos vira a verificação em duas etapas."""
    return _chamar('POST', f'{phone_number_id}/register', token,
                   json={'messaging_product': 'whatsapp', 'pin': str(pin)})


def assinar_app(token, waba_id):
    """Faz a conta WhatsApp mandar os eventos dela para o nosso app."""
    return _chamar('POST', f'{waba_id}/subscribed_apps', token)


def apps_assinados(token, waba_id):
    """IDs dos apps que recebem os eventos desta conta WhatsApp."""
    return [str((a.get('whatsapp_business_api_data') or {}).get('id') or '')
            for a in _paginado(f'{waba_id}/subscribed_apps', token, None)]


CAMPOS_WEBHOOK = 'messages,message_template_status_update,template_category_update'


def configurar_webhook(app_id, app_secret, url, token_de_verificacao):
    """Aponta o webhook do app para `url`. A Meta chama a URL na hora para conferir."""
    return _chamar('POST', f'{app_id}/subscriptions', None, params={
        'object': 'whatsapp_business_account', 'callback_url': url,
        'verify_token': token_de_verificacao, 'fields': CAMPOS_WEBHOOK,
        'access_token': f'{app_id}|{app_secret}'})


def midia(token, media_id):
    """{'url', 'mime_type', ...}. A URL vale poucos minutos: baixar em seguida."""
    return _chamar('GET', str(media_id), token)


def baixar_midia(token, url):
    """Resposta em stream; quem chama fecha."""
    return requests.get(url, headers={'Authorization': f'Bearer {token}'},
                        stream=True, timeout=TIMEOUT)
