"""
Leitura do webhook do WhatsApp. Puro: bytes e dicionários entram, lista sai.

A Meta agrupa vários eventos numa chamada e repete a chamada quando não recebe
200. Aqui só se traduz; quem grava (core.py) é que precisa aguentar repetição.
"""

import hashlib
import hmac
import unicodedata


def token_de_verificacao(app_secret):
    """Token que a Meta devolve no GET de verificação. Derivado do segredo do
    app para não exigir mais uma variável de ambiente na VPS."""
    return hmac.new(app_secret.encode(), b'wa-webhook-verify', hashlib.sha256).hexdigest()[:40]


def assinatura_confere(corpo, cabecalho, app_secret):
    """Confere o X-Hub-Signature-256. Sem isso qualquer um forja mensagem recebida."""
    if not app_secret or not cabecalho or not cabecalho.startswith('sha256='):
        return False
    esperado = hmac.new(app_secret.encode(), corpo, hashlib.sha256).hexdigest()
    return hmac.compare_digest(esperado, cabecalho[7:].strip())


_MIDIAS = ('image', 'video', 'audio', 'document', 'sticker')
_ROTULO = {'image': '📷 Imagem', 'video': '🎬 Vídeo', 'audio': '🎤 Áudio',
           'document': '📄 Documento', 'sticker': 'Figurinha', 'location': '📍 Localização',
           'contacts': '👤 Contato', 'unsupported': 'Mensagem não suportada pela API'}


def _conteudo(msg):
    """(texto, id da mídia, mime) de uma mensagem recebida, qualquer que seja o tipo."""
    tipo = msg.get('type') or 'unsupported'
    parte = msg.get(tipo) if isinstance(msg.get(tipo), dict) else {}
    if tipo == 'text':
        return parte.get('body') or '', None, None
    if tipo in _MIDIAS:
        legenda = parte.get('caption') or parte.get('filename') or ''
        return legenda or _ROTULO[tipo], parte.get('id'), parte.get('mime_type')
    if tipo == 'button':
        return parte.get('text') or '', None, None
    if tipo == 'interactive':
        resposta = parte.get('button_reply') or parte.get('list_reply') or {}
        return resposta.get('title') or '', None, None
    if tipo == 'reaction':
        return parte.get('emoji') or '', None, None
    if tipo == 'location':
        nome = parte.get('name') or parte.get('address') or ''
        return f"{_ROTULO[tipo]} {nome}".strip(), None, None
    return _ROTULO.get(tipo, f'[{tipo}]'), None, None


def _inteiro(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def interpretar(payload):
    """Lista de eventos normalizados. Formato desconhecido é ignorado, não erro."""
    eventos = []
    if not isinstance(payload, dict) or payload.get('object') != 'whatsapp_business_account':
        return eventos
    for entrada in payload.get('entry') or []:
        waba_id = str(entrada.get('id') or '')
        for mudanca in entrada.get('changes') or []:
            campo, valor = mudanca.get('field'), mudanca.get('value') or {}
            if campo == 'messages':
                eventos.extend(_de_mensagens(waba_id, valor))
            elif campo == 'message_template_status_update':
                eventos.append({
                    'tipo': 'modelo_status', 'waba_id': waba_id,
                    'meta_id': str(valor.get('message_template_id') or ''),
                    'nome': valor.get('message_template_name'),
                    'idioma': valor.get('message_template_language'),
                    'evento': (valor.get('event') or '').upper(),
                    'motivo': ((valor.get('rejection_info') or {}).get('reason')
                               or valor.get('reason')),
                    'categoria': valor.get('message_template_category')})
            elif campo == 'template_category_update':
                eventos.append({
                    'tipo': 'modelo_categoria', 'waba_id': waba_id,
                    'meta_id': str(valor.get('message_template_id') or ''),
                    'nome': valor.get('message_template_name'),
                    'idioma': valor.get('message_template_language'),
                    'categoria': valor.get('new_category')})
    return eventos


def _de_mensagens(waba_id, valor):
    phone_number_id = str((valor.get('metadata') or {}).get('phone_number_id') or '')
    # Quem usa nome de usuário pode vir sem telefone: aí a identidade é o user_id.
    perfis = {}
    for c in valor.get('contacts') or []:
        dados = {'nome': (c.get('profile') or {}).get('name'),
                 'username': (c.get('profile') or {}).get('username'),
                 'wa_id': c.get('wa_id'), 'bsuid': c.get('user_id')}
        for chave in (c.get('wa_id'), c.get('user_id')):
            if chave:
                perfis[chave] = dados
    saida = []
    for msg in valor.get('messages') or []:
        perfil = perfis.get(msg.get('from')) or perfis.get(msg.get('from_user_id')) or {}
        texto, midia_id, mime = _conteudo(msg)
        saida.append({
            'tipo': 'mensagem', 'waba_id': waba_id, 'phone_number_id': phone_number_id,
            'wa_id': msg.get('from') or perfil.get('wa_id'),
            'bsuid': msg.get('from_user_id') or perfil.get('bsuid'),
            'nome': perfil.get('nome'), 'username': perfil.get('username'),
            'wamid': msg.get('id'), 'momento': _inteiro(msg.get('timestamp')),
            'tipo_msg': msg.get('type') or 'unsupported', 'corpo': texto,
            'midia_id': midia_id, 'midia_mime': mime,
            'responde_a': (msg.get('context') or {}).get('id'),
            # Veio de anúncio "clique para o WhatsApp": abre a janela gratuita.
            'anuncio': msg.get('referral')})
    for st in valor.get('statuses') or []:
        erro = (st.get('errors') or [{}])[0]
        preco = st.get('pricing') or {}
        saida.append({
            'tipo': 'status', 'waba_id': waba_id, 'phone_number_id': phone_number_id,
            'wamid': st.get('id'), 'status': st.get('status'),
            'momento': _inteiro(st.get('timestamp')),
            'categoria': preco.get('category'), 'cobravel': preco.get('billable'),
            'tipo_preco': preco.get('type'),
            'erro_codigo': _inteiro(erro.get('code')),
            'erro_texto': ((erro.get('error_data') or {}).get('details')
                           or erro.get('message') or erro.get('title'))})
    return saida


_PEDIDOS_DE_SAIDA = frozenset({
    'sair', 'parar', 'pare', 'stop', 'cancelar', 'descadastrar', 'remover',
    'parar promocoes', 'parar mensagens', 'nao quero receber', 'nao quero mais',
    'nao quero mais receber', 'me tira da lista', 'sair da lista'})


def pede_saida(texto):
    """A pessoa pediu para parar de receber? Só frase inteira: 'parar' no meio de
    uma conversa de atendimento não pode descadastrar ninguém."""
    limpo = unicodedata.normalize('NFKD', (texto or '').strip().casefold())
    limpo = ''.join(c for c in limpo if not unicodedata.combining(c)).strip(' .!')
    return limpo in _PEDIDOS_DE_SAIDA
