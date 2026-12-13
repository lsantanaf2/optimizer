"""
Conversa com o modelo de IA usando a chave do próprio cliente.

Sem banco e sem Flask, como o cloud.py: chave, modelo e texto entram; a
resposta já estruturada sai. Claude vai pelo SDK oficial da Anthropic; GPT vai
por HTTP. Trocar de provedor não muda nada para quem chama.
"""

import json
import logging

import requests

logger = logging.getLogger(__name__)

PROVEDORES = {'anthropic': 'Claude (Anthropic)', 'openai': 'GPT (OpenAI)'}
TIMEOUT = 60

# Só os modelos em que este pedido (saída estruturada + esforço baixo) é aceito.
# A lista mostrada ao cliente é o cruzamento disto com o que a chave dele alcança.
CLAUDE = (('claude-opus-5-5', 'Claude Opus 5.5 — o mais capaz'),
          ('claude-sonnet-5-5', 'Claude Sonnet 5.5 — equilíbrio'),
          ('claude-haiku-5-5', 'Claude Haiku 5.5 — o mais barato'),
          ('claude-fable-5-2', 'Claude Fable 5.2 — topo de linha'))
# Nestes, se o filtro de segurança recusar, a própria API tenta num modelo reserva.
_COM_RESERVA = frozenset({'claude-opus-5-5', 'claude-sonnet-5-5', 'claude-fable-5-2'})
_BETA_RESERVA = 'server-side-fallback-2026-07-01'

_FORA_DO_GPT = ('audio', 'realtime', 'tts', 'transcribe', 'image', 'embedding', 'instruct',
                'search', 'moderation', 'whisper', 'dall', 'codex', 'computer')

ESQUEMA = {
    'type': 'object',
    'properties': {
        'resposta': {'type': 'string',
                     'description': 'Mensagem para o contato, pronta para ir no WhatsApp.'},
        'passar_para_humano': {'type': 'boolean'},
        'motivo': {'type': 'string',
                   'description': 'Por que passar para uma pessoa. Vazio se não for passar.'},
        'resumo': {'type': 'string',
                   'description': 'Resumo da conversa até aqui, para o time, em até 3 frases.'},
        'dados': {'type': 'array',
                  'description': 'O que o contato informou (nome, interesse, orçamento...).',
                  'items': {'type': 'object',
                            'properties': {'campo': {'type': 'string'},
                                           'valor': {'type': 'string'}},
                            'required': ['campo', 'valor'], 'additionalProperties': False}},
    },
    'required': ['resposta', 'passar_para_humano', 'motivo', 'resumo', 'dados'],
    'additionalProperties': False,
}


class ErroIA(Exception):
    """Falha ao falar com o provedor, já em português para a tela.
    `chave` = a chave foi recusada (não adianta tentar de novo)."""

    def __init__(self, mensagem, *, chave=False):
        super().__init__(mensagem)
        self.chave = chave


def _resultado(texto, tokens_entrada, tokens_saida, modelo):
    try:
        d = json.loads(texto)
    except (TypeError, ValueError):
        raise ErroIA('A IA devolveu uma resposta fora do formato.') from None
    if not isinstance(d, dict):
        raise ErroIA('A IA devolveu uma resposta fora do formato.')
    dados = [{'campo': str(i.get('campo') or '')[:60], 'valor': str(i.get('valor') or '')[:300]}
             for i in (d.get('dados') or []) if isinstance(i, dict) and i.get('valor')][:20]
    return {'resposta': str(d.get('resposta') or '').strip(),
            'passar': bool(d.get('passar_para_humano')),
            'motivo': str(d.get('motivo') or '').strip()[:300],
            'resumo': str(d.get('resumo') or '').strip()[:1000],
            'dados': dados, 'modelo': modelo,
            'tokens_entrada': int(tokens_entrada or 0), 'tokens_saida': int(tokens_saida or 0)}


def _recusa(modelo, tokens_entrada=0, tokens_saida=0):
    """O filtro de segurança do provedor não deixou responder: vai para uma pessoa."""
    return {'resposta': '', 'passar': True, 'motivo': 'A IA não pôde responder a esta mensagem.',
            'resumo': '', 'dados': [], 'modelo': modelo,
            'tokens_entrada': int(tokens_entrada or 0), 'tokens_saida': int(tokens_saida or 0)}


# ── Claude ───────────────────────────────────────────────────────────────────

def _cliente_claude(chave):
    import anthropic
    return anthropic.Anthropic(api_key=chave, timeout=float(TIMEOUT), max_retries=1)


def _erro_claude(e):
    import anthropic
    if isinstance(e, (anthropic.AuthenticationError, anthropic.PermissionDeniedError)):
        return ErroIA('A Anthropic recusou a chave. Confira se ela está ativa e tem crédito.',
                      chave=True)
    if isinstance(e, anthropic.NotFoundError):
        return ErroIA('Esse modelo não está disponível para a sua chave.')
    if isinstance(e, anthropic.RateLimitError):
        return ErroIA('A Anthropic limitou os pedidos desta chave. Tente daqui a pouco.')
    if isinstance(e, anthropic.APIStatusError):
        if e.status_code >= 500:
            return ErroIA('A Anthropic está fora do ar agora. Tente daqui a pouco.')
        return ErroIA(f'A Anthropic recusou o pedido: {str(e.message)[:200]}')
    if isinstance(e, anthropic.APIConnectionError):
        return ErroIA('Não deu para falar com a Anthropic (rede ou demora).')
    return ErroIA('Erro ao falar com a Anthropic.')


def _modelos_claude(chave):
    import anthropic
    try:
        alcance = {m.id for m in _cliente_claude(chave).models.list(limit=1000)}
    except anthropic.APIError as e:
        raise _erro_claude(e) from None
    return [{'id': i, 'nome': n} for i, n in CLAUDE if i in alcance]


def _responder_claude(chave, modelo, fixo, variavel, mensagens):
    import anthropic
    if modelo not in dict(CLAUDE):
        raise ErroIA('Escolha um dos modelos da lista.')
    pedido = dict(
        model=modelo, max_tokens=16000, messages=mensagens,
        # O bloco fixo (roteiro + conhecimento) é igual em toda conversa: fica
        # em cache e custa uma fração. O que muda por contato vem depois dele.
        system=[{'type': 'text', 'text': fixo, 'cache_control': {'type': 'ephemeral'}},
                {'type': 'text', 'text': variavel}],
        output_config={'effort': 'low', 'format': {'type': 'json_schema', 'schema': ESQUEMA}})
    cliente = _cliente_claude(chave)
    try:
        if modelo in _COM_RESERVA:
            resp = cliente.beta.messages.create(betas=[_BETA_RESERVA], fallbacks='default',
                                                **pedido)
        else:
            resp = cliente.messages.create(**pedido)
    except anthropic.APIError as e:
        raise _erro_claude(e) from None
    uso = resp.usage
    entrada = ((uso.input_tokens or 0) + (getattr(uso, 'cache_read_input_tokens', 0) or 0)
               + (getattr(uso, 'cache_creation_input_tokens', 0) or 0))
    if resp.stop_reason == 'refusal':
        return _recusa(resp.model, entrada, uso.output_tokens)
    if resp.stop_reason == 'max_tokens':
        raise ErroIA('A resposta da IA ficou longa demais e foi cortada.')
    texto = next((b.text for b in resp.content if b.type == 'text'), None)
    return _resultado(texto, entrada, uso.output_tokens, resp.model)


# ── GPT ──────────────────────────────────────────────────────────────────────

_OPENAI = 'https://api.openai.com/v1'


def _chamar_openai(metodo, caminho, chave, corpo=None):
    try:
        resp = requests.request(metodo, _OPENAI + caminho, json=corpo, timeout=TIMEOUT,
                                headers={'Authorization': f'Bearer {chave}'})
    except requests.RequestException:
        raise ErroIA('Não deu para falar com a OpenAI (rede ou demora).') from None
    if resp.ok:
        try:
            return resp.json()
        except ValueError:
            raise ErroIA('A OpenAI devolveu uma resposta ilegível.') from None
    try:
        detalhe = str((resp.json().get('error') or {}).get('message') or '')[:200]
    except ValueError:
        detalhe = ''
    if resp.status_code in (401, 403):
        raise ErroIA('A OpenAI recusou a chave. Confira se ela está ativa e tem crédito.',
                     chave=True)
    if resp.status_code == 404:
        raise ErroIA('Esse modelo não está disponível para a sua chave.')
    if resp.status_code == 429:
        raise ErroIA('A OpenAI limitou os pedidos desta chave (ou acabou o crédito).')
    if resp.status_code >= 500:
        raise ErroIA('A OpenAI está fora do ar agora. Tente daqui a pouco.')
    raise ErroIA(f'A OpenAI recusou o pedido: {detalhe or resp.status_code}')


def _modelos_openai(chave):
    ids = sorted({str(m.get('id')) for m in (_chamar_openai('GET', '/models', chave).get('data')
                                             or []) if m.get('id')}, reverse=True)
    return [{'id': i, 'nome': i} for i in ids
            if i.startswith(('gpt-', 'o1', 'o3', 'o4', 'chatgpt-'))
            and not any(p in i for p in _FORA_DO_GPT)][:40]


def _responder_openai(chave, modelo, fixo, variavel, mensagens):
    corpo = {'model': modelo,
             'messages': [{'role': 'system', 'content': fixo + '\n\n' + variavel}] + mensagens,
             'response_format': {'type': 'json_schema',
                                 'json_schema': {'name': 'atendimento', 'strict': True,
                                                 'schema': ESQUEMA}}}
    d = _chamar_openai('POST', '/chat/completions', chave, corpo)
    escolha = (d.get('choices') or [{}])[0]
    mensagem, uso = escolha.get('message') or {}, d.get('usage') or {}
    entrada, saida = uso.get('prompt_tokens'), uso.get('completion_tokens')
    if mensagem.get('refusal') or escolha.get('finish_reason') == 'content_filter':
        return _recusa(d.get('model') or modelo, entrada, saida)
    if escolha.get('finish_reason') == 'length':
        raise ErroIA('A resposta da IA ficou longa demais e foi cortada.')
    return _resultado(mensagem.get('content'), entrada, saida, d.get('model') or modelo)


# ── Uma porta só ─────────────────────────────────────────────────────────────

def _chave(provedor, chave):
    chave = (chave or '').strip()
    if provedor not in PROVEDORES:
        raise ErroIA('Escolha Claude ou GPT.')
    if len(chave) < 20 or len(chave) > 400 or any(c.isspace() for c in chave):
        raise ErroIA('Cole a chave inteira, sem espaços.', chave=True)
    return chave


def modelos(provedor, chave):
    """Modelos que esta chave alcança. É também o teste de que a chave vale."""
    chave = _chave(provedor, chave)
    return _modelos_claude(chave) if provedor == 'anthropic' else _modelos_openai(chave)


def responder(provedor, chave, modelo, fixo, variavel, mensagens):
    """`mensagens`: [{'role': 'user'|'assistant', 'content': str}], a primeira
    e a última do contato ('user'). Devolve resposta, passar, motivo, resumo,
    dados, modelo e os tokens gastos."""
    chave = _chave(provedor, chave)
    if not mensagens or mensagens[0]['role'] != 'user' or mensagens[-1]['role'] != 'user':
        raise ErroIA('Não há mensagem do contato para responder.')
    if provedor == 'anthropic':
        return _responder_claude(chave, modelo, fixo, variavel, mensagens)
    return _responder_openai(chave, modelo, fixo, variavel, mensagens)
