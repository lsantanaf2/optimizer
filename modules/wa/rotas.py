"""
Rotas do WhatsApp: a tela /whatsapp, a API dela e o webhook da Meta.

Único arquivo do pacote que conhece Flask. Tudo exige login, menos o webhook,
que é chamado pela Meta e se protege pela assinatura do corpo.
"""

import hmac
import json
import logging
import re
from functools import wraps

from flask import (Blueprint, Response, jsonify, redirect, render_template, request,
                   session, stream_with_context, url_for)

from modules.wa import cloud, core, crm_ponte, disparo, portas, precos, webhook

logger = logging.getLogger(__name__)

wa_bp = Blueprint('wa', __name__)

_UUID = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
WEBHOOK_CORPO_MAX = 3 * 1024 * 1024


def _logado(f):
    @wraps(f)
    def decorada(*args, **kwargs):
        if not session.get('user_id'):
            if request.path.startswith('/api/'):
                return jsonify({'error': 'Sua sessão terminou. Entre de novo.'}), 401
            return redirect(url_for('auth.login_page'))
        return f(*args, **kwargs)
    return decorada


def _api(f):
    """Login + erro em JSON com a mensagem certa para a tela."""
    @wraps(f)
    def decorada(*args, **kwargs):
        if any(not _UUID.match(str(v)) for v in kwargs.values()):
            return jsonify({'error': 'Identificador inválido.'}), 400
        try:
            return f(*args, **kwargs)
        except core.ErroDeUso as e:
            return jsonify({'error': str(e)}), 400
        except cloud.ErroWhatsApp as e:
            return jsonify({'error': f'A Meta recusou: {e}', 'codigo': e.codigo}), 502
        except Exception:
            logger.exception(f'[wa] {request.method} {request.path}')
            return jsonify({'error': 'Erro interno. Veja o log do servidor.'}), 500
    return _logado(decorada)


def _corpo():
    return request.get_json(silent=True) or {}


def _conta_pedida():
    """A conta do pedido (?conta= ou corpo) ou a primeira ativa."""
    pedida = request.args.get('conta') or _corpo().get('conta')
    if pedida:
        if not _UUID.match(str(pedida)):
            raise core.ErroDeUso('Número inválido.')
        return str(pedida)
    ativa = next((c for c in core.listar_contas() if c['ativo']), None)
    if not ativa:
        raise core.ErroDeUso('Nenhum número de WhatsApp conectado ainda.')
    return ativa['id']


def _url_do_webhook():
    return f'https://{request.host}/webhooks/whatsapp'


# ── Página ───────────────────────────────────────────────────────────────────

@wa_bp.route('/whatsapp')
@_logado
def pagina():
    return render_template('whatsapp.html')


@wa_bp.route('/api/wa/estado')
@_api
def estado():
    tabela = precos.tabela()
    return jsonify({
        'contas': core.listar_contas(),
        'crm': crm_ponte.disponivel(),
        'webhook_url': _url_do_webhook(),
        'app_configurado': bool(portas.app_id() and portas.app_secret()),
        'versao_api': cloud.VERSAO,
        'links': core.links_da_meta(),
        'precos': {k: float(v) for k, v in tabela.items()},
        'precos_vigencia': precos.VIGENCIA,
        'servico_gratis_mes': precos.SERVICO_GRATIS_POR_MES,
    })


# ── Conexão ──────────────────────────────────────────────────────────────────

def _token_do_pedido():
    """O token colado ou, se a tela pedir, o de um número já conectado."""
    if _corpo().get('usar_salvo'):
        return core.token_salvo(_conta_pedida())
    return _corpo().get('token')


@wa_bp.route('/api/wa/conexao/conferir', methods=['POST'])
@_api
def conexao_conferir():
    """Mostra o que o token alcança. O token NÃO é guardado aqui: a tela o
    manda de novo junto com a escolha do número."""
    return jsonify(core.conferir_token(_token_do_pedido()))


@wa_bp.route('/api/wa/conexao/salvar', methods=['POST'])
@_api
def conexao_salvar():
    d = _corpo()
    conta = core.conectar(_token_do_pedido(), d.get('waba_id'), d.get('phone_number_id'),
                          owner_id=session.get('user_id'))
    logger.warning(f"[wa] número {conta['phone_number_id']} conectado por {session['user_id']}.")
    aviso = None
    try:
        core.sincronizar_templates(conta['id'])
    except core.ErroDeUso as e:
        aviso = str(e)
    return jsonify({'conta': conta, 'aviso': aviso})


@wa_bp.route('/api/wa/conexao/<conta_id>/situacao')
@_api
def conexao_situacao(conta_id):
    return jsonify({'passos': core.situacao(conta_id)})


@wa_bp.route('/api/wa/conexao/<conta_id>/webhook', methods=['POST'])
@_api
def conexao_webhook(conta_id):
    return jsonify({'conta': core.ligar_webhook(conta_id, _url_do_webhook())})


@wa_bp.route('/api/wa/conexao/<conta_id>/registrar', methods=['POST'])
@_api
def conexao_registrar(conta_id):
    core.registrar_numero(conta_id, _corpo().get('pin'))
    return jsonify({'ok': True})


@wa_bp.route('/api/wa/conexao/<conta_id>/ativo', methods=['POST'])
@_api
def conexao_ativo(conta_id):
    core.definir_ativo(conta_id, bool(_corpo().get('ativo')))
    return jsonify({'conta': core.obter_conta(conta_id)})


# ── Conversas ────────────────────────────────────────────────────────────────

@wa_bp.route('/api/wa/conversas')
@_api
def conversas():
    lista = core.listar_conversas(_conta_pedida(), request.args.get('q'))
    return jsonify({'conversas': lista, 'nao_lidas': sum(c['nao_lidas'] for c in lista)})


@wa_bp.route('/api/wa/conversas/nova', methods=['POST'])
@_api
def conversa_nova():
    d = _corpo()
    contato_id = core.garantir_contato(_conta_pedida(), d.get('telefone'), d.get('nome'))
    return jsonify({'contato': core.obter_contato(contato_id)})


@wa_bp.route('/api/wa/conversas/<contato_id>')
@_api
def conversa(contato_id):
    contato = core.obter_contato(contato_id)
    if not contato:
        return jsonify({'error': 'Contato não encontrado.'}), 404
    lead = crm_ponte.lead_do_numero(contato['wa_id']) if crm_ponte.disponivel() else None
    return jsonify({'contato': contato, 'mensagens': core.listar_mensagens(contato_id),
                    'lead': lead})


@wa_bp.route('/api/wa/conversas/<contato_id>/texto', methods=['POST'])
@_api
def conversa_texto(contato_id):
    core.enviar_texto(contato_id, _corpo().get('texto'), autor_id=session.get('user_id'))
    return jsonify({'ok': True})


@wa_bp.route('/api/wa/conversas/<contato_id>/modelo', methods=['POST'])
@_api
def conversa_modelo(contato_id):
    d = _corpo()
    if not _UUID.match(str(d.get('template_id') or '')):
        raise core.ErroDeUso('Escolha um modelo.')
    core.enviar_template(contato_id, d['template_id'], d.get('valores_corpo'),
                         d.get('valor_cabecalho'), autor_id=session.get('user_id'))
    return jsonify({'ok': True})


@wa_bp.route('/api/wa/conversas/<contato_id>/lida', methods=['POST'])
@_api
def conversa_lida(contato_id):
    core.marcar_lidas(contato_id)
    return jsonify({'ok': True})


@wa_bp.route('/api/wa/conversas/<contato_id>/optout', methods=['POST'])
@_api
def conversa_optout(contato_id):
    core.definir_optout(contato_id, bool(_corpo().get('saiu')), 'marcado pelo operador')
    return jsonify({'contato': core.obter_contato(contato_id)})


# Só estes tipos abrem dentro da página. O resto baixa como arquivo: um HTML
# ou SVG mandado por um contato, aberto no nosso domínio, rodaria script com a
# sessão do operador.
_ABRE_NA_PAGINA = re.compile(r'^(image/(jpeg|png|webp|gif)|audio/[\w.+-]+|video/[\w.+-]+)$')


@wa_bp.route('/api/wa/midia/<mensagem_id>')
@_api
def midia(mensagem_id):
    dados = core.midia_da_mensagem(mensagem_id)
    if not dados:
        return jsonify({'error': 'Mensagem sem arquivo.'}), 404
    token, midia_id, mime = dados
    info = cloud.midia(token, midia_id)
    mime = (info.get('mime_type') or mime or '').split(';')[0].strip().lower()
    resp = cloud.baixar_midia(token, info['url'])
    if not resp.ok:
        resp.close()
        return jsonify({'error': 'A Meta não entregou o arquivo (expira em 30 dias).'}), 502
    seguro = bool(_ABRE_NA_PAGINA.match(mime))
    return Response(
        stream_with_context(resp.iter_content(64 * 1024)),
        content_type=mime if seguro else 'application/octet-stream',
        headers={'Content-Disposition': 'inline' if seguro else 'attachment',
                 'Content-Security-Policy': "sandbox; default-src 'none'",
                 'Cache-Control': 'private, max-age=3600'})


# ── Modelos ──────────────────────────────────────────────────────────────────

@wa_bp.route('/api/wa/modelos')
@_api
def modelos():
    return jsonify({'modelos': core.listar_templates(_conta_pedida())})


@wa_bp.route('/api/wa/modelos/sincronizar', methods=['POST'])
@_api
def modelos_sincronizar():
    conta_id = _conta_pedida()
    core.sincronizar_templates(conta_id)
    return jsonify({'modelos': core.listar_templates(conta_id)})


@wa_bp.route('/api/wa/modelos', methods=['POST'])
@_api
def modelos_criar():
    conta_id = _conta_pedida()
    resultado = core.criar_template(conta_id, _corpo())
    return jsonify({**resultado, 'modelos': core.listar_templates(conta_id)})


# ── Disparos ─────────────────────────────────────────────────────────────────

@wa_bp.route('/api/wa/disparos')
@_api
def disparos():
    conta_id = _conta_pedida()
    disparo.acordar()
    return jsonify({'disparos': disparo.listar(conta_id), 'custos': core.custos(conta_id)})


@wa_bp.route('/api/wa/disparos/publico')
@_api
def disparos_publico():
    """Quantos leads do CRM entram com o filtro escolhido."""
    if not crm_ponte.disponivel():
        return jsonify({'total': 0})
    etapas = [e for e in (request.args.get('etapas') or '').split(',') if e]
    return jsonify({'total': crm_ponte.contagem(etapas, request.args.get('abandono') == '1')})


@wa_bp.route('/api/wa/disparos', methods=['POST'])
@_api
def disparos_criar():
    d = _corpo()
    if not _UUID.match(str(d.get('template_id') or '')):
        raise core.ErroDeUso('Escolha um modelo.')
    if d.get('origem') == 'crm':
        if not crm_ponte.disponivel():
            raise core.ErroDeUso('O CRM não está disponível aqui.')
        pessoas = crm_ponte.destinatarios(d.get('etapas'), bool(d.get('abandono')))
    else:
        pessoas = disparo.ler_lista(d.get('lista'))
    criado = disparo.criar(
        _conta_pedida(), nome=d.get('nome'), template_id=d['template_id'], destinatarios=pessoas,
        valores_corpo=d.get('valores_corpo'), valor_cabecalho=d.get('valor_cabecalho'),
        nome_padrao=d.get('nome_padrao'), autor_id=session.get('user_id'))
    return jsonify({**criado, 'resumo': disparo.resumo(criado['id'])})


@wa_bp.route('/api/wa/disparos/<campanha_id>')
@_api
def disparo_resumo(campanha_id):
    dados = disparo.resumo(campanha_id)
    if not dados:
        return jsonify({'error': 'Disparo não encontrado.'}), 404
    if dados['status'] == 'enviando':
        disparo.acordar()
    return jsonify(dados)


@wa_bp.route('/api/wa/disparos/<campanha_id>/<acao>', methods=['POST'])
@_logado
def disparo_acao(campanha_id, acao):
    if not _UUID.match(campanha_id):
        return jsonify({'error': 'Identificador inválido.'}), 400
    try:
        if acao == 'teste':
            disparo.enviar_teste(campanha_id, _corpo().get('telefone'),
                                 autor_id=session.get('user_id'))
        elif acao == 'iniciar':
            disparo.iniciar(campanha_id)
        elif acao == 'pausar':
            disparo.pausar(campanha_id)
        elif acao == 'cancelar':
            disparo.cancelar(campanha_id)
        else:
            return jsonify({'error': 'Ação desconhecida.'}), 404
    except core.ErroDeUso as e:
        return jsonify({'error': str(e)}), 400
    except Exception:
        logger.exception(f'[wa] disparo {acao}')
        return jsonify({'error': 'Erro interno. Veja o log do servidor.'}), 500
    return jsonify(disparo.resumo(campanha_id))


# ── Webhook da Meta ──────────────────────────────────────────────────────────

@wa_bp.route('/webhooks/whatsapp', methods=['GET'])
def webhook_verificar():
    """A Meta chama uma vez, ao configurar, para conferir que a URL é nossa."""
    segredo = portas.app_secret()
    recebido = request.args.get('hub.verify_token') or ''
    if (segredo and request.args.get('hub.mode') == 'subscribe'
            and hmac.compare_digest(recebido, webhook.token_de_verificacao(segredo))):
        return Response(request.args.get('hub.challenge') or '', content_type='text/plain')
    return Response('recusado', status=403, content_type='text/plain')


@wa_bp.route('/webhooks/whatsapp', methods=['POST'])
def webhook_receber():
    if (request.content_length or 0) > WEBHOOK_CORPO_MAX:
        return Response('grande demais', status=413, content_type='text/plain')
    corpo = request.get_data()
    if not webhook.assinatura_confere(corpo, request.headers.get('X-Hub-Signature-256'),
                                      portas.app_secret()):
        logger.warning('[wa] webhook com assinatura inválida')
        return Response('assinatura inválida', status=403, content_type='text/plain')
    try:
        payload = json.loads(corpo)
    except ValueError:
        return Response('ok', content_type='text/plain')     # assinado mas ilegível: não repetir
    try:
        core.processar_webhook(payload)
    except Exception:
        # 500 faz a Meta repetir mais tarde; a gravação aguenta repetição.
        logger.exception('[wa] webhook não gravado')
        return Response('erro', status=500, content_type='text/plain')
    disparo.acordar()
    return Response('ok', content_type='text/plain')
