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

from flask import (Blueprint, Response, g, jsonify, redirect, render_template, request,
                   session, stream_with_context, url_for)

from modules.wa import clientes, cloud, core, crm_ponte, disparo, portas, precos, webhook
from modules.wa.erros import SemPermissao

logger = logging.getLogger(__name__)

wa_bp = Blueprint('wa', __name__)

_UUID = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
WEBHOOK_CORPO_MAX = 3 * 1024 * 1024


def _ctx():
    """De quem são os dados deste pedido: a conta, o papel e se é suporte.
    Calculado uma vez por pedido. None = logado, mas sem conta nenhuma."""
    if 'wa_ctx' not in g:
        uid = session.get('user_id')
        g.wa_ctx = clientes.contexto(uid, portas.usuario_da_casa(uid), session.get('wa_org'))
    return g.wa_ctx


def _org_id():
    return _ctx()['org']['id']


def _recusa(texto, status):
    if request.path.startswith('/api/'):
        return jsonify({'error': texto}), status
    return render_template('whatsapp_aviso.html', titulo='WhatsApp', texto=texto), status


def _logado(f):
    """Login + uma conta em que a pessoa pode entrar."""
    @wraps(f)
    def decorada(*args, **kwargs):
        if not session.get('user_id'):
            if request.path.startswith('/api/'):
                return jsonify({'error': 'Sua sessão terminou. Entre de novo.'}), 401
            return redirect(url_for('auth.login_page'))
        ctx = _ctx()
        if not ctx:
            return _recusa('Seu usuário não está ligado a nenhuma conta.', 403)
        if not ctx['org']['acesso']['entra']:
            return _recusa(ctx['org']['acesso']['aviso'] or 'Conta sem acesso.', 403)
        return f(*args, **kwargs)
    return decorada


# Todo id que chega pela URL precisa ser da conta de quem pede. Sem isto, um
# cliente abriria a conversa de outro só trocando o id.
_DONO_DE = {'conta_id': 'conta', 'contato_id': 'contato', 'mensagem_id': 'mensagem',
            'campanha_id': 'campanha'}


def _api(f):
    """Login + posse dos ids da URL + erro em JSON com a mensagem certa."""
    @wraps(f)
    def decorada(*args, **kwargs):
        ids = {k: v for k, v in kwargs.items() if k.endswith('_id')}
        if any(not _UUID.match(str(v)) for v in ids.values()):
            return jsonify({'error': 'Identificador inválido.'}), 400
        try:
            for nome, valor in ids.items():
                if nome in _DONO_DE and not clientes.pertence(_org_id(), _DONO_DE[nome], valor):
                    return jsonify({'error': 'Não encontrado.'}), 404
            return f(*args, **kwargs)
        except SemPermissao as e:
            return jsonify({'error': str(e)}), 403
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
    """O número do pedido (?conta= ou corpo) ou o primeiro ativo, sempre da
    conta de quem pede."""
    pedida = request.args.get('conta') or _corpo().get('conta')
    if pedida:
        if not _UUID.match(str(pedida)) or not clientes.pertence(_org_id(), 'conta', pedida):
            raise core.ErroDeUso('Número não encontrado.')
        return str(pedida)
    ativa = next((c for c in core.listar_contas(_org_id()) if c['ativo']), None)
    if not ativa:
        raise core.ErroDeUso('Nenhum número de WhatsApp conectado ainda.')
    return ativa['id']


def _so_dono():
    if _ctx()['papel'] != 'dono':
        raise SemPermissao('Só o dono da conta pode fazer isso.')


def _so_com_envio():
    """Conta vencida ou bloqueada lê tudo, mas não cria nem envia."""
    clientes.exigir_envio(_org_id())


def _crm():
    """O CRM é da casa: cliente nenhum lê lead nosso."""
    return bool(_ctx()['org']['interna'] and crm_ponte.disponivel())


def _conta_para_tela(org):
    return {k: org[k] for k in ('id', 'nome', 'interna', 'tipo', 'plano', 'plano_nome', 'situacao',
                                'valido_ate', 'limites', 'acesso', 'link_pagamento')}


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
    ctx = _ctx()
    return jsonify({
        'contas': core.listar_contas(_org_id()),
        'conta': _conta_para_tela(ctx['org']),
        'papel': ctx['papel'],
        'da_casa': ctx['da_casa'],
        'gere': ctx['gere'],
        'suporte': ctx['suporte'],
        'crm': _crm(),
        'webhook_url': _url_do_webhook(),
        'app_configurado': bool(portas.app_id() and portas.app_secret()),
        'versao_api': cloud.VERSAO,
        'links': core.links_da_meta(ctx['da_casa']),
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
    _so_dono()
    return jsonify(core.conferir_token(_token_do_pedido()))


@wa_bp.route('/api/wa/conexao/salvar', methods=['POST'])
@_api
def conexao_salvar():
    _so_dono()
    d = _corpo()
    conta = core.conectar(_token_do_pedido(), d.get('waba_id'), d.get('phone_number_id'),
                          owner_id=session.get('user_id'), org_id=_org_id())
    logger.warning(f"[wa] número {conta['phone_number_id']} conectado por {session['user_id']} "
                   f"na conta {_org_id()}.")
    aviso = None
    try:
        core.sincronizar_templates(conta['id'])
    except core.ErroDeUso as e:
        aviso = str(e)
    return jsonify({'conta': conta, 'aviso': aviso})


@wa_bp.route('/api/wa/conexao/<conta_id>/situacao')
@_api
def conexao_situacao(conta_id):
    _so_dono()
    return jsonify({'passos': core.situacao(conta_id)})


@wa_bp.route('/api/wa/conexao/<conta_id>/webhook', methods=['POST'])
@_api
def conexao_webhook(conta_id):
    _so_dono()
    return jsonify({'conta': core.ligar_webhook(conta_id, _url_do_webhook())})


@wa_bp.route('/api/wa/conexao/<conta_id>/registrar', methods=['POST'])
@_api
def conexao_registrar(conta_id):
    _so_dono()
    core.registrar_numero(conta_id, _corpo().get('pin'))
    return jsonify({'ok': True})


@wa_bp.route('/api/wa/conexao/<conta_id>/ativo', methods=['POST'])
@_api
def conexao_ativo(conta_id):
    _so_dono()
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
    _so_com_envio()
    d = _corpo()
    contato_id = core.garantir_contato(_conta_pedida(), d.get('telefone'), d.get('nome'))
    return jsonify({'contato': core.obter_contato(contato_id)})


@wa_bp.route('/api/wa/conversas/<contato_id>')
@_api
def conversa(contato_id):
    contato = core.obter_contato(contato_id)
    if not contato:
        return jsonify({'error': 'Contato não encontrado.'}), 404
    lead = crm_ponte.lead_do_numero(contato['wa_id']) if _crm() else None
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
    _so_dono()
    _so_com_envio()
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
    if not _crm():
        return jsonify({'total': 0})
    etapas = [e for e in (request.args.get('etapas') or '').split(',') if e]
    return jsonify({'total': crm_ponte.contagem(etapas, request.args.get('abandono') == '1')})


@wa_bp.route('/api/wa/disparos', methods=['POST'])
@_api
def disparos_criar():
    _so_dono()
    _so_com_envio()
    d = _corpo()
    if not _UUID.match(str(d.get('template_id') or '')):
        raise core.ErroDeUso('Escolha um modelo.')
    if d.get('origem') == 'crm':
        if not _crm():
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
@_api
def disparo_acao(campanha_id, acao):
    _so_dono()
    if acao == 'teste':
        _so_com_envio()
        disparo.enviar_teste(campanha_id, _corpo().get('telefone'),
                             autor_id=session.get('user_id'))
    elif acao == 'iniciar':
        _so_com_envio()
        disparo.iniciar(campanha_id)
    elif acao == 'pausar':
        disparo.pausar(campanha_id)
    elif acao == 'cancelar':
        disparo.cancelar(campanha_id)
    else:
        return jsonify({'error': 'Ação desconhecida.'}), 404
    return jsonify(disparo.resumo(campanha_id))


# ── Conta, plano e equipe ────────────────────────────────────────────────────

def _link_do_convite(token):
    return f'{request.host_url.rstrip("/")}/whatsapp/convite/{token}'


@wa_bp.route('/api/wa/conta')
@_api
def conta():
    ctx = _ctx()
    org, dono = ctx['org'], ctx['papel'] == 'dono'
    saida = {'conta': _conta_para_tela(org), 'papel': ctx['papel'], 'uso': clientes.uso(org['id']),
             'termos_versao': clientes.TERMOS_VERSAO}
    if dono and not org['interna']:
        saida['equipe'] = clientes.equipe(org['id'])
        saida['eu'] = session.get('user_id')
        if not org['parceiro_id']:
            saida['planos'] = clientes.planos_a_venda()
            saida['pagamentos'] = clientes.pagamentos(org['id'], 6)
    return jsonify(saida)


@wa_bp.route('/api/wa/equipe/convidar', methods=['POST'])
@_api
def equipe_convidar():
    _so_dono()
    d = _corpo()
    token = clientes.convidar(_org_id(), d.get('email'), d.get('papel') or 'atendente',
                              por=session.get('user_id'))
    return jsonify({'link': _link_do_convite(token), 'equipe': clientes.equipe(_org_id())})


@wa_bp.route('/api/wa/equipe/<user_id>/remover', methods=['POST'])
@_api
def equipe_remover(user_id):
    _so_dono()
    clientes.remover_membro(_org_id(), user_id, por=session.get('user_id'))
    return jsonify({'equipe': clientes.equipe(_org_id())})


@wa_bp.route('/api/wa/equipe/convite/<convite_id>/cancelar', methods=['POST'])
@_api
def equipe_cancelar_convite(convite_id):
    _so_dono()
    clientes.cancelar_convite(_org_id(), convite_id)
    return jsonify({'equipe': clientes.equipe(_org_id())})


# ── Convite e termos (sem login) ─────────────────────────────────────────────

_TOKEN = re.compile(r'^[A-Za-z0-9_-]{20,80}$')


def _sem_rastro(resposta, status=200):
    """A página do convite tem o token na URL: não vai em Referer nem em cache."""
    resp = resposta if isinstance(resposta, Response) else Response(resposta, status=status)
    resp.status_code = status
    resp.headers['Referrer-Policy'] = 'no-referrer'
    resp.headers['Cache-Control'] = 'no-store'
    return resp


@wa_bp.route('/whatsapp/convite/<token>', methods=['GET', 'POST'])
def convite(token):
    invalido = ('whatsapp_aviso.html', {'titulo': 'Convite',
                'texto': 'Este convite não vale mais. Peça um novo a quem convidou você.'})
    if not portas.dentro_do_limite(f'wa-convite|{portas.ip_do_pedido()}', 30, 600):
        return _sem_rastro(render_template('whatsapp_aviso.html', titulo='Convite',
                           texto='Muitas tentativas. Aguarde alguns minutos.'), 429)
    dados = clientes.convite_aberto(token) if _TOKEN.match(token) else None
    if not dados:
        return _sem_rastro(render_template(invalido[0], **invalido[1]), 404)
    erro = None
    if request.method == 'POST':
        senha = request.form.get('senha') or ''
        try:
            if senha != (request.form.get('senha2') or ''):
                raise core.ErroDeUso('As senhas não coincidem.')
            clientes.aceitar_convite(token, senha, request.form.get('termos') == '1')
            return _sem_rastro(render_template(
                'whatsapp_aviso.html', titulo='Conta criada',
                texto='Pronto. Entre com o seu e-mail e a senha que acabou de criar. No primeiro '
                      'acesso o sistema pede para ligar o código de segurança do celular.',
                entrar=True))
        except core.ErroDeUso as e:
            erro = str(e)
        except Exception:
            logger.exception('[wa] convite não aceito')
            erro = 'Não deu para criar a conta agora. Tente de novo em instantes.'
    return _sem_rastro(render_template('whatsapp_convite.html', convite=dados, erro=erro,
                                       senha_min=clientes.SENHA_MIN), 400 if erro else 200)


@wa_bp.route('/whatsapp/termos')
def termos():
    return render_template('whatsapp_termos.html', versao=clientes.TERMOS_VERSAO)


# ── Clientes (a casa e os parceiros) ─────────────────────────────────────────

@wa_bp.route('/whatsapp/clientes')
@_logado
def clientes_pagina():
    if not _ctx()['gere']:
        return redirect(url_for('wa.pagina'))
    return render_template('whatsapp_clientes.html')


@wa_bp.route('/api/wa/clientes')
@_api
def clientes_listar():
    ctx = _ctx()
    return jsonify({'clientes': clientes.listar(ctx), 'da_casa': ctx['da_casa'],
                    'planos': clientes.planos_a_venda() if ctx['da_casa'] else [],
                    'base': _conta_para_tela(ctx['base']),
                    'suporte_em': ctx['org']['id'] if ctx['suporte'] else None})


@wa_bp.route('/api/wa/clientes', methods=['POST'])
@_api
def clientes_criar():
    criado = clientes.criar(_ctx(), _corpo(), por=session.get('user_id'))
    return jsonify({'cliente': criado['org'],
                    'link': _link_do_convite(criado['convite']) if criado['convite'] else None})


@wa_bp.route('/api/wa/clientes/<org_id>')
@_api
def clientes_detalhe(org_id):
    ctx = _ctx()
    org = clientes.exigir_gestao(ctx, org_id)
    return jsonify({'cliente': org, 'equipe': clientes.equipe(org_id), 'uso': clientes.uso(org_id),
                    'pagamentos': clientes.pagamentos(org_id) if ctx['da_casa'] else []})


@wa_bp.route('/api/wa/clientes/<org_id>', methods=['POST'])
@_api
def clientes_atualizar(org_id):
    return jsonify({'cliente': clientes.atualizar(_ctx(), org_id, _corpo(),
                                                  por=session.get('user_id'))})


@wa_bp.route('/api/wa/clientes/<org_id>/pagamento', methods=['POST'])
@_api
def clientes_pagamento(org_id):
    return jsonify({'cliente': clientes.registrar_pagamento(_ctx(), org_id, _corpo(),
                                                            por=session.get('user_id'))})


@wa_bp.route('/api/wa/clientes/<org_id>/convite', methods=['POST'])
@_api
def clientes_convite(org_id):
    clientes.exigir_gestao(_ctx(), org_id)
    d = _corpo()
    token = clientes.convidar(org_id, d.get('email'), d.get('papel') or 'dono',
                              por=session.get('user_id'))
    return jsonify({'link': _link_do_convite(token), 'equipe': clientes.equipe(org_id)})


@wa_bp.route('/api/wa/clientes/<org_id>/membro/<user_id>/remover', methods=['POST'])
@_api
def clientes_remover_membro(org_id, user_id):
    clientes.exigir_gestao(_ctx(), org_id)
    clientes.remover_membro(org_id, user_id, por=session.get('user_id'))
    return jsonify({'equipe': clientes.equipe(org_id)})


@wa_bp.route('/api/wa/clientes/<org_id>/entrar', methods=['POST'])
@_api
def clientes_entrar(org_id):
    """Passa a ver o painel do cliente, para dar suporte. Fica registrado."""
    alvo = clientes.exigir_gestao(_ctx(), org_id)
    if not alvo['acesso']['entra']:
        raise core.ErroDeUso('Conta cancelada: reative antes de abrir o painel.')
    session['wa_org'] = org_id
    logger.warning(f"[wa] {session['user_id']} entrou na conta {org_id} em modo suporte.")
    return jsonify({'ok': True})


@wa_bp.route('/api/wa/clientes/sair', methods=['POST'])
@_api
def clientes_sair():
    session.pop('wa_org', None)
    return jsonify({'ok': True})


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
