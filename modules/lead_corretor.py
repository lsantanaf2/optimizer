"""
Lead do Sheets → grupo de WhatsApp do corretor, pela Evolution API.

Quem chama é o Apps Script da planilha de leads, no mesmo trigger de 1 minuto
que já manda o lead para a RD Station. O Apps Script carrega só um token
próprio (LEAD_CORRETOR_TOKEN); a apikey do Evolution nunca sai da VPS.

A mensagem vai para um GRUPO, não para o número do corretor: se ele trocar de
número, basta trocar o participante — nada aqui muda.

Vigia da sessão: o WhatsApp derruba sessão de aparelho conectado sem avisar
(já aconteceu: erro 401, ninguém viu por duas semanas). A cada 5 minutos o
/ping, que o timer do autodeploy chama de 60 em 60s, confere se a sessão está
'open'. Se não estiver — ou se o Evolution nem responder — sai um Web Push,
o mesmo canal do aviso de lead do CRM. Um check só cobre os dois casos.

    LEAD_CORRETOR_TOKEN — segredo compartilhado com o Apps Script
    WA_GRUPO_LEADS      — JID do grupo (...@g.us)

Rotas:
  POST /api/lead-corretor   — {nome, email, telefone, condicao, empreendimento,
                               rd_url, campanha, conjunto, anuncio}

Quem chama: o Apps Script do Ap Marcelo e o lead.php do site do cliente
(apartamentosportobelo.com), sempre servidor a servidor — o token nunca vai
para o navegador.
"""

import fcntl
import hmac
import json
import logging
import os
import re
import threading
import time

from flask import Blueprint, jsonify, request

from modules import whatsapp_evo

logger = logging.getLogger(__name__)

lead_corretor_bp = Blueprint('lead_corretor', __name__)

# Estado do vigia num arquivo, não em memória: são 4 workers do Gunicorn, e o
# /ping cai em qualquer um. Em memória cada worker teria seu cooldown e o
# alerta sairia até 4 vezes. O /tmp é do container, compartilhado entre eles.
# Some num deploy, e o pior caso é um alerta a mais.
_ESTADO = '/tmp/wa_vigia.json'
CHECAR_A_CADA = 300          # 5 min
REPETIR_ALERTA_A_CADA = 1800  # 30 min enquanto continuar fora


def _grupo():
    return (os.environ.get('WA_GRUPO_LEADS') or '').strip()


def _token_ok(recebido):
    esperado = (os.environ.get('LEAD_CORRETOR_TOKEN') or '').strip()
    # compare_digest: comparação em tempo constante, não vaza o token por
    # tempo de resposta. Token vazio no servidor = rota fechada.
    return bool(esperado) and hmac.compare_digest(str(recebido or ''), esperado)


def _com_estado(fn):
    """Lê, altera e grava o estado do vigia com trava de arquivo."""
    with open(_ESTADO, 'a+') as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            f.seek(0)
            try:
                estado = json.loads(f.read() or '{}')
            except ValueError:
                estado = {}
            resultado = fn(estado)
            f.seek(0)
            f.truncate()
            f.write(json.dumps(estado))
            return resultado
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def _alertar(chave, titulo, corpo):
    """Push com cooldown por chave: alerta repetido a cada 30 min, não a cada minuto."""
    agora = time.time()

    def _pode(estado):
        ult = (estado.get('alertas') or {}).get(chave, 0)
        if agora - ult < REPETIR_ALERTA_A_CADA:
            return False
        estado.setdefault('alertas', {})[chave] = agora
        return True

    if not _com_estado(_pode):
        return
    from modules import crm_push
    crm_push.avisar(titulo=titulo, corpo=corpo,
                    url='https://wa.xn--trfego-qta.com/manager', tag=f'wa-{chave}')


def _limpar_alerta(chave):
    """Devolve True se havia alerta aberto — para avisar que voltou."""
    def _fn(estado):
        return (estado.get('alertas') or {}).pop(chave, None) is not None
    return _com_estado(_fn)


def verificar_sessao():
    """Chamado pelo /ping. Sai na hora se checou há menos de 5 min."""
    if not whatsapp_evo.habilitado():
        return
    agora = time.time()

    def _vez(estado):
        if agora - estado.get('ultimo_check', 0) < CHECAR_A_CADA:
            return False
        estado['ultimo_check'] = agora
        return True

    try:
        if not _com_estado(_vez):
            return
    except OSError:
        logger.exception('[wa-vigia] estado ilegível')
        return

    def _worker():
        estado, detalhe = whatsapp_evo.estado_sessao()
        if estado == 'open':
            if _limpar_alerta('sessao'):
                from modules import crm_push
                crm_push.avisar(titulo='✅ WhatsApp voltou',
                                corpo='A sessão do Evolution está conectada de novo.',
                                url='https://wa.xn--trfego-qta.com/manager',
                                tag='wa-sessao')
            return
        logger.warning('[wa-vigia] sessão %s: %s', estado, detalhe)
        if estado == 'inacessivel':
            corpo = ('O Evolution não respondeu. Lead do corretor não está '
                     'saindo. Confira os containers wa-* na VPS.')
        else:
            corpo = (f'Sessão "{estado}". Lead do corretor não está saindo. '
                     'Abra o /manager e escaneie o QR de novo.')
        _alertar('sessao', '🔴 WhatsApp desconectado', corpo)

    threading.Thread(target=_worker, name='wa-vigia', daemon=True).start()


def _so_digitos(tel):
    return re.sub(r'\D', '', str(tel or ''))


def _mensagem(d):
    nome = (d.get('nome') or '').strip() or 'Sem nome'
    email = (d.get('email') or '').strip()
    tel = _so_digitos(d.get('telefone'))
    # O formulario das LPs manda o numero em E.164, com o DDI escolhido pelo
    # lead. Quando esse campo vem, ele e a verdade: prefixar 55 so vale para
    # quem nao manda DDI (o lead do formulario da Meta). Sem isso, numero de
    # fora do Brasil virava 55 + numero estrangeiro e o link nao abria.
    e164 = _so_digitos(d.get('e164'))
    condicao = (d.get('condicao') or '').strip()
    empreendimento = (d.get('empreendimento') or '').strip()

    linhas = [f"🏢 *Novo lead{' — ' + empreendimento if empreendimento else ''}*", '',
              f'👤 {nome}']
    if tel or e164:
        # wa.me abre a conversa com o lead num toque.
        tel_wa = e164 or (tel if tel.startswith('55') and len(tel) >= 12 else f'55{tel}')
        visivel = (d.get('telefone') or '').strip() or f'+{e164}'
        linhas.append(f'📱 {visivel} — wa.me/{tel_wa}')
    if email:
        linhas.append(f'✉️ {email}')
    if condicao:
        linhas.append(f'💰 Condição de pagamento: {condicao}')
    # De onde veio (UTMs da página de captura). O lead do formulário da Meta
    # não manda isso, e aí o bloco simplesmente não aparece.
    origem = [(rotulo, (d.get(campo) or '').strip()[:120])
              for rotulo, campo in (('Campanha', 'campanha'),
                                    ('Conjunto', 'conjunto'),
                                    ('Anúncio', 'anuncio'))]
    origem = [(r, v) for r, v in origem if v]
    if origem:
        linhas.append('')
        linhas += [f'📣 {r}: {v}' for r, v in origem]
    # Negociação criada na RD um passo antes (pelo Apps Script ou pelo
    # lead.php do site). Só abre para quem tem login nessa conta da RD.
    rd = (d.get('rd_url') or '').strip()
    if rd.startswith('https://'):
        linhas += ['', f'🔗 RD: {rd}']
    return '\n'.join(linhas)


@lead_corretor_bp.route('/api/lead-corretor', methods=['POST'])
def lead_corretor():
    dados = request.get_json(silent=True) or {}
    if not _token_ok(request.headers.get('X-Token') or dados.get('token')):
        return jsonify({'ok': False, 'erro': 'token inválido'}), 401

    if not (dados.get('email') or dados.get('telefone')):
        return jsonify({'ok': False, 'erro': 'lead sem e-mail e sem telefone'}), 400

    grupo = _grupo()
    if not (whatsapp_evo.habilitado() and grupo):
        return jsonify({'ok': False,
                        'erro': 'EVOLUTION_API_KEY ou WA_GRUPO_LEADS ausente'}), 503

    ok, info = whatsapp_evo.enviar_texto(grupo, _mensagem(dados))
    if not ok:
        logger.error('[lead-corretor] envio falhou: %s', info)
        # Falhou na hora do lead: avisa já, sem esperar o vigia de 5 min. O
        # Apps Script não marca a linha, então tenta de novo no próximo minuto.
        _alertar('envio', '🔴 Lead não foi pro WhatsApp',
                 f'{dados.get("nome") or "Lead"}: {info[:120]}')
        return jsonify({'ok': False, 'erro': info}), 502

    _limpar_alerta('envio')
    logger.info('[lead-corretor] enviado (msg %s)', info)
    return jsonify({'ok': True, 'id': info})
