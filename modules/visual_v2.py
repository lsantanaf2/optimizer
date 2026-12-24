"""
Versão nova do visual (V2), ligada e desligada por pessoa.

Quem tem app_users.visual_v2 = true vê o botão no menu e escolhe a versão; a
escolha fica no cookie `visual` do navegador. Para todos os outros nada muda.

Com a V2 ligada, cada template que existe em templates/v2/ entra no lugar do
antigo de mesmo nome. Tela ainda não refeita abre a antiga dentro do menu novo:
o {% extends "base.html" %} dela cai em v2/base.html. Rotas e APIs são as mesmas.
"""

import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from flask import (Blueprint, has_request_context, jsonify, redirect, render_template,
                   request, session, url_for)
from flask.templating import Environment

logger = logging.getLogger(__name__)

visual_bp = Blueprint('visual', __name__)

COOKIE = 'visual'
_PASTA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'templates', 'v2')
_REFEITOS = frozenset(n for n in os.listdir(_PASTA) if n.endswith('.html')) if os.path.isdir(_PASTA) else frozenset()

_TTL = 60
_quem_pode = {}     # user_id → (quando, pode)


def pode_usar():
    """A pessoa logada tem a V2 liberada? Erro de banco = não (abre a de sempre)."""
    uid = session.get('user_id')
    if not uid:
        return False
    guardado = _quem_pode.get(uid)
    if guardado and time.monotonic() - guardado[0] < _TTL:
        return guardado[1]
    from modules.database import fetch_one
    try:
        row = fetch_one('SELECT visual_v2 FROM app_users WHERE id = %s', (uid,))
    except Exception as e:
        logger.warning(f'[v2] permissão não lida: {e}')
        return False
    pode = bool(row and row['visual_v2'])
    _quem_pode[uid] = (time.monotonic(), pode)
    return pode


def ligada():
    if not has_request_context():
        return False
    if _cliente_do_whatsapp():
        return True
    return request.cookies.get(COOKIE) == '2' and pode_usar()


def _cliente_do_whatsapp():
    """Cliente do produto WhatsApp só conhece a versão nova: não tem botão de
    troca nem tela antiga para comparar. Erro de banco = não (abre a de sempre)."""
    if not session.get('user_id'):
        return False
    from modules.auth import so_whatsapp
    try:
        return so_whatsapp()
    except Exception as e:
        logger.warning(f'[v2] escopo não lido: {e}')
        return False


class Ambiente(Environment):
    """Ambiente do Jinja que troca o template antigo pelo refeito, por requisição."""

    def get_template(self, name, parent=None, globals=None):
        if isinstance(name, str) and name in _REFEITOS and ligada():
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
    if not pode_usar():
        return redirect(url_for('index'))
    resp = redirect(_caminho_local(request.form.get('voltar')), code=303)
    resp.set_cookie(COOKIE, '2' if request.form.get('versao') == '2' else '1',
                    max_age=365 * 86400, httponly=True, samesite='Lax',
                    secure=os.getenv('SESSION_INSEGURA') != '1')
    return resp


# ── Início ───────────────────────────────────────────────────────────────────

@visual_bp.route('/inicio')
def inicio():
    if not ligada():        # a versão antiga não tem Início
        return redirect(url_for('index'))
    return render_template('inicio.html')


GUARDAR = timedelta(minutes=10)
MINIMO_ENTRE_BUSCAS = timedelta(minutes=1)      # "Atualizar" em sequência
_LOTE = 10                                      # contas por consulta à Meta


@visual_bp.route('/api/inicio/contas')
def api_contas():
    """Gasto e vendas de hoje e de ontem, hora a hora, das contas já usadas aqui.

    Só leitura, uma consulta à Meta por lote de contas. A resposta fica no banco
    por 10 min e vale para todos os workers.
    """
    if not pode_usar():
        return jsonify({'error': 'Não autenticado'}), 401
    from modules.database import fetch_one
    from modules.dash_snapshot import load_snapshot, save_snapshot

    uid = session['user_id']
    agora = fetch_one("SELECT NOW() AS t, NOW() AT TIME ZONE 'America/Sao_Paulo' AS br")
    hoje = agora['br'].date()
    guardado, em = load_snapshot(f'inicio:{uid}', 'contas', 'hoje')
    vale = bool(guardado) and guardado.get('dia') == hoje.isoformat()
    limite = MINIMO_ENTRE_BUSCAS if request.args.get('forcar') == '1' else GUARDAR
    if vale and agora['t'] - em < limite:
        return jsonify({**guardado, 'em': em.isoformat()})

    try:
        dados = _ler_contas(uid, hoje, agora['br'].hour)
    except Exception as e:
        logger.warning(f'[inicio] contas não lidas: {e}')
        if vale:
            return jsonify({**guardado, 'em': em.isoformat(), 'aviso': str(e)})
        return jsonify({'error': str(e)}), 502
    save_snapshot(f'inicio:{uid}', 'contas', 'hoje', dados)
    return jsonify({**dados, 'em': agora['t'].isoformat()})


def _ler_contas(uid, hoje, hora):
    from app import obter_token
    from modules.database import fetch_all
    from modules.meta_client import MetaRateLimited

    linhas = fetch_all("""
        SELECT i.meta_account_id AS id, i.account_name AS nome, s.cac_target_value AS cac
        FROM imported_ad_accounts i
        LEFT JOIN ad_account_settings s ON s.ad_account_id = i.id
        WHERE i.user_id = %s""", (uid,)) or []
    contas = {str(l['id']): l for l in linhas if str(l['id']).isdigit()}

    por_token = {}
    for cid in contas:
        token = obter_token(cid)
        if token:
            por_token.setdefault(token, []).append(cid)
    lotes = [(t, ids[i:i + _LOTE]) for t, ids in por_token.items() for i in range(0, len(ids), _LOTE)]

    ontem = hoje - timedelta(days=1)
    lidas, erros = {}, []

    def ler(token, ids):
        """Uma conta sem acesso derruba o lote inteiro: divide até achar qual é."""
        try:
            lidas.update(_consultar(token, ids, ontem, hoje))
        except MetaRateLimited:
            raise
        except Exception as e:
            if len(ids) == 1:
                erros.append(str(e))
                return
            meio = len(ids) // 2
            ler(token, ids[:meio])
            ler(token, ids[meio:])

    with ThreadPoolExecutor(max_workers=3) as ex:
        list(ex.map(lambda l: ler(*l), lotes))
    if lotes and not lidas:
        raise Exception(erros[0] if erros else 'A Meta não respondeu.')

    saida = []
    for cid, d in lidas.items():
        if not (sum(d['hoje']) or sum(d['ontem']) or d['vendas_hoje'] or d['vendas_ontem']):
            continue        # conta parada não entra na lista
        l = contas[cid]
        saida.append({'id': cid, 'nome': d['nome'] or l['nome'] or cid, 'moeda': d['moeda'],
                      'cac': float(l['cac']) if l['cac'] else None,
                      'hoje': [round(v, 2) for v in d['hoje']], 'ontem': [round(v, 2) for v in d['ontem']],
                      'vendas': d['vendas_hoje'], 'vendas_ontem': d['vendas_ontem'],
                      'vendas_ontem_ate_agora': sum(d['vendas_hora'][:hora + 1])})
    saida.sort(key=lambda c: -sum(c['hoje']))
    return {'dia': hoje.isoformat(), 'hora': hora, 'contas': saida, 'sem_acesso': len(erros)}


def _consultar(token, ids, ontem, hoje):
    from meta_api import MetaUploader
    from modules.meta_client import GRAPH_BASE, apply_meta_tax, meta_get

    periodo = json.dumps({'since': ontem.isoformat(), 'until': hoje.isoformat()}, separators=(',', ':'))
    corpo = meta_get(GRAPH_BASE, {
        'access_token': token,
        'ids': ','.join('act_' + i for i in ids),
        'fields': 'name,currency,insights.time_range(' + periodo + ').time_increment(1)'
                  '.breakdowns(hourly_stats_aggregated_by_advertiser_time_zone).limit(100)'
                  '{spend,actions,date_start}',
    }, timeout=45)
    saida = {}
    for chave, conta in corpo.items():
        d = {'nome': conta.get('name'), 'moeda': conta.get('currency') or 'BRL',
             'hoje': [0.0] * 24, 'ontem': [0.0] * 24, 'vendas_hora': [0] * 24,
             'vendas_hoje': 0, 'vendas_ontem': 0}
        for linha in (conta.get('insights') or {}).get('data', []):
            h = int((linha.get('hourly_stats_aggregated_by_advertiser_time_zone') or '0')[:2])
            dia = 'hoje' if linha.get('date_start') == hoje.isoformat() else 'ontem'
            vendas, _ = MetaUploader._extract_conversions(linha.get('actions'))
            d[dia][h] += apply_meta_tax(linha.get('spend'))
            d['vendas_' + dia] += vendas
            if dia == 'ontem':
                d['vendas_hora'][h] += vendas
        saida[chave.replace('act_', '')] = d
    return saida


@visual_bp.route('/api/inicio/pendencias')
def api_pendencias():
    """O que espera a pessoa hoje: leads, tarefas, envios que falharam, token da Meta."""
    if not pode_usar():
        return jsonify({'error': 'Não autenticado'}), 401
    from modules.crm_core import SLA_PRIMEIRO_CONTATO_MIN
    from modules.database import fetch_all, fetch_one

    uid = session['user_id']
    leads = fetch_all("""
        SELECT id, nome, EXTRACT(EPOCH FROM (NOW() - created_at)) / 60 AS minutos, COUNT(*) OVER () AS total
        FROM crm_leads
        WHERE status = 'ativo' AND etapa <> 'fechado' AND arquivado_em IS NULL
          AND captura_parcial IS FALSE AND primeira_tentativa_em IS NULL
        ORDER BY created_at DESC LIMIT 4""") or []
    tarefas = fetch_all("""
        SELECT t.lead_id, t.tipo, COALESCE(t.titulo, t.motivo) AS texto, l.nome,
               to_char(t.due_at AT TIME ZONE 'America/Sao_Paulo', 'DD/MM HH24:MI') AS quando,
               t.due_at < NOW() AS venceu,
               (t.due_at AT TIME ZONE 'America/Sao_Paulo')::date
                 = (NOW() AT TIME ZONE 'America/Sao_Paulo')::date AS de_hoje,
               COUNT(*) OVER () AS total
        FROM crm_tasks t JOIN crm_leads l ON l.id = t.lead_id
        WHERE t.status = 'pendente' AND l.arquivado_em IS NULL
          AND (t.due_at AT TIME ZONE 'America/Sao_Paulo')::date
              <= (NOW() AT TIME ZONE 'America/Sao_Paulo')::date
        ORDER BY t.due_at DESC LIMIT 4""") or []
    falhas = fetch_one("""
        SELECT COUNT(*) AS n FROM upload_history
        WHERE user_id = %s AND NOT success AND created_at > NOW() - INTERVAL '2 days'""", (uid,))
    acesso = fetch_one("""
        SELECT to_char(MAX(expires_at) AT TIME ZONE 'America/Sao_Paulo', 'DD/MM') AS dia,
               CEIL(EXTRACT(EPOCH FROM (MAX(expires_at) - NOW())) / 86400) AS faltam
        FROM user_meta_tokens WHERE user_id = %s""", (uid,))
    faltam = acesso and acesso['faltam']
    return jsonify({
        'prazo_min': SLA_PRIMEIRO_CONTATO_MIN,
        'leads': [{'id': str(l['id']), 'nome': l['nome'], 'minutos': int(l['minutos'])} for l in leads],
        'leads_total': leads[0]['total'] if leads else 0,
        'tarefas': [{'lead': str(t['lead_id']), 'nome': t['nome'], 'tipo': t['tipo'], 'texto': t['texto'],
                     'quando': t['quando'], 'venceu': t['venceu'], 'de_hoje': t['de_hoje']} for t in tarefas],
        'tarefas_total': tarefas[0]['total'] if tarefas else 0,
        'falhas_envio': falhas['n'] if falhas else 0,
        'meta_vence': {'dia': acesso['dia'], 'dias': int(faltam)} if faltam is not None and faltam <= 15 else None,
    })
