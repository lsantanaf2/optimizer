"""
Dash de ganho de seguidores — etapa C1 (posts turbinados para o perfil).

Reproduz a análise que era feita à mão: para cada post turbinado, quanto foi
gasto na semana, quantos seguidores vieram dele e o custo por seguidor, contra a
semana anterior. Serve para decidir quais posts manter e quais trocar.

Fontes:
  1. Ads API, nível campanha, uma linha por campanha × semana (time_increment=7
     a partir de uma segunda-feira). Cada post turbinado é uma campanha cujo
     nome começa com "Post do Instagram:" (ou "DIST: Post do Instagram:").
  2. Ads API, /ads: miniatura, link do post e status de veiculação.
  3. IG Graph: total de seguidores hoje e novos seguidores por dia (últimos 30
     dias — limite da Meta; exige instagram_manage_insights e degrada sem ele).

Peso na API (ver docs/auditoria-meta-api-2026-12-05.md): uma abertura com o
cache vazio faz ~5 chamadas. As semanas fechadas ficam 6 h em cache e só a
semana corrente volta à Meta a cada 10 min. Não há ?refresh= público.

Rotas:
  GET /dash/seguidores/<slug>            — página (login ou ?t=)
  GET /api/dash/seguidores/<slug>/data   — JSON
"""

import json
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from flask import Blueprint, jsonify, render_template, request

from modules.meta_client import GRAPH_BASE, META_TAX_RATE

logger = logging.getLogger(__name__)

seguidores_bp = Blueprint('seguidores_dash', __name__)

BR_TZ = ZoneInfo('America/Sao_Paulo')
N_SEMANAS = 8   # semanas fechadas na tela, além da corrente

# O ID do perfil fica fixo: a conta de anúncios tem 18 perfis de Instagram
# vinculados e o primeiro da lista NÃO é o do cliente (era o bug da aba
# Instagram da dash de lançamento, que pega data[0]).
CONTAS = {
    'sorveteiro': {
        'nome': 'Sorveteiro Raiz',
        'ad_account_id': '741348911043132',
        'ig_user_id': '17841459165826420',
        'ig_username': 'sorveteiroraiz',
        'campaign_patterns': ['post do instagram:', 'publicação do instagram:'],
        # Avaliação de cada post na semana, contra a média de todos os posts
        # turbinados na mesma semana (o custo por seguidor varia com a época,
        # então uma meta fixa envelhece; a média anda junto).
        'gasto_minimo_semana': 20.0,   # abaixo disso, pouco dado para julgar
        'tolerancia': 1.3,             # até 30% acima da média = observar
    },
}

# Rótulos que a Meta usa para "seguiu o perfil" nos actions. A ordem é de
# confiança; nunca somar dois (seria a mesma pessoa contada duas vezes).
FOLLOW_TYPES = (
    'instagram_profile_follow_v2',
    'onsite_conversion.ig_follow',
    'onsite_conversion.follow',
    'instagram_profile_follow',
    'follow',
)


def _cfg(slug):
    return CONTAS.get((slug or '').lower())


def _acct(cfg):
    a = cfg['ad_account_id']
    return a if a.startswith('act_') else f'act_{a}'


def _hoje():
    return datetime.now(BR_TZ).date()


def _eh_post(nome, cfg):
    n = (nome or '').lower()
    return any(p in n for p in cfg['campaign_patterns'])


def _titulo(nome):
    n = nome or ''
    low = n.lower()
    for sep in ('post do instagram:', 'publicação do instagram:'):
        i = low.find(sep)
        if i >= 0:
            n = n[i + len(sep):]
            break
    return n.strip().strip('“”"').strip() or nome


def _seguidores_de(actions, tipos_vistos):
    """Seguidores de uma linha de insights.

    Guarda em tipos_vistos todo action_type com 'follow' no nome — vai no JSON
    como diagnóstico, porque a Meta já trocou esse rótulo antes.
    """
    mapa = {}
    for a in actions or []:
        t = a.get('action_type') or ''
        mapa[t] = mapa.get(t, 0) + int(float(a.get('value') or 0))
        if 'follow' in t or 'visit' in t:
            tipos_vistos.add(t)
    for t in FOLLOW_TYPES:
        if t in mapa:
            return mapa[t]
    # Rótulo novo que ainda não está na lista: usa o primeiro que fale em
    # follow (menos unfollow) em vez de mostrar zero.
    outros = sorted(t for t in mapa if 'follow' in t and 'unfollow' not in t)
    return mapa[outros[0]] if outros else 0


# ── Busca ────────────────────────────────────────────────────────────────────

def _fetch_semanas(cfg, since, until, token):
    """Linhas campanha × semana dos posts turbinados."""
    from modules.meta_client import meta_get_insights_rows
    params = {
        'access_token': token,
        'level': 'campaign',
        'fields': 'campaign_id,campaign_name,spend,impressions,reach,actions',
        'time_increment': 7,
        'limit': 500,
        'time_range': json.dumps({'since': since, 'until': until},
                                 separators=(',', ':')),
    }
    rows = meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                                  params, timeout=60)
    tipos = set()
    saida = []
    for r in rows:
        if not _eh_post(r.get('campaign_name'), cfg):
            continue
        saida.append({
            'campaign_id': r.get('campaign_id', ''),
            'nome': r.get('campaign_name', ''),
            'semana': r.get('date_start', ''),
            'gasto': float(r.get('spend') or 0),
            'impressoes': int(float(r.get('impressions') or 0)),
            'alcance': int(float(r.get('reach') or 0)),
            'seguidores': _seguidores_de(r.get('actions'), tipos),
        })
    return {'linhas': saida, 'tipos': sorted(tipos)}


def _fetch_criativos(cfg, token):
    """Miniatura, link do post e status, por campanha."""
    from modules.meta_client import meta_get_paginated
    params = {
        'access_token': token,
        'fields': ('campaign_id,effective_status,'
                   'creative{thumbnail_url,instagram_permalink_url}'),
        'filtering': json.dumps([{'field': 'campaign.name',
                                  'operator': 'CONTAIN',
                                  'value': 'Instagram'}],
                                separators=(',', ':')),
        'limit': 200,
    }
    ads = meta_get_paginated(f'{GRAPH_BASE}/{_acct(cfg)}/ads', params,
                             timeout=60, max_pages=5)
    por_camp = {}
    for a in ads:
        cid = a.get('campaign_id')
        if not cid:
            continue
        c = por_camp.setdefault(cid, {'thumb': None, 'link': None, 'ativo': False})
        cr = a.get('creative') or {}
        c['thumb'] = c['thumb'] or cr.get('thumbnail_url')
        c['link'] = c['link'] or cr.get('instagram_permalink_url')
        if a.get('effective_status') == 'ACTIVE':
            c['ativo'] = True
    return por_camp


def _fetch_perfil(cfg, token):
    from modules.meta_client import meta_get
    r = meta_get(f'{GRAPH_BASE}/{cfg["ig_user_id"]}',
                 {'fields': 'username,followers_count', 'access_token': token},
                 timeout=30)
    return {'username': r.get('username') or cfg['ig_username'],
            'seguidores': r.get('followers_count')}


def _fetch_novos_por_dia(cfg, token):
    """Novos seguidores por dia no perfil (todas as origens), 30 dias.

    O valor com end_time D 07/08:00 UTC fecha o dia anterior no fuso do
    Pacífico, então a data do dado é end_time − 1 dia.
    """
    from modules.meta_client import meta_get
    hoje = _hoje()
    r = meta_get(f'{GRAPH_BASE}/{cfg["ig_user_id"]}/insights', {
        'metric': 'follower_count',
        'period': 'day',
        'since': (hoje - timedelta(days=29)).isoformat(),
        'until': hoje.isoformat(),
        'access_token': token,
    }, timeout=30)
    dias = {}
    for m in r.get('data') or []:
        if m.get('name') != 'follower_count':
            continue
        for v in m.get('values') or []:
            fim = (v.get('end_time') or '')[:10]
            if not fim:
                continue
            d = datetime.strptime(fim, '%Y-%m-%d').date() - timedelta(days=1)
            dias[d.isoformat()] = int(v.get('value') or 0)
    return dias


# ── Montagem ─────────────────────────────────────────────────────────────────

def _cps(gasto, seg):
    return round(gasto / seg, 2) if seg else None


def _selo(gasto, seg, media, cfg):
    """manter / observar / trocar / pouco_dado, contra a média da semana."""
    if gasto < cfg['gasto_minimo_semana']:
        return 'pouco_dado'
    if not seg:
        return 'trocar'
    cps = gasto / seg
    if media is None or cps <= media:
        return 'manter'
    if cps <= media * cfg['tolerancia']:
        return 'observar'
    return 'trocar'


def montar(cfg, linhas, criativos, novos_dia, semanas_ini, hoje):
    """Junta tudo no formato da tela. Separado das rotas para ser testável."""
    semanas = []
    for ini in semanas_ini:
        d_ini = datetime.strptime(ini, '%Y-%m-%d').date()
        fim = min(d_ini + timedelta(days=6), hoje)
        semanas.append({'inicio': ini, 'fim': fim.isoformat(),
                        'atual': fim == hoje and d_ini + timedelta(days=6) >= hoje,
                        'gasto': 0.0, 'seguidores': 0, 'posts': 0})
    idx = {s['inicio']: s for s in semanas}

    posts = {}
    for l in linhas:
        s = idx.get(l['semana'])
        if s is None:
            continue
        p = posts.setdefault(l['campaign_id'], {
            'campaign_id': l['campaign_id'], 'nome': l['nome'],
            'titulo': _titulo(l['nome']), 'semanas': {}})
        w = p['semanas'].setdefault(l['semana'], {
            'gasto': 0.0, 'seguidores': 0, 'impressoes': 0, 'alcance': 0})
        w['gasto'] += l['gasto']
        w['seguidores'] += l['seguidores']
        w['impressoes'] += l['impressoes']
        w['alcance'] += l['alcance']
        s['gasto'] += l['gasto']
        s['seguidores'] += l['seguidores']

    for s in semanas:
        s['gasto'] = round(s['gasto'], 2)
        s['gasto_com_imposto'] = round(s['gasto'] * (1 + META_TAX_RATE), 2)
        s['custo_seguidor'] = _cps(s['gasto'], s['seguidores'])
        s['posts'] = sum(1 for p in posts.values()
                         if (p['semanas'].get(s['inicio']) or {}).get('gasto', 0) > 0)
        # Perfil: só soma a semana se a Meta devolveu todos os dias dela
        # (fora dos 30 dias, ou o dia de hoje, que ainda não fechou).
        d_ini = datetime.strptime(s['inicio'], '%Y-%m-%d').date()
        d_fim = datetime.strptime(s['fim'], '%Y-%m-%d').date()
        dias = [(d_ini + timedelta(days=i)).isoformat()
                for i in range((d_fim - d_ini).days + 1)]
        tem = [d for d in dias if d in novos_dia]
        s['perfil_novos'] = sum(novos_dia[d] for d in tem) if tem else None
        s['perfil_dias'] = len(tem)
        s['perfil_completo'] = bool(tem) and len(tem) == len(dias)

    saida = []
    for p in posts.values():
        info = criativos.get(p['campaign_id']) or {}
        p['thumb'] = info.get('thumb')
        p['link'] = info.get('link')
        p['ativo'] = bool(info.get('ativo'))
        tot_g = tot_s = 0
        for ini, w in p['semanas'].items():
            w['gasto'] = round(w['gasto'], 2)
            w['custo_seguidor'] = _cps(w['gasto'], w['seguidores'])
            media = idx[ini]['custo_seguidor']
            w['selo'] = _selo(w['gasto'], w['seguidores'], media, cfg)
            tot_g += w['gasto']
            tot_s += w['seguidores']
        p['total'] = {'gasto': round(tot_g, 2), 'seguidores': tot_s,
                      'custo_seguidor': _cps(tot_g, tot_s)}
        saida.append(p)
    saida.sort(key=lambda p: p['total']['gasto'], reverse=True)
    return semanas, saida


# ── Rotas ────────────────────────────────────────────────────────────────────

@seguidores_bp.before_request
def _exigir_link():
    """Login ou ?t= do link 'seguidores:<slug>' (o repositório é público)."""
    from modules.dash_links import acesso_por_link
    slug = (request.view_args or {}).get('slug', '')
    if acesso_por_link(f'seguidores:{slug}'):
        return None
    if request.path.startswith('/api/'):
        return jsonify({'success': False, 'error': 'Link inválido ou expirado.'}), 403
    return render_template('dash_error.html',
                           message='Link inválido ou expirado. Peça um novo link.',
                           code='DSH-403'), 403


@seguidores_bp.route('/dash/seguidores/<slug>')
def seguidores_page(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'seguidores-page:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return render_template('dash_error.html', message='Dashboard não encontrada.',
                               code='DSH-404'), 404
    return render_template('dash_seguidores.html', slug=slug, nome=cfg['nome'],
                           ig=cfg['ig_username'])


@seguidores_bp.route('/api/dash/seguidores/<slug>/data')
def seguidores_data(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'seguidores-api:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return jsonify({'success': False, 'error': 'Dashboard não encontrada'}), 404

    from app import obter_token
    token = obter_token(cfg['ad_account_id'])
    if not token:
        return jsonify({'success': False, 'error': 'Sistema não autenticado na Meta.'}), 502

    from modules.meta_cache import TTL_CLOSED, TTL_LIVE, get_or_fetch

    hoje = _hoje()
    seg_atual = hoje - timedelta(days=hoje.weekday())          # segunda-feira
    ini_fechadas = seg_atual - timedelta(days=7 * N_SEMANAS)
    fim_fechadas = seg_atual - timedelta(days=1)
    semanas_ini = [(ini_fechadas + timedelta(days=7 * i)).isoformat()
                   for i in range(N_SEMANAS + 1)]
    chave = f'seguidores:{slug}'
    avisos = []

    try:
        fechadas = get_or_fetch(
            (chave, 'semanas', ini_fechadas.isoformat(), fim_fechadas.isoformat()),
            TTL_CLOSED,
            lambda: _fetch_semanas(cfg, ini_fechadas.isoformat(),
                                   fim_fechadas.isoformat(), token))
        atual = get_or_fetch(
            (chave, 'semanas', seg_atual.isoformat(), hoje.isoformat()),
            TTL_LIVE,
            lambda: _fetch_semanas(cfg, seg_atual.isoformat(), hoje.isoformat(), token))
    except Exception as e:
        logger.error(f'[seguidores:{slug}] insights falharam: {e}')
        return jsonify({'success': False, 'error': f'Meta Ads: {e}'}), 502

    criativos = {}
    try:
        criativos = get_or_fetch((chave, 'criativos'), TTL_LIVE,
                                 lambda: _fetch_criativos(cfg, token))
    except Exception as e:
        logger.warning(f'[seguidores:{slug}] criativos falharam: {e}')
        avisos.append('Miniaturas e status dos posts indisponíveis agora.')

    perfil, novos_dia = None, {}
    try:
        perfil = get_or_fetch((chave, 'perfil'), TTL_LIVE,
                              lambda: _fetch_perfil(cfg, token))
    except Exception as e:
        logger.warning(f'[seguidores:{slug}] perfil falhou: {e}')
    try:
        novos_dia = get_or_fetch((chave, 'novos', hoje.isoformat()), TTL_LIVE,
                                 lambda: _fetch_novos_por_dia(cfg, token))
    except Exception as e:
        logger.warning(f'[seguidores:{slug}] follower_count falhou: {e}')
        avisos.append('Crescimento total do perfil indisponível (a Meta exige a '
                      'permissão de métricas do Instagram). Os números de anúncio '
                      'não dependem dela.')

    linhas = fechadas['linhas'] + atual['linhas']
    semanas, posts = montar(cfg, linhas, criativos, novos_dia, semanas_ini, hoje)

    return jsonify({
        'success': True,
        'conta': {'nome': cfg['nome'], 'ig': cfg['ig_username'],
                  'imposto': META_TAX_RATE,
                  'gasto_minimo_semana': cfg['gasto_minimo_semana'],
                  'tolerancia': cfg['tolerancia']},
        'perfil': perfil,
        'semanas': semanas,
        'posts': posts,
        'novos_por_dia': novos_dia,
        'avisos': avisos,
        'diagnostico': {'action_types': sorted(set(fechadas['tipos']) | set(atual['tipos']))},
        'gerado_em': datetime.now(BR_TZ).isoformat(),
    })


@seguidores_bp.route('/api/dash/seguidores/<slug>/sonda')
def seguidores_sonda(slug):
    """Diagnóstico (só logado): em que campo a Meta devolve os seguidores."""
    from flask import session
    if not session.get('user_id'):
        return jsonify({'success': False}), 403
    cfg = _cfg(slug)
    from app import obter_token
    from modules.meta_client import meta_get
    token = obter_token(cfg['ad_account_id'])
    hoje = _hoje()
    tr = json.dumps({'since': (hoje - timedelta(days=7)).isoformat(),
                     'until': (hoje - timedelta(days=1)).isoformat()},
                    separators=(',', ':'))
    saida = {}
    candidatos = request.args.get('f', 'actions,results|instagram_profile_follows|'
                                  'instagram_profile_follow|instagram_profile_follow_v2|'
                                  'instagram_follows|instagram_profile_visits').split('|')
    for campo in candidatos:
        try:
            r = meta_get(f'{GRAPH_BASE}/{_acct(cfg)}/insights', {
                'access_token': token, 'level': 'account',
                'fields': f'spend,{campo}', 'time_range': tr}, timeout=60)
            saida[campo] = r.get('data')
        except Exception as e:
            saida[campo] = f'ERRO: {str(e)[:200]}'
    return jsonify(saida)
