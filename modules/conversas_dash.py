"""
Dashboard de campanhas de WhatsApp por região.

Para conta em que cada CONJUNTO de anúncios é uma região (cidade ou grupo de
cidades): mostra qual região traz mais conversa qualificada e a que custo, o
ritmo do orçamento do mês e os criativos.

Conversa qualificada = a pessoa mandou 3 ou mais mensagens depois do anúncio
(messaging_user_depth_3). É o mesmo critério da aba Loja da dash da MIMOS.

Dois recortes de gasto, de propósito:
  • Resultado (conversas, custo, regiões) usa só as campanhas de WhatsApp.
  • Orçamento usa a CONTA INTEIRA: campanha de alcance também gasta a verba
    do mês.

Todo valor já inclui o imposto da Meta (12,15%).

Rotas:
  GET /dash/conversas/<slug>            — página (exige login ou ?t=)
  GET /api/dash/conversas/<slug>/data   — JSON (?since=&until=&refresh=1)
"""

import calendar
import json
import logging
from datetime import datetime

from flask import Blueprint, jsonify, render_template, request

from modules.ecommerce_dash import (EVENTOS, _acct, _atualizar_liberado,
                                    _consolidar_criativos, _div,
                                    _fetch_miniaturas, _periodo_anterior,
                                    _primeiro)
from modules.meta_client import GRAPH_BASE, META_TAX_RATE, apply_meta_tax

logger = logging.getLogger(__name__)

conversas_bp = Blueprint('conversas_dash', __name__)

CACHE_TTL = 600  # 10 min

CLIENTES = {
    'amazza': {
        'nome': 'Amazza',
        'ad_account_id': '2305771903535579',
        # Mensal, com imposto da Meta incluído (combinado em 14/12/2026).
        'orcamento_mensal': 900.0,
    },
}

_CONV = ('conversas', 'conversa_2', 'conversa_3')
_SOMA = ('custo', 'impressoes', 'cliques') + _CONV


def _cfg(slug):
    return CLIENTES.get((slug or '').lower())


# ── Busca na Meta ────────────────────────────────────────────────────────────

def _insights(cfg, token, since, until, **extra):
    from modules.meta_client import meta_get_insights_rows
    params = {
        'access_token': token, 'limit': 500,
        'time_range': json.dumps({'since': since, 'until': until},
                                 separators=(',', ':')),
        **extra}
    return meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                                  params, timeout=60)


def _medidas(r):
    acoes = r.get('actions') or []
    return {'custo': apply_meta_tax(r.get('spend', 0)),
            'impressoes': int(r.get('impressions', 0) or 0),
            'cliques': int(r.get('inline_link_clicks', 0) or 0),
            **{k: _primeiro(acoes, EVENTOS[k]) for k in _CONV}}


def _locais(segmentacao):
    """Cidades (e raio) da segmentação do conjunto, para explicar a região."""
    geo = (segmentacao or {}).get('geo_locations') or {}
    nomes = []
    for c in geo.get('cities') or []:
        raio = c.get('radius')
        un = 'mi' if c.get('distance_unit') == 'mile' else 'km'
        nomes.append(f'{c.get("name")} (+{raio} {un})' if raio else c.get('name'))
    for chave in ('neighborhoods', 'subcities', 'zips', 'regions', 'custom_locations', 'places'):
        for c in geo.get(chave) or []:
            nomes.append(c.get('name') or c.get('address_string'))
    return [n for n in nomes if n]


def _fetch_conjuntos(cfg, token):
    """Conjuntos da conta: região, status e a verba diária que está ligada."""
    from modules.database import fetch_one
    from modules.meta_client import meta_get_paginated
    from modules.seguidores_dash import _terminou
    agora = fetch_one('SELECT NOW() AS agora')['agora']
    conjuntos, verba = {}, {}
    for s in meta_get_paginated(f'{GRAPH_BASE}/{_acct(cfg)}/adsets', {
            'access_token': token, 'limit': 100,
            'fields': ('name,campaign_id,effective_status,optimization_goal,'
                       'end_time,daily_budget,targeting,'
                       'campaign{daily_budget,stop_time}')},
            timeout=60, max_pages=5):
        camp = s.get('campaign') or {}
        ativo = (s.get('effective_status') == 'ACTIVE'
                 and not _terminou(agora, s.get('end_time'), camp.get('stop_time')))
        conjuntos[s['id']] = {
            'ativo': ativo, 'campanha_id': s.get('campaign_id'),
            'whatsapp': s.get('optimization_goal') == 'CONVERSATIONS',
            'locais': _locais(s.get('targeting'))}
        if ativo:
            cid = s.get('campaign_id')
            if int(camp.get('daily_budget') or 0):
                verba[cid] = int(camp['daily_budget']) / 100
            else:
                verba[cid] = verba.get(cid, 0) + int(s.get('daily_budget') or 0) / 100
    return {'conjuntos': conjuntos, 'verba_dia': round(sum(verba.values()), 2)}


def _fetch_anuncios(cfg, since, until, token):
    rows = {}
    for r in _insights(cfg, token, since, until, level='ad', fields=(
            'ad_id,ad_name,adset_id,adset_name,campaign_id,campaign_name,'
            'spend,impressions,inline_link_clicks,actions')):
        if not r.get('ad_id'):
            continue
        e = rows.setdefault(r['ad_id'], {
            'ad_id': r['ad_id'], 'ad': r.get('ad_name') or '(sem nome)',
            'conjunto_id': r.get('adset_id'), 'conjunto': r.get('adset_name') or '',
            'campanha_id': r.get('campaign_id'), 'campanha': r.get('campaign_name') or '',
            **{k: 0.0 for k in _SOMA}})
        for k, v in _medidas(r).items():
            e[k] += v
    return list(rows.values())


def _fetch_diario(cfg, since, until, token):
    return [{'data': r.get('date_start'), 'campanha_id': r.get('campaign_id'),
             'campanha': r.get('campaign_name') or '', **_medidas(r)}
            for r in _insights(cfg, token, since, until, level='campaign',
                               time_increment=1, fields=(
                                   'campaign_id,campaign_name,spend,impressions,'
                                   'inline_link_clicks,actions'))]


def _fetch_alcance(cfg, since, until, token):
    """Alcance por conjunto. Entre regiões diferentes quase não se repete."""
    out = {}
    for r in _insights(cfg, token, since, until, level='adset',
                       fields='adset_id,reach'):
        out[r.get('adset_id')] = out.get(r.get('adset_id'), 0) + int(r.get('reach', 0) or 0)
    return out


def _fetch_quebra(cfg, since, until, token, quebra):
    return [{**{k: r.get(k) for k in quebra.split(',')},
             'campanha_id': r.get('campaign_id'),
             'campanha': r.get('campaign_name') or '', **_medidas(r)}
            for r in _insights(cfg, token, since, until, level='campaign',
                               breakdowns=quebra, fields=(
                                   'campaign_id,campaign_name,spend,impressions,'
                                   'inline_link_clicks,actions'))]


# ── Montagem ─────────────────────────────────────────────────────────────────

def _total(rows):
    t = {k: sum(r[k] for r in rows) for k in _SOMA}
    c = t['custo']
    return {
        **{k: round(v, 2) for k, v in t.items()},
        'cpm': _div(c, t['impressoes'], 1000),
        'cpc': _div(c, t['cliques']),
        'ctr': _div(t['cliques'], t['impressoes'], 100),
        'conversa_clique': _div(t['conversas'], t['cliques'], 100),
        'custo_conversa': _div(c, t['conversas']),
        'custo_conversa_3': _div(c, t['conversa_3']),
        'taxa_qualificada': _div(t['conversa_3'], t['conversas'], 100),
    }


def _grupos(rows, chave):
    g = {}
    for r in rows:
        g.setdefault(chave(r), []).append(r)
    return g


def _ordem_resultado(x):
    """Mais qualificadas primeiro; empate: mais conversas, depois mais barato."""
    return (-x['conversa_3'], -x['conversas'], x['custo'])


def _regioes(rows, conjuntos, alcance, total):
    saida = []
    for cid, linhas in _grupos(rows, lambda r: r['conjunto_id']).items():
        info = conjuntos.get(cid) or {}
        t = _total(linhas)
        if not t['impressoes']:
            continue
        saida.append({
            **t, 'nome': linhas[0]['conjunto'], 'campanha': linhas[0]['campanha'],
            'ativo': info.get('ativo'), 'locais': info.get('locais') or [],
            'alcance': alcance.get(cid),
            'frequencia': _div(t['impressoes'], alcance.get(cid)),
            'pct_custo': _div(t['custo'], total['custo'], 100, 1),
            'pct_qualificadas': _div(t['conversa_3'], total['conversa_3'], 100, 1)})
    return sorted(saida, key=_ordem_resultado)


def _criativos(rows, mini):
    _consolidar_criativos(rows, mini)
    saida = []
    for linhas in _grupos(rows, lambda r: r['criativo']).values():
        t = _total(linhas)
        if not t['impressoes']:
            continue
        principal = max(linhas, key=lambda r: r['custo'])
        infos = [mini.get(r['ad_id']) or {} for r in linhas]
        pm = mini.get(principal['ad_id']) or {}
        por_regiao = [{'nome': n, **_total(ls)}
                      for n, ls in _grupos(linhas, lambda r: r['conjunto']).items()]
        por_regiao.sort(key=_ordem_resultado)
        saida.append({
            **t, 'nome': principal['ad'], 'thumb': pm.get('thumb'), 'link': pm.get('link'),
            'tambem': sorted({r['ad'] for r in linhas} - {principal['ad']}),
            'ativo': any(i.get('ativo') for i in infos) if any(infos) else None,
            'anuncios': len(linhas),
            'regioes': [{'nome': p['nome'], 'conversas': p['conversas'],
                         'conversa_3': p['conversa_3']} for p in por_regiao]})
    return sorted(saida, key=_ordem_resultado)


def _ritmo(orcamento, diario_mes, verba_dia, hoje):
    """Gasto do mês (conta inteira) contra o orçamento.

    A projeção soma a verba diária LIGADA HOJE aos dias que faltam. Dividir o
    gasto pelos dias do mês erraria para baixo quando a campanha começou no
    meio dele (Amazza: 10/12).
    """
    dias = calendar.monthrange(hoje.year, hoje.month)[1]
    por_dia = {}
    for r in diario_mes:
        por_dia[r['data']] = por_dia.get(r['data'], 0.0) + r['custo']
    gasto = sum(por_dia.values())
    hoje_gasto = por_dia.get(hoje.isoformat(), 0.0)
    restantes = dias - hoje.day                # depois de hoje
    verba = apply_meta_tax(verba_dia) if verba_dia is not None else None
    ideal = orcamento * hoje.day / dias
    if verba is not None:
        projecao = gasto + max(verba - hoje_gasto, 0) + verba * restantes
    else:
        projecao = gasto / hoje.day * dias
    saldo = orcamento - gasto
    # O que hoje já gastou saiu do saldo, então hoje só conta o resto do dia.
    por_dia_ideal = max(saldo + hoje_gasto, 0) / (restantes + 1)
    curva, acumulado = [], 0.0
    for d in range(1, dias + 1):
        iso = hoje.replace(day=d).isoformat()
        acumulado += por_dia.get(iso, 0.0)
        curva.append({'data': iso, 'ideal': round(orcamento * d / dias, 2),
                      'gasto': round(acumulado, 2) if d <= hoje.day else None,
                      'dia': round(por_dia.get(iso, 0.0), 2) if d <= hoje.day else None})
    return {
        'orcamento': orcamento, 'verba_meta': round(orcamento / (1 + META_TAX_RATE), 2),
        'gasto_mes': round(gasto, 2), 'pct': _div(gasto, orcamento, 100, 1),
        'ideal_ate_hoje': round(ideal, 2), 'desvio': round(gasto - ideal, 2),
        'projecao': round(projecao, 2), 'projecao_pela_verba': verba is not None,
        'saldo': round(saldo, 2),
        'verba_dia': verba_dia,
        'verba_dia_imposto': round(verba, 2) if verba is not None else None,
        'diario_ideal': round(por_dia_ideal, 2),
        'diario_ideal_meta': round(por_dia_ideal / (1 + META_TAX_RATE), 2),
        'dia': hoje.day, 'dias_mes': dias, 'mes': hoje.strftime('%m/%Y'),
        'inicio': min((d for d, v in por_dia.items() if v), default=None),
        'curva': curva}


# ── Rotas ────────────────────────────────────────────────────────────────────

@conversas_bp.before_request
def _exigir_link():
    """Login ou ?t= do cliente — o repositório é público e o slug é chutável."""
    from modules.dash_links import acesso_por_link
    slug = (request.view_args or {}).get('slug', '')
    if acesso_por_link(f'conversas:{slug}'):
        return None
    if request.path.startswith('/api/'):
        return jsonify({'success': False, 'error': 'Link inválido ou expirado.'}), 403
    return render_template('dash_error.html',
                           message='Link inválido ou expirado. Peça um novo link.',
                           code='DSH-403'), 403


@conversas_bp.route('/dash/conversas/<slug>')
def conversas_page(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'conversas-page:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return render_template('dash_error.html', message='Cliente não encontrado.',
                               code='DSH-404'), 404
    return render_template('dash_conversas.html', slug=slug.lower(), nome=cfg['nome'])


@conversas_bp.route('/api/dash/conversas/<slug>/data')
def conversas_data(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'conversas-api:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return jsonify({'success': False, 'error': 'Cliente não encontrado'}), 404

    from modules.meta_client import _hoje_br, periodo_invalido
    hoje = _hoje_br()
    inicio_mes = hoje.replace(day=1).isoformat()
    since = request.args.get('since') or inicio_mes
    until = min(request.args.get('until') or hoje.isoformat(), hoje.isoformat())
    erro = periodo_invalido(since, until)
    if erro:
        return jsonify({'success': False, 'error': erro}), 400

    from modules.meta_cache import get_or_fetch, invalidate
    prefixo = f'conversas:{slug.lower()}'
    if request.args.get('refresh') == '1' and _atualizar_liberado():
        invalidate(prefixo)

    from app import obter_token
    token = obter_token(cfg['ad_account_id'])
    if not token:
        return jsonify({'success': False,
                        'error': 'Sistema não autenticado na Meta.'}), 502

    avisos = []

    def busca(nome, a, b, fn, rotulo=None, padrao=None):
        """Cache de 10 min; se a Meta falhar, a tela abre sem aquele bloco."""
        try:
            return get_or_fetch((prefixo, nome, a, b), CACHE_TTL, fn)
        except Exception as e:
            logger.warning(f'[{prefixo}] {nome} falhou: {e}')
            if rotulo:
                avisos.append(f'{rotulo} indisponível agora. Tente atualizar em alguns minutos.')
            return padrao

    try:
        rows = get_or_fetch((prefixo, 'ads', since, until), CACHE_TTL,
                            lambda: _fetch_anuncios(cfg, since, until, token))
    except Exception as e:
        logger.error(f'[{prefixo}] insights falharam: {e}')
        return jsonify({'success': False,
                        'error': 'A Meta não respondeu. Tente de novo em alguns minutos.'}), 502

    ps, pu = _periodo_anterior(since, until)
    anteriores = busca('ads', ps, pu, lambda: _fetch_anuncios(cfg, ps, pu, token), padrao=[])
    estrutura = busca('conjuntos', '', '', lambda: _fetch_conjuntos(cfg, token),
                      'Status e cidades das regiões')
    conjuntos = (estrutura or {}).get('conjuntos') or {}
    diario = busca('diario', since, until, lambda: _fetch_diario(cfg, since, until, token),
                   'Série diária', [])
    diario_mes = busca('diario', inicio_mes, hoje.isoformat(),
                       lambda: _fetch_diario(cfg, inicio_mes, hoje.isoformat(), token),
                       'Ritmo do orçamento')
    alcance = busca('alcance', since, until,
                    lambda: _fetch_alcance(cfg, since, until, token), 'Alcance', {})
    idade = busca('idade', since, until,
                  lambda: _fetch_quebra(cfg, since, until, token, 'age,gender'),
                  'Idade e gênero', [])
    local = busca('plataforma', since, until,
                  lambda: _fetch_quebra(cfg, since, until, token, 'publisher_platform'),
                  'Instagram e Facebook', [])

    campanhas_wa = {c['campanha_id'] for c in conjuntos.values() if c['whatsapp']}

    def eh_wa(r):
        # O nome cobre campanha apagada, que não volta na lista de conjuntos.
        return r['campanha_id'] in campanhas_wa or 'WHATSAPP' in r['campanha'].upper()

    wa = [r for r in rows if eh_wa(r)]
    outras = [r for r in rows if not eh_wa(r)]
    ids = sorted(r['ad_id'] for r in wa if r['impressoes'])
    mini = busca('mini', since, until, lambda: _fetch_miniaturas(cfg, ids, token),
                 'Imagem dos criativos', {})

    total = _total(wa)
    alc = sum(alcance.get(c, 0) for c in {r['conjunto_id'] for r in wa}) or None
    total['alcance'] = alc
    total['frequencia'] = _div(total['impressoes'], alc)

    dias = [{'data': d, **_total(ls)}
            for d, ls in sorted(_grupos([r for r in diario if eh_wa(r)],
                                        lambda r: r['data']).items())]
    publico = [{'idade': i, 'genero': g, **_total(ls)}
               for (i, g), ls in sorted(_grupos([r for r in idade if eh_wa(r)],
                                                lambda r: (r['age'] or '', r['gender'] or '')).items())]
    plataformas = sorted(({'nome': p, **_total(ls)}
                          for p, ls in _grupos([r for r in local if eh_wa(r)],
                                               lambda r: r['publisher_platform'] or '').items()),
                         key=_ordem_resultado)

    return jsonify({
        'success': True,
        'config': {'nome': cfg['nome'], 'imposto': META_TAX_RATE},
        'periodo': {'since': since, 'until': until, 'anterior': {'since': ps, 'until': pu}},
        'totais': total,
        'anterior': _total([r for r in anteriores if eh_wa(r)]),
        'ritmo': (_ritmo(cfg['orcamento_mensal'], diario_mes,
                         estrutura['verba_dia'] if estrutura else None, hoje)
                  if diario_mes is not None else None),
        'regioes': _regioes(wa, conjuntos, alcance, total),
        'campanhas': sorted(({'nome': ls[0]['campanha'], **_total(ls)}
                             for ls in _grupos(wa, lambda r: r['campanha_id']).values()),
                            key=_ordem_resultado),
        'outras': sorted(({'nome': ls[0]['campanha'], **_total(ls),
                           'alcance': sum(alcance.get(c, 0) for c in {r['conjunto_id'] for r in ls}) or None}
                          for ls in _grupos(outras, lambda r: r['campanha_id']).values()),
                         key=lambda x: -x['custo']),
        'criativos': _criativos(wa, mini),
        'diario': dias, 'publico': publico, 'plataformas': plataformas,
        'avisos': avisos,
    })
