"""
Dashboard de captação de leads (contato comercial).

Para conta de imóveis/serviço em que o resultado é o CADASTRO: formulário do
site (evento Lead do pixel) ou formulário da própria Meta (cadastro sem sair do
Instagram/Facebook). Mostra visitas à página, taxa de conversão para lead,
custo por lead, por empreendimento (campanha), por região (conjunto) e por
criativo.

Só entram as campanhas cujo nome tem o `filtro` do cliente (Le Prime: "[SK]",
as campanhas que a SK opera — a conta tem campanhas de outra agência).

Dois tipos de lead, contados separados, porque a taxa muda de sentido:
  • site       — visita → lead (offsite_conversion.fb_pixel_lead). O pixel só
                 dispara depois que o lead.php confirmou o cadastro.
  • formulário — clique → lead (formulário instantâneo; não há visita).

Todo valor já inclui o imposto da Meta (12,15%).

Rotas:
  GET /dash/leads/<slug>            — página (exige login ou ?t=)
  GET /api/dash/leads/<slug>/data   — JSON (?since=&until=&refresh=1)
"""

import json
import logging
import re

from flask import Blueprint, jsonify, render_template, request

from modules.conversas_dash import _grupos, _locais
from modules.ecommerce_dash import (_acct, _atualizar_liberado,
                                    _consolidar_criativos, _div,
                                    _fetch_miniaturas, _periodo_anterior,
                                    _primeiro)
from modules.meta_client import GRAPH_BASE, META_TAX_RATE, apply_meta_tax

logger = logging.getLogger(__name__)

leads_bp = Blueprint('leads_dash', __name__)

CACHE_TTL = 600  # 10 min

CLIENTES = {
    'leprime': {
        'nome': 'Le Prime',
        'ad_account_id': '918433759707452',
        'filtro': '[SK]',
    },
}

EVENTOS = {
    'visitas':    ('landing_page_view', 'omni_landing_page_view'),
    'leads_site': ('offsite_conversion.fb_pixel_lead',),
    'leads_form': ('onsite_conversion.lead_grouped', 'leadgen_grouped',
                   'leadgen.other'),
    'whatsapp':   ('offsite_conversion.fb_pixel_contact', 'contact_website',
                   'contact_total'),
}
_SOMA = ('custo', 'impressoes', 'cliques') + tuple(EVENTOS)


def _cfg(slug):
    return CLIENTES.get((slug or '').lower())


def _empreendimento(campanha):
    """'[SK] [Zaiden] [LEADS] ...' → 'Zaiden'. Sem colchetes, o nome todo."""
    partes = re.findall(r'\[([^\]]+)\]', campanha or '')
    resto = [p for p in partes if p.upper() not in ('SK', 'LEADS', 'LEAD')
             and not re.match(r'^[a-zç]{3}/\d{2}$', p.lower())]
    return resto[0].strip() if resto else (campanha or '(sem nome)')


def _regiao(conjunto):
    """'SK | Cj 01 - Curitiba e região - [35 a 64]' → 'Curitiba e região'."""
    n = re.sub(r'^\s*SK\s*\|\s*', '', conjunto or '', flags=re.I)
    n = re.sub(r'^Cj\s*\d+\s*-\s*', '', n, flags=re.I)
    n = re.sub(r'\s*-\s*\[[^\]]*\]\s*$', '', n)
    return n.strip() or (conjunto or '(sem nome)')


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
            **{k: _primeiro(acoes, EVENTOS[k]) for k in EVENTOS}}


def _fetch_conjuntos(cfg, token):
    """Status, destino (site ou formulário) e cidades de cada conjunto."""
    from modules.database import fetch_one
    from modules.meta_client import meta_get_paginated
    from modules.seguidores_dash import _terminou
    agora = fetch_one('SELECT NOW() AS agora')['agora']
    out = {}
    for s in meta_get_paginated(f'{GRAPH_BASE}/{_acct(cfg)}/adsets', {
            'access_token': token, 'limit': 100,
            'fields': ('name,campaign_id,effective_status,destination_type,'
                       'end_time,targeting,campaign{name,stop_time}')},
            timeout=60, max_pages=5):
        camp = s.get('campaign') or {}
        if cfg['filtro'].upper() not in (camp.get('name') or '').upper():
            continue
        out[s['id']] = {
            'ativo': (s.get('effective_status') == 'ACTIVE'
                      and not _terminou(agora, s.get('end_time'), camp.get('stop_time'))),
            'campanha_id': s.get('campaign_id'),
            'campanha': camp.get('name') or '',
            'formulario': s.get('destination_type') == 'ON_AD',
            'locais': _locais(s.get('targeting'))}
    return out


def _fetch_anuncios(cfg, since, until, token):
    rows = {}
    for r in _insights(cfg, token, since, until, level='ad', fields=(
            'ad_id,ad_name,adset_id,adset_name,campaign_id,campaign_name,'
            'spend,impressions,inline_link_clicks,actions')):
        if not r.get('ad_id') or cfg['filtro'].upper() not in (r.get('campaign_name') or '').upper():
            continue
        e = rows.setdefault(r['ad_id'], {
            'ad_id': r['ad_id'], 'ad': r.get('ad_name') or '(sem nome)',
            'conjunto_id': r.get('adset_id'), 'conjunto': r.get('adset_name') or '',
            'campanha_id': r.get('campaign_id'), 'campanha': r.get('campaign_name') or '',
            **{k: 0.0 for k in _SOMA}})
        for k, v in _medidas(r).items():
            e[k] += v
    return list(rows.values())


def _fetch_campanhas_quebra(cfg, since, until, token, **extra):
    return [{**{k: r.get(k) for k in (extra.get('breakdowns') or '').split(',') if k},
             'data': r.get('date_start'), 'campanha_id': r.get('campaign_id'),
             'campanha': r.get('campaign_name') or '', **_medidas(r)}
            for r in _insights(cfg, token, since, until, level='campaign', fields=(
                'campaign_id,campaign_name,spend,impressions,'
                'inline_link_clicks,actions'), **extra)
            if cfg['filtro'].upper() in (r.get('campaign_name') or '').upper()]


# ── Montagem ─────────────────────────────────────────────────────────────────

def _total(rows):
    t = {k: sum(r[k] for r in rows) for k in _SOMA}
    c = t['custo']
    leads = t['leads_site'] + t['leads_form']
    # Cliques só das linhas de formulário: é a base da taxa clique → lead.
    cliques_form = sum(r['cliques'] for r in rows if r.get('formulario'))
    return {
        **{k: round(v, 2) for k, v in t.items()},
        'leads': leads,
        'cpm': _div(c, t['impressoes'], 1000),
        'cpc': _div(c, t['cliques']),
        'ctr': _div(t['cliques'], t['impressoes'], 100),
        'custo_lead': _div(c, leads),
        'custo_visita': _div(c, t['visitas']),
        'taxa_visita_lead': _div(t['leads_site'], t['visitas'], 100),
        'taxa_clique_visita': _div(t['visitas'], sum(r['cliques'] for r in rows
                                                       if not r.get('formulario')), 100),
        'cliques_form': cliques_form,
        'taxa_clique_lead_form': _div(t['leads_form'], cliques_form, 100),
    }


def _ordem(x):
    """Mais leads primeiro; empate: mais barato."""
    return (-x['leads'], x['custo'])


def _marcar_tipo(rows, conjuntos):
    for r in rows:
        info = conjuntos.get(r.get('conjunto_id')) or {}
        r['formulario'] = info.get('formulario', r['leads_form'] > 0 and not r['visitas'])
    return rows


def _criativos(rows, mini, conjuntos):
    _consolidar_criativos(rows, mini)
    saida = []
    for linhas in _grupos(rows, lambda r: r['criativo']).values():
        t = _total(linhas)
        if not t['impressoes']:
            continue
        principal = max(linhas, key=lambda r: r['custo'])
        infos = [mini.get(r['ad_id']) or {} for r in linhas]
        pm = mini.get(principal['ad_id']) or {}
        saida.append({
            **t, 'nome': principal['ad'], 'thumb': pm.get('thumb'), 'link': pm.get('link'),
            'ativo': any(i.get('ativo') for i in infos) if any(infos) else None,
            'empreendimentos': sorted({_empreendimento(r['campanha']) for r in linhas})})
    return sorted(saida, key=_ordem)


# ── Rotas ────────────────────────────────────────────────────────────────────

@leads_bp.before_request
def _exigir_link():
    """Login ou ?t= do cliente — o repositório é público e o slug é chutável."""
    from modules.dash_links import acesso_por_link
    slug = (request.view_args or {}).get('slug', '')
    if acesso_por_link(f'leads:{slug}'):
        return None
    if request.path.startswith('/api/'):
        return jsonify({'success': False, 'error': 'Link inválido ou expirado.'}), 403
    return render_template('dash_error.html',
                           message='Link inválido ou expirado. Peça um novo link.',
                           code='DSH-403'), 403


@leads_bp.route('/dash/leads/<slug>')
def leads_page(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'leads-page:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return render_template('dash_error.html', message='Cliente não encontrado.',
                               code='DSH-404'), 404
    return render_template('dash_leads.html', slug=slug.lower(), nome=cfg['nome'])


@leads_bp.route('/api/dash/leads/<slug>/data')
def leads_data(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'leads-api:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return jsonify({'success': False, 'error': 'Cliente não encontrado'}), 404

    from modules.meta_client import _hoje_br, periodo_invalido
    hoje = _hoje_br()
    since = request.args.get('since') or hoje.replace(day=1).isoformat()
    until = min(request.args.get('until') or hoje.isoformat(), hoje.isoformat())
    erro = periodo_invalido(since, until)
    if erro:
        return jsonify({'success': False, 'error': erro}), 400

    from modules.meta_cache import get_or_fetch, invalidate
    prefixo = f'leads:{slug.lower()}'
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
    conjuntos = busca('conjuntos', '', '', lambda: _fetch_conjuntos(cfg, token),
                      'Status e cidades dos conjuntos', {})
    anteriores = busca('ads', ps, pu, lambda: _fetch_anuncios(cfg, ps, pu, token), padrao=[])
    diario = busca('diario', since, until, lambda: _fetch_campanhas_quebra(
        cfg, since, until, token, time_increment=1), 'Série diária', [])
    idade = busca('idade', since, until, lambda: _fetch_campanhas_quebra(
        cfg, since, until, token, breakdowns='age,gender'), 'Idade e gênero', [])
    local = busca('plataforma', since, until, lambda: _fetch_campanhas_quebra(
        cfg, since, until, token, breakdowns='publisher_platform'),
        'Instagram e Facebook', [])

    rows = _marcar_tipo([dict(r) for r in rows], conjuntos)
    anteriores = _marcar_tipo([dict(r) for r in anteriores], conjuntos)
    form_camp = {c['campanha_id'] for c in conjuntos.values() if c['formulario']}
    for lista in (diario, idade, local):
        for r in lista:
            r['formulario'] = r['campanha_id'] in form_camp

    ids = sorted(r['ad_id'] for r in rows if r['impressoes'])
    mini = busca('mini', since, until, lambda: _fetch_miniaturas(cfg, ids, token),
                 'Imagem dos criativos', {})

    total = _total(rows)

    campanhas = []
    for ls in _grupos(rows, lambda r: r['campanha_id']).values():
        t = _total(ls)
        if not t['impressoes']:
            continue
        infos = [conjuntos.get(r['conjunto_id']) or {} for r in ls]
        campanhas.append({**t, 'nome': ls[0]['campanha'],
                          'empreendimento': _empreendimento(ls[0]['campanha']),
                          'formulario': ls[0]['formulario'],
                          'ativo': any(i.get('ativo') for i in infos) if any(infos) else None,
                          'pct_custo': _div(t['custo'], total['custo'], 100, 1)})
    campanhas.sort(key=_ordem)
    rodando = {c['campanha_id'] for c in conjuntos.values() if c['ativo']}
    com_gasto = {c['empreendimento'] for c in campanhas}
    sem_gasto = sorted({_empreendimento(c['campanha']) for c in conjuntos.values()}
                       - com_gasto)

    regioes = []
    for nome, ls in _grupos(rows, lambda r: _regiao(r['conjunto'])).items():
        t = _total(ls)
        if not t['impressoes']:
            continue
        locais = sorted({l for r in ls for l in (conjuntos.get(r['conjunto_id']) or {}).get('locais', [])})
        regioes.append({**t, 'nome': nome, 'locais': locais,
                        'pct_custo': _div(t['custo'], total['custo'], 100, 1),
                        'pct_leads': _div(t['leads'], total['leads'], 100, 1),
                        'por_empreendimento': sorted(
                            ({'nome': e, **_total(x)} for e, x in
                             _grupos(ls, lambda r: _empreendimento(r['campanha'])).items()),
                            key=_ordem)})
    regioes.sort(key=_ordem)

    conjuntos_lista = sorted(({'nome': f'{_empreendimento(ls[0]["campanha"])} · {_regiao(ls[0]["conjunto"])}',
                               **_total(ls), 'formulario': ls[0]['formulario']}
                              for ls in _grupos(rows, lambda r: r['conjunto_id']).values()
                              if any(r['impressoes'] for r in ls)), key=_ordem)

    dias = [{'data': d, **_total(ls)}
            for d, ls in sorted(_grupos(diario, lambda r: r['data']).items())]
    publico = [{'idade': i, 'genero': g, **_total(ls)}
               for (i, g), ls in sorted(_grupos(idade, lambda r: (r['age'] or '', r['gender'] or '')).items())]
    plataformas = sorted(({'nome': p, **_total(ls)}
                          for p, ls in _grupos(local, lambda r: r['publisher_platform'] or '').items()),
                         key=_ordem)

    return jsonify({
        'success': True,
        'config': {'nome': cfg['nome'], 'imposto': META_TAX_RATE, 'filtro': cfg['filtro']},
        'periodo': {'since': since, 'until': until, 'anterior': {'since': ps, 'until': pu}},
        'totais': total,
        'site': _total([r for r in rows if not r['formulario']]),
        'form': _total([r for r in rows if r['formulario']]),
        'anterior': _total(anteriores),
        'campanhas': campanhas,
        'sem_gasto': sem_gasto,
        'rodando': len(rodando),
        'regioes': regioes,
        'conjuntos': conjuntos_lista,
        'criativos': _criativos(rows, mini, conjuntos),
        'diario': dias, 'publico': publico, 'plataformas': plataformas,
        'avisos': avisos,
    })
