"""
Dashboard de produto perpétuo — funil de veiculação até a compra.

Diferente da dash de lançamento: aqui não há fase nem planilha de vendas. O
recorte é o PRODUTO, pelas campanhas que trazem a tag dele no nome, e a venda
vem do Pixel (decisão do cliente em 02/12/2026: "puxe os dados de vendas do
facebook ads").

O que é reaproveitado de modules/dash.py, para a regra de métrica viver num
lugar só:
  fetch_meta_ads_by_ad  — insights por anúncio, já com imposto e eventos do funil
  funil_de              — as 5 etapas e as taxas de passagem
  campanhas_de          — agregação por campanha

O que é próprio daqui: custo de cada etapa do funil (CPM → custo por compra),
a taxa de página para compra e a série diária recortada pelo produto.

Rotas:
  GET /dash/perpetuo/<slug>            — página (exige login ou ?t=)
  GET /api/dash/perpetuo/<slug>/data   — JSON (?since=&until=&refresh=1)
"""

import json
import logging
from datetime import date, datetime, timedelta

from flask import Blueprint, jsonify, render_template, request

from modules.meta_client import GRAPH_BASE, META_TAX_RATE, apply_meta_tax

logger = logging.getLogger(__name__)

perpetuo_bp = Blueprint('perpetuo_dash', __name__)

CACHE_TTL = 600  # 10 min


# ── Produtos ─────────────────────────────────────────────────────────────────
# campaign_patterns casa por TEXTO no nome da campanha, sem exigir colchete: na
# conta do Sorveteiro as tags aparecem como [PROTEICO], mas já houve campanha
# subindo sem colchete nenhum (ver a BLACK26 na dash de lançamento).
PERPETUOS = {
    'proteico': {
        'nome': 'Proteico Raiz',
        'expert': 'Edu — Sorveteiro Raiz',
        'ad_account_id': '741348911043132',
        'campaign_patterns': ['PROTEICO'],
        # Evento confirmado nas campanhas em 02/12/2026 via Ads MCP.
        'conversion_event': 'offsite_conversion.fb_pixel_purchase',
        # Comissão final da Hotmart por venda (informado pelo cliente em
        # 02/12/2026). É o que entra de verdade, depois da taxa da plataforma —
        # diferente do valor do Pixel, que é o preço cheio pago pelo comprador.
        # ROAS e lucro saem daqui, não do action_value.
        'ticket_comissao': 1543.48,
    },
}


def _cfg(slug):
    return PERPETUOS.get((slug or '').lower())


def _acct(cfg):
    a = cfg['ad_account_id']
    return a if a.startswith('act_') else f'act_{a}'


def _do_produto(rows, cfg):
    """Só as linhas das campanhas deste produto."""
    padroes = [p.lower() for p in (cfg.get('campaign_patterns') or [])]
    if not padroes:
        return rows
    return [r for r in rows
            if any(p in (r.get('campaign_name') or '').lower() for p in padroes)]


def _fetch_alcance(cfg, since, until, token):
    """Alcance e frequência no nível da campanha.

    Alcance não é somável entre campanhas (a mesma pessoa atingida por duas
    contaria duas vezes), então quando o produto roda em mais de uma campanha o
    número volta marcado como aproximado e a tela avisa.
    """
    from modules.meta_client import meta_get_insights_rows
    params = {
        'access_token': token, 'level': 'campaign',
        'fields': 'campaign_name,reach,impressions', 'limit': 500,
        'time_range': json.dumps({'since': since, 'until': until},
                                 separators=(',', ':')),
    }
    linhas = _do_produto(
        meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                               params, timeout=60),
        cfg)
    alcance = sum(int(r.get('reach', 0) or 0) for r in linhas)
    return {'alcance': alcance, 'exato': len(linhas) <= 1, 'campanhas': len(linhas)}


def _fetch_diario(cfg, since, until, token):
    """Série diária do produto: investimento, entrega e compras por dia."""
    # _first_action tenta os action_types em ordem de confiança e para no
    # primeiro que existir — somar todos contaria a mesma conversão duas vezes.
    from modules.dash import (FUNIL_EVENTOS, _first_action, _sum_action_money,
                              _sum_action_value)
    from modules.meta_client import meta_get_insights_rows
    params = {
        'access_token': token, 'level': 'campaign',
        'fields': ('campaign_name,spend,impressions,inline_link_clicks,'
                   'actions,action_values'),
        'limit': 500, 'time_increment': 1,
        'time_range': json.dumps({'since': since, 'until': until},
                                 separators=(',', ':')),
    }
    bruto = meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                                   params, timeout=60)
    evento = cfg['conversion_event']

    por_dia = {}
    for r in _do_produto(bruto, cfg):
        d = r.get('date_start')
        if not d:
            continue
        acoes = r.get('actions') or []
        e = por_dia.setdefault(d, {'custo': 0.0, 'impressoes': 0, 'cliques': 0,
                                   'lpv': 0, 'checkout': 0, 'compras': 0,
                                   'receita': 0.0})
        e['custo'] += apply_meta_tax(r.get('spend', 0))
        e['impressoes'] += int(r.get('impressions', 0) or 0)
        e['cliques'] += int(r.get('inline_link_clicks', 0) or 0)
        e['lpv'] += _first_action(acoes, FUNIL_EVENTOS['lpv'])
        e['checkout'] += _first_action(acoes, FUNIL_EVENTOS['checkout'])
        e['compras'] += _sum_action_value(acoes, evento)
        # Receita em _sum_action_money: _sum_action_value trunca para int e
        # comeria os centavos de cada venda.
        e['receita'] += _sum_action_money(r.get('action_values') or [], evento)

    saida = []
    for d, v in sorted(por_dia.items()):
        v['custo'] = round(v['custo'], 2)
        v['receita'] = round(v['receita'], 2)
        v['cpa'] = round(v['custo'] / v['compras'], 2) if v['compras'] else None
        saida.append({'data': d, **v})
    return saida


def _funil_com_custo(rows, cfg, alcance=None):
    """O funil do dash.py mais o custo de cada etapa.

    O pedido foi "desde o CPM até o custo por compra": cada degrau mostra
    quanto custou chegar ali, além da taxa de passagem do degrau anterior.
    """
    from modules.dash import funil_de

    base = funil_de(rows, alcance)
    custo = sum(r['spend'] for r in rows)

    # Por etapa: rótulo do custo unitário e o divisor que faz sentido nela.
    rotulos = {
        'impressoes': ('CPM', 1000),
        'cliques':    ('por clique', 1),
        'lpv':        ('por visita', 1),
        'checkout':   ('por checkout', 1),
        'compra':     ('por compra', 1),
    }
    for e in base['etapas']:
        rotulo, fator = rotulos.get(e['key'], ('por unidade', 1))
        e['custo_label'] = rotulo
        e['custo'] = (round(custo / e['valor'] * fator, 2)
                      if e['valor'] else None)

    por_chave = {e['key']: e['valor'] for e in base['etapas']}
    lpv, compras = por_chave.get('lpv', 0), por_chave.get('compra', 0)

    # Taxa que o cliente pediu e que não existe no funil da dash de cliente:
    # da página direto para a compra, pulando o checkout. É a leitura de
    # eficiência da página, sem o ruído do abandono de carrinho.
    base['pagina_para_compra'] = (round(compras / lpv * 100, 2) if lpv else None)
    base['custo_total'] = round(custo, 2)
    return base


def _totais(rows, diario, cfg):
    """Totais do período, com as taxas e custos que a tela mostra no topo.

    A receita que manda é `compras × ticket_comissao` — a comissão final da
    Hotmart, que é o dinheiro que de fato entra. O valor do Pixel fica à parte
    (`receita_pixel`), como conferência: ele traz o preço cheio pago pelo
    comprador, e quando a página não envia valor no evento vem zerado.
    """
    custo = sum(r['spend'] for r in rows)
    imp = sum(r['impressions'] for r in rows)
    cliques = sum(r['clicks'] for r in rows)
    lpv = sum(r['funil']['lpv'] for r in rows)
    checkout = sum(r['funil']['checkout'] for r in rows)
    compras = sum(r['conversions'] for r in rows)
    receita_pixel = sum(r['revenue_real'] for r in rows)

    ticket = cfg.get('ticket_comissao')
    receita = round(compras * ticket, 2) if ticket else round(receita_pixel, 2)
    return {
        'custo': round(custo, 2),
        'impressoes': imp,
        'cliques': cliques,
        'lpv': lpv,
        'checkout': checkout,
        'compras': compras,
        'receita': receita,
        'receita_pixel': round(receita_pixel, 2),
        'ticket': ticket,
        'ticket_pixel': round(receita_pixel / compras, 2) if compras and receita_pixel else None,
        'ads': len(rows),
        'dias': len(diario),
        'cpm': round(custo / imp * 1000, 2) if imp else None,
        'cpc': round(custo / cliques, 2) if cliques else None,
        'ctr': round(cliques / imp * 100, 2) if imp else None,
        'connect_rate': round(lpv / cliques * 100, 2) if cliques else None,
        'cpa': round(custo / compras, 2) if compras else None,
        'roas': round(receita / custo, 2) if custo and receita else None,
        'lucro': round(receita - custo, 2),
        # Teto de CPA para o produto se pagar: acima disso cada venda dá
        # prejuízo, porque a comissão não cobre o anúncio.
        'cpa_teto': ticket,
    }


def _periodo(cfg):
    """Padrão: últimos 30 dias até ontem. Perpétuo não tem data de carrinho,
    então a janela móvel é o que faz sentido; hoje fica de fora porque o dia
    corrente entrega parcial e distorce o CPA."""
    ontem = date.today() - timedelta(days=1)
    return (ontem - timedelta(days=29)).isoformat(), ontem.isoformat()


# ── Rotas ────────────────────────────────────────────────────────────────────

@perpetuo_bp.before_request
def _exigir_link():
    """Mesma proteção da dash de lançamento: login ou ?t= do produto.

    Sem isso bastaria chutar o slug ('proteico') para ver gasto e criativo do
    cliente — o repositório é público.
    """
    from modules.dash_links import acesso_por_link
    slug = (request.view_args or {}).get('slug', '')
    if acesso_por_link(f'perpetuo:{slug}'):
        return None
    if request.path.startswith('/api/'):
        return jsonify({'success': False, 'error': 'Link inválido ou expirado.'}), 403
    return render_template('dash_error.html',
                           message='Link inválido ou expirado. Peça um novo link.',
                           code='DSH-403'), 403


@perpetuo_bp.route('/dash/perpetuo/<slug>')
def perpetuo_page(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'perpetuo-page:{slug}')

    cfg = _cfg(slug)
    if not cfg:
        return render_template('dash_error.html',
                               message='Produto não encontrado.',
                               code='DSH-404'), 404
    return render_template('dash_perpetuo.html', slug=slug, nome=cfg['nome'],
                           expert=cfg['expert'])


@perpetuo_bp.route('/api/dash/perpetuo/<slug>/data')
def perpetuo_data(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'perpetuo-api:{slug}')

    cfg = _cfg(slug)
    if not cfg:
        return jsonify({'success': False, 'error': 'Produto não encontrado'}), 404

    hoje = date.today().isoformat()
    padrao_since, padrao_until = _periodo(cfg)
    since = request.args.get('since') or padrao_since
    until = min(request.args.get('until') or padrao_until, hoje)

    from modules.meta_cache import get_or_fetch, invalidate
    if request.args.get('refresh') == '1':
        invalidate(f'perpetuo:{slug}')

    from app import obter_token
    token = obter_token()   # resolvido aqui: a sessão não existe nas threads
    if not token:
        return jsonify({'success': False,
                        'error': 'Sistema não autenticado na Meta.'}), 502

    avisos = []
    try:
        from modules.dash import fetch_meta_ads_by_ad
        todas = fetch_meta_ads_by_ad(_acct(cfg), token, cfg['conversion_event'],
                                     since=since, until=until)
    except Exception as e:
        logger.error(f'[perpetuo:{slug}] insights falharam: {e}')
        return jsonify({'success': False, 'error': f'Meta Ads: {e}'}), 502

    rows = _do_produto(todas, cfg)

    try:
        diario = get_or_fetch((f'perpetuo:{slug}', 'diario', since, until),
                              CACHE_TTL,
                              lambda: _fetch_diario(cfg, since, until, token))
    except Exception as e:
        diario = []
        avisos.append(f'Série diária indisponível: {e}')
        logger.warning(f'[perpetuo:{slug}] série diária falhou: {e}')

    alcance = {}
    try:
        alcance = get_or_fetch((f'perpetuo:{slug}', 'alcance', since, until),
                               CACHE_TTL,
                               lambda: _fetch_alcance(cfg, since, until, token))
    except Exception as e:
        avisos.append(f'Alcance indisponível: {e}')
        logger.warning(f'[perpetuo:{slug}] alcance falhou: {e}')

    from modules.dash import campanhas_de

    campanhas = campanhas_de(rows)
    for c in campanhas:
        if cfg.get('ticket_comissao'):
            c['comissao'] = round(c['conversions'] * cfg['ticket_comissao'], 2)
            c['roas'] = (round(c['comissao'] / c['spend'], 2)
                         if c['spend'] else None)

    totais = _totais(rows, diario, cfg)
    funil = _funil_com_custo(rows, cfg, alcance.get('alcance'))

    if alcance and not alcance.get('exato'):
        avisos.append(
            f'O alcance soma {alcance.get("campanhas")} campanhas — quem foi '
            'atingido por mais de uma conta duas vezes, então o número é um '
            'teto e a frequência, um piso.')
    if totais['compras'] and not totais['receita_pixel']:
        avisos.append('O Pixel registrou compra sem valor no evento. Não afeta '
                      'a receita desta tela, que vem da comissão por venda, mas '
                      'impede a conferência contra o que o comprador pagou.')
    if not rows:
        avisos.append('Nenhuma campanha com <b>PROTEICO</b> no nome entregou '
                      'no período.')

    ticket = cfg.get('ticket_comissao')

    # Uma linha por CRIATIVO, não por veiculação: o mesmo anúncio roda em
    # vários conjuntos e os insights vêm por ad_id, o que partia o gasto dele.
    por_criativo = {}
    for r in rows:
        c = por_criativo.setdefault(r['ad_name'] or '(sem nome)', {
            'ad': r['ad_name'] or '(sem nome)', 'ad_id': r['ad_id'],
            'custo': 0.0, 'impressoes': 0, 'cliques': 0, 'lpv': 0,
            'checkout': 0, 'compras': 0, 'receita': 0.0})
        c['custo'] += r['spend']
        c['impressoes'] += r['impressions']
        c['cliques'] += r['clicks']
        c['lpv'] += r['funil']['lpv']
        c['checkout'] += r['funil']['checkout']
        c['compras'] += r['conversions']
        c['receita'] += r['revenue_real']
    criativos = []
    for c in por_criativo.values():
        c['custo'] = round(c['custo'], 2)
        c['receita'] = round(c['receita'], 2)
        # CPM do total do criativo, nunca a média dos CPMs das linhas.
        c['cpm'] = round(c['custo'] / c['impressoes'] * 1000, 2) if c['impressoes'] else None
        c['ctr'] = round(c['cliques'] / c['impressoes'] * 100, 2) if c['impressoes'] else None
        c['cpa'] = round(c['custo'] / c['compras'], 2) if c['compras'] else None
        # Receita do criativo pela comissão, igual ao topo da tela. Usar o
        # action_value aqui faria o ROAS do criativo não bater com o geral.
        c['comissao'] = round(c['compras'] * ticket, 2) if ticket else c['receita']
        c['roas'] = (round(c['comissao'] / c['custo'], 2)
                     if c['custo'] and c['comissao'] else None)
        criativos.append(c)
    criativos.sort(key=lambda x: x['custo'], reverse=True)

    return jsonify({
        'success': True,
        'config': {'nome': cfg['nome'], 'expert': cfg['expert'],
                   'imposto': META_TAX_RATE,
                   'evento': cfg['conversion_event'],
                   'ticket_comissao': cfg.get('ticket_comissao')},
        'periodo': {'since': since, 'until': until},
        'totais': totais,
        'funil': funil,
        'alcance': alcance,
        'diario': diario,
        'campanhas': campanhas,
        'criativos': criativos,
        'avisos': avisos,
        'gerado_em': datetime.now().isoformat(),
    })
