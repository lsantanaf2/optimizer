"""
Dashboard de e-commerce com loja física — uma conta, dois negócios.

A mesma conta de anúncios paga duas coisas que não se comparam:
  • E-COMMERCE — campanha de venda no site: o funil vai da impressão até a
    compra do Pixel (produto visto → carrinho → checkout → compra).
  • LOJA FÍSICA — campanha que leva para o WhatsApp da loja: o funil para na
    conversa, porque a venda acontece no balcão e a Meta não enxerga.

A separação é pelo NOME da campanha (padrões em `segmentos.loja.padroes`);
o que não casa com a loja é e-commerce. Cada aba usa só as próprias
campanhas, dos dois lados (gasto e resultado).

Orçamento: o valor combinado já INCLUI o imposto da Meta (12,15%), então é
comparado com o gasto com imposto — o mesmo número que a tela mostra como
investimento. A verba que de fato vai para o leilão aparece ao lado.

Rotas:
  GET /dash/ecommerce/<slug>            — página (exige login ou ?t=)
  GET /api/dash/ecommerce/<slug>/data   — JSON (?since=&until=&refresh=1)
"""

import calendar
import json
import logging
from datetime import date, datetime, timedelta

from flask import Blueprint, jsonify, render_template, request

from modules.meta_client import (
    GRAPH_BASE, META_TAX_RATE, apply_meta_tax, strip_meta_tax, verba_por_dia)

logger = logging.getLogger(__name__)

ecommerce_bp = Blueprint('ecommerce_dash', __name__)

CACHE_TTL = 600  # 10 min


# ── Clientes ─────────────────────────────────────────────────────────────────
ECOMMERCES = {
    'mimos': {
        'nome': 'MIMOS',
        # Mesmo cliente da dash da conta Mimos Fast Beauty: /dash junta os dois
        # numa linha só (Lucas, 23/12/2026).
        'cliente': 'Mimos Fast Beauty',
        'ad_account_id': '367980600220693',
        'segmentos': {
            'ecommerce': {
                'label': 'E-commerce',
                # Mensal, com imposto da Meta incluído (combinado em 10/12/2026).
                'orcamento_mensal': 2000.0,
                # Mês com verba extra: vale só nele; no seguinte volta ao normal.
                # Dez/2026: +R$ 500 liberados em 24/12 (Lucas).
                'orcamento_por_mes': {'2026-12': 2500.0},
            },
            'loja': {
                'label': 'Loja física',
                'orcamento_mensal': 1000.0,
                'orcamento_por_mes': {'2026-12': 1500.0},
                # Conferido nas campanhas da conta em 10/12/2026:
                # [MIMOSLOJA] [ENGAJAMENTO] [F] [WHATSAPP] e o histórico
                # m_conversao_mensagem_santos / [LF WPP] / [TRÁFEGO] [WPP].
                'padroes': ['LOJA', 'WHATSAPP', 'WPP', 'MENSAGEM'],
            },
        },
    },
}


# Referências de mercado para loja virtual — calculadora "OKR Hey Commerce"
# (mentoria com base de ~300 e-commerces, recebida em 10/12/2026). Cada etapa
# na base que a planilha usa: carrinho e compra NÃO são sobre a etapa
# imediatamente anterior (carrinho é sobre clique; compra, sobre visita).
REFERENCIAS = {
    'ctr': 1.0,                # cliques ÷ impressões
    'connect_rate': 80.0,      # visitas ÷ cliques
    'carrinho_clique': 4.0,    # carrinhos ÷ cliques
    'checkout_carrinho': 38.0, # checkouts ÷ carrinhos
    'conv_visita': 1.0,        # compras ÷ visitas
}


# ── Eventos ──────────────────────────────────────────────────────────────────
# Cada etapa tenta os action_types em ordem e para no primeiro que existir:
# omni_* já soma site + app + loja do Facebook, e somar o omni com o
# offsite_conversion contaria a mesma conversão duas vezes.
EVENTOS = {
    'lpv':      ('landing_page_view', 'omni_landing_page_view'),
    'produto':  ('omni_view_content', 'offsite_conversion.fb_pixel_view_content',
                 'view_content'),
    'carrinho': ('omni_add_to_cart', 'offsite_conversion.fb_pixel_add_to_cart',
                 'add_to_cart'),
    'checkout': ('omni_initiated_checkout',
                 'offsite_conversion.fb_pixel_initiate_checkout',
                 'initiate_checkout'),
    'compra':   ('omni_purchase', 'offsite_conversion.fb_pixel_purchase',
                 'purchase'),
    'conversas': ('onsite_conversion.messaging_conversation_started_7d',),
    'respostas': ('onsite_conversion.messaging_first_reply',),
    'conversa_2': ('onsite_conversion.messaging_user_depth_2_message_send',),
    'conversa_3': ('onsite_conversion.messaging_user_depth_3_message_send',),
}
CHAVES = tuple(EVENTOS)


def _cfg(slug):
    return ECOMMERCES.get((slug or '').lower())


def _acct(cfg):
    a = cfg['ad_account_id']
    return a if a.startswith('act_') else f'act_{a}'


def _segmento_de(nome_campanha, cfg):
    nome = (nome_campanha or '').upper()
    padroes = cfg['segmentos']['loja'].get('padroes') or []
    return 'loja' if any(p.upper() in nome for p in padroes) else 'ecommerce'


def _num(acoes, tipo):
    return sum(float(a.get('value', 0) or 0) for a in (acoes or [])
               if a.get('action_type') == tipo)


def _primeiro(acoes, candidatos):
    for c in candidatos:
        v = _num(acoes, c)
        if v:
            return v
    return 0.0


def _receita(valores):
    for c in EVENTOS['compra']:
        v = _num(valores, c)
        if v:
            return v
    return 0.0


def _vv(campo):
    """Marco de vídeo: a Meta devolve como lista de actions 'video_view'."""
    return int(sum(float(a.get('value', 0) or 0) for a in (campo or [])
                   if a.get('action_type') == 'video_view'))


def _div(a, b, fator=1, casas=2):
    return round(a / b * fator, casas) if b else None


# ── Busca na Meta ────────────────────────────────────────────────────────────

def _fetch_por_anuncio(cfg, since, until, token):
    """Insights do período por anúncio, com todos os eventos do funil."""
    from modules.meta_client import meta_get_insights_rows
    params = {
        'access_token': token, 'level': 'ad', 'limit': 500,
        'fields': ('ad_id,ad_name,adset_name,campaign_id,campaign_name,spend,'
                   'impressions,reach,inline_link_clicks,'
                   'video_continuous_2_sec_watched_actions,'
                   'video_thruplay_watched_actions,actions,action_values'),
        'time_range': json.dumps({'since': since, 'until': until},
                                 separators=(',', ':')),
    }
    por_ad = {}
    for r in meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                                    params, timeout=60):
        ad_id = r.get('ad_id')
        if not ad_id:
            continue
        acoes = r.get('actions') or []
        e = por_ad.setdefault(ad_id, {
            'ad_id': ad_id, 'ad': r.get('ad_name') or '(sem nome)',
            'conjunto': r.get('adset_name') or '',
            'campanha': r.get('campaign_name') or '',
            'segmento': _segmento_de(r.get('campaign_name'), cfg),
            'custo': 0.0, 'impressoes': 0, 'cliques': 0,
            'video_2s': 0, 'thruplay': 0, 'receita': 0.0,
            **{k: 0.0 for k in CHAVES}})
        e['custo'] += apply_meta_tax(r.get('spend', 0))
        e['impressoes'] += int(r.get('impressions', 0) or 0)
        e['cliques'] += int(r.get('inline_link_clicks', 0) or 0)
        e['video_2s'] += _vv(r.get('video_continuous_2_sec_watched_actions'))
        e['thruplay'] += _vv(r.get('video_thruplay_watched_actions'))
        e['receita'] += _receita(r.get('action_values') or [])
        for k, cand in EVENTOS.items():
            e[k] += _primeiro(acoes, cand)
    return list(por_ad.values())


def _fetch_diario(cfg, since, until, token):
    """Série diária por segmento (nível de campanha, um dia por linha)."""
    from modules.meta_client import meta_get_insights_rows
    params = {
        'access_token': token, 'level': 'campaign', 'limit': 500,
        'time_increment': 1,
        'fields': 'campaign_name,spend,impressions,inline_link_clicks,actions,action_values',
        'time_range': json.dumps({'since': since, 'until': until},
                                 separators=(',', ':')),
    }
    dias = {}
    for r in meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                                    params, timeout=60):
        d = r.get('date_start')
        if not d:
            continue
        seg = _segmento_de(r.get('campaign_name'), cfg)
        acoes = r.get('actions') or []
        e = dias.setdefault(seg, {}).setdefault(d, {
            'custo': 0.0, 'impressoes': 0, 'cliques': 0, 'carrinho': 0.0,
            'compra': 0.0, 'receita': 0.0, 'conversas': 0.0})
        e['custo'] += apply_meta_tax(r.get('spend', 0))
        e['impressoes'] += int(r.get('impressions', 0) or 0)
        e['cliques'] += int(r.get('inline_link_clicks', 0) or 0)
        e['carrinho'] += _primeiro(acoes, EVENTOS['carrinho'])
        e['compra'] += _primeiro(acoes, EVENTOS['compra'])
        e['conversas'] += _primeiro(acoes, EVENTOS['conversas'])
        e['receita'] += _receita(r.get('action_values') or [])
    saida = {}
    for seg, por_dia in dias.items():
        linhas = []
        for d, v in sorted(por_dia.items()):
            linhas.append({'data': d, **{k: (round(x, 2) if isinstance(x, float) else x)
                                         for k, x in v.items()}})
        saida[seg] = linhas
    return saida


def _fetch_gasto_mes(cfg, token, hoje):
    """Mês corrente por segmento: gasto com imposto, e o resultado (compras,
    receita e conversas do Pixel) — base do ritmo e das projeções. Vem dia a
    dia para separar o gasto de hoje, que entra na conta da verba diária."""
    from modules.meta_client import meta_get_insights_rows
    inicio = hoje.replace(day=1).isoformat()
    params = {
        'access_token': token, 'level': 'campaign', 'limit': 500,
        'fields': 'campaign_name,spend,actions,action_values',
        'time_increment': 1,
        'time_range': json.dumps({'since': inicio, 'until': hoje.isoformat()},
                                 separators=(',', ':')),
    }
    mes = {k: {'gasto': 0.0, 'gasto_hoje': 0.0, 'receita': 0.0, 'compras': 0.0, 'conversas': 0.0,
               'conversa_3': 0.0}
           for k in ('ecommerce', 'loja')}
    for r in meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                                    params, timeout=60):
        e = mes[_segmento_de(r.get('campaign_name'), cfg)]
        acoes = r.get('actions') or []
        gasto = apply_meta_tax(r.get('spend', 0))
        e['gasto'] += gasto
        if r.get('date_start') == hoje.isoformat():
            e['gasto_hoje'] += gasto
        e['receita'] += _receita(r.get('action_values') or [])
        e['compras'] += _primeiro(acoes, EVENTOS['compra'])
        e['conversas'] += _primeiro(acoes, EVENTOS['conversas'])
        e['conversa_3'] += _primeiro(acoes, EVENTOS['conversa_3'])
    return {k: {kk: round(vv, 2) for kk, vv in v.items()} for k, v in mes.items()}


def _fetch_alcance(cfg, since, until, token):
    """Alcance por segmento. Somado entre campanhas é um teto (quem viu duas
    campanhas conta duas vezes) — a tela avisa quando é o caso."""
    from modules.meta_client import meta_get_insights_rows
    params = {
        'access_token': token, 'level': 'campaign', 'limit': 500,
        'fields': 'campaign_name,reach',
        'time_range': json.dumps({'since': since, 'until': until},
                                 separators=(',', ':')),
    }
    out = {'ecommerce': {'alcance': 0, 'campanhas': 0},
           'loja': {'alcance': 0, 'campanhas': 0}}
    for r in meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights',
                                    params, timeout=60):
        seg = out[_segmento_de(r.get('campaign_name'), cfg)]
        alc = int(r.get('reach', 0) or 0)
        if alc:
            seg['alcance'] += alc
            seg['campanhas'] += 1
    for v in out.values():
        v['exato'] = v['campanhas'] <= 1
    return out


def _fetch_miniaturas(cfg, ad_ids, token):
    """Miniatura e link do post dos anúncios da tela."""
    from modules.meta_client import meta_get
    if not ad_ids:
        return {}
    ad_ids = list(dict.fromkeys(ad_ids))
    if len(ad_ids) > 50:     # ?ids= aceita até 50 por chamada
        out = {}
        for i in range(0, len(ad_ids), 50):
            out.update(_fetch_miniaturas(cfg, ad_ids[i:i + 50], token))
        return out
    d = meta_get(f'{GRAPH_BASE}/', {
        'access_token': token, 'ids': ','.join(ad_ids),
        # thumbnail_url padrão vem em 64x64 e fica borrado no card: pede a
        # miniatura grande e prefere o image_url (arquivo original) quando há.
        'fields': ('account_id,effective_status,preview_shareable_link,'
                   'creative.thumbnail_width(720).thumbnail_height(720)'
                   '{id,effective_object_story_id,effective_instagram_media_id,'
                   'thumbnail_url,image_url,instagram_permalink_url,'
                   'object_story_spec{video_data{image_url},link_data{picture}}}'),
    }, timeout=60, account=_acct(cfg))
    conta = cfg['ad_account_id'].replace('act_', '')
    out = {}
    for ad_id, a in (d or {}).items():
        if not isinstance(a, dict):
            continue
        # O token da agência enxerga todas as contas: só devolve miniatura de
        # anúncio desta conta.
        if str(a.get('account_id', '')).replace('act_', '') != conta:
            continue
        cr = a.get('creative') or {}
        spec = cr.get('object_story_spec') or {}
        out[ad_id] = {'thumb': (cr.get('image_url')
                                or (spec.get('video_data') or {}).get('image_url')
                                or (spec.get('link_data') or {}).get('picture')
                                or cr.get('thumbnail_url')),
                      # Post no Instagram; sem ele (catálogo, dinâmico), a
                      # prévia pública do anúncio.
                      'link': (cr.get('instagram_permalink_url')
                               or a.get('preview_shareable_link')),
                      'ativo': a.get('effective_status') == 'ACTIVE',
                      # Identidade do criativo: o mesmo post sobe em vários
                      # anúncios, com nomes diferentes (ex.: "DEZ26 FINAL DE
                      # ANO 03" e "POST - Que comece a temporada" são um post só).
                      'chave': (cr.get('effective_instagram_media_id')
                                or cr.get('instagram_permalink_url')
                                or cr.get('effective_object_story_id')
                                or cr.get('id'))}
    return out


# ── Montagem ─────────────────────────────────────────────────────────────────

def _soma(rows):
    t = {'custo': 0.0, 'impressoes': 0, 'cliques': 0, 'video_2s': 0,
         'thruplay': 0, 'receita': 0.0, **{k: 0.0 for k in CHAVES}}
    for r in rows:
        for k in t:
            t[k] += r[k]
    return t


def _metricas(t):
    """Taxas e custos sobre um total — vale para segmento, campanha e criativo."""
    c = t['custo']
    m = {
        'cpm': _div(c, t['impressoes'], 1000),
        'cpc': _div(c, t['cliques']),
        'ctr': _div(t['cliques'], t['impressoes'], 100),
        'connect_rate': _div(t['lpv'], t['cliques'], 100),
        'hook_rate': _div(t['video_2s'], t['impressoes'], 100),
        'hold_rate': _div(t['thruplay'], t['video_2s'], 100),
        # E-commerce
        'cpa': _div(c, t['compra']),
        'roas': _div(t['receita'], c),
        'ticket': _div(t['receita'], t['compra']),
        'custo_carrinho': _div(c, t['carrinho']),
        'custo_checkout': _div(c, t['checkout']),
        'conv_visita': _div(t['compra'], t['lpv'], 100),
        # Taxas no formato da calculadora da mentoria (ver REFERENCIAS).
        'carrinho_clique': _div(t['carrinho'], t['cliques'], 100),
        'checkout_carrinho': _div(t['checkout'], t['carrinho'], 100),
        'compra_checkout': _div(t['compra'], t['checkout'], 100),
        'abandono_carrinho':(round(100 - t['checkout'] / t['carrinho'] * 100, 2)
                              if t['carrinho'] else None),
        'abandono_checkout': (round(100 - t['compra'] / t['checkout'] * 100, 2)
                              if t['checkout'] else None),
        # Loja
        'custo_conversa': _div(c, t['conversas']),
        # Conversa com 3+ mensagens da pessoa: o sinal de interesse real.
        'custo_conversa_3': _div(c, t['conversa_3']),
        'conversa_clique': _div(t['conversas'], t['cliques'], 100),
        'taxa_resposta': _div(t['respostas'], t['conversas'], 100),
        'taxa_engajada': _div(t['conversa_3'], t['conversas'], 100),
    }
    return m


def _limpo(t):
    return {k: (round(v, 2) if isinstance(v, float) else v) for k, v in t.items()}


def _funil(t, segmento, alcance=None):
    """Etapas com valor, taxa de passagem e custo unitário."""
    c = t['custo']

    def etapa(key, label, valor, anterior, taxa_label, custo_label, fator=1):
        return {'key': key, 'label': label, 'valor': round(valor),
                'taxa': _div(valor, anterior, 100) if anterior is not None else None,
                'taxa_label': taxa_label, 'custo_label': custo_label,
                'custo': _div(c, valor, fator)}

    if segmento == 'loja':
        etapas = [
            etapa('impressoes', 'Impressões', t['impressoes'], None, None, 'CPM', 1000),
            etapa('cliques', 'Cliques', t['cliques'], t['impressoes'], 'CTR', 'por clique'),
            etapa('conversas', 'Conversas iniciadas', t['conversas'], t['cliques'],
                  'conversa por clique', 'por conversa'),
            etapa('conversa_3', 'Conversas com 3+ mensagens', t['conversa_3'],
                  t['conversas'], 'engajaram', 'por conversa engajada'),
        ]
    else:
        etapas = [
            etapa('impressoes', 'Impressões', t['impressoes'], None, None, 'CPM', 1000),
            etapa('cliques', 'Cliques no link', t['cliques'], t['impressoes'], 'CTR', 'por clique'),
            etapa('lpv', 'Visitas ao site', t['lpv'], t['cliques'], 'Connect Rate', 'por visita'),
            # Uma visita vê vários produtos: aqui a taxa passa de 100% com
            # frequência e é lida como "produtos vistos por visita".
            {**etapa('produto', 'Produtos vistos', t['produto'], t['lpv'],
                     'produtos por visita', 'por visualização'),
             'taxa': _div(t['produto'], t['lpv']), 'formato': 'razao'},
            etapa('carrinho', 'Adicionou ao carrinho', t['carrinho'], t['produto'],
                  'carrinho por produto visto', 'por carrinho'),
            etapa('checkout', 'Iniciou o checkout', t['checkout'], t['carrinho'],
                  'checkout por carrinho', 'por checkout'),
            etapa('compra', 'Comprou', t['compra'], t['checkout'],
                  'compra por checkout', 'por compra'),
        ]
    freq = _div(t['impressoes'], alcance) if alcance else None
    return {'etapas': etapas, 'alcance': alcance, 'frequencia': freq}


def _consolidar_criativos(rows, mini):
    """Marca em cada linha o criativo a que ela pertence (`r['criativo']`).

    Dois anúncios são o mesmo criativo se têm o MESMO NOME ou o MESMO POST.
    Só o post não basta: duplicar um anúncio em outro conjunto cria um post
    novo no Instagram ("AD CARROSSEL" virava 5 cards). Só o nome também não:
    o mesmo post sobe com nomes diferentes ("DEZ26 FINAL DE ANO 03" e
    "POST - Que comece a temporada"). União dos dois critérios.
    """
    pai = {}

    def raiz(x):
        pai.setdefault(x, x)
        while pai[x] != x:
            pai[x] = pai[pai[x]]
            x = pai[x]
        return x

    for r in rows:
        nome = f'nome:{r["ad"]}'
        raiz(nome)
        chave = (mini.get(r['ad_id']) or {}).get('chave')
        if chave:
            pai[raiz(f'post:{chave}')] = raiz(nome)
    for r in rows:
        r['criativo'] = raiz(f'nome:{r["ad"]}')


def _agrupar(rows, chave):
    grupos = {}
    for r in rows:
        grupos.setdefault(r[chave], []).append(r)
    saida = []
    for nome, linhas in grupos.items():
        t = _soma(linhas)
        if not t['custo'] and not t['impressoes']:
            continue
        principal = max(linhas, key=lambda x: x['custo'])
        nomes = sorted({l.get('ad') or '' for l in linhas} - {''},
                       key=lambda n: -sum(l['custo'] for l in linhas if l.get('ad') == n))
        item = {**_limpo(t), **_metricas(t), 'ad_id': principal['ad_id'],
                'nome': principal['ad'] if chave == 'criativo' else nome,
                'tambem': nomes[1:] if chave == 'criativo' else [],
                'anuncios': len({l['ad_id'] for l in linhas})}
        saida.append(item)
    saida.sort(key=lambda x: x['custo'], reverse=True)
    return saida


def _orcamento_do_mes(scfg, hoje):
    """Orçamento do mês de `hoje`: o do mês em `orcamento_por_mes`, se houver
    (verba extra combinada só para aquele mês), senão o mensal de sempre."""
    return scfg.get('orcamento_por_mes', {}).get(hoje.strftime('%Y-%m'),
                                                scfg['orcamento_mensal'])


def _ritmo(orcamento, mes, hoje):
    gasto_mes = mes['gasto']
    dias_mes = calendar.monthrange(hoje.year, hoje.month)[1]
    decorridos = hoje.day
    restantes = dias_mes - decorridos + 1     # hoje ainda pode gastar
    ideal = orcamento * decorridos / dias_mes
    projecao = gasto_mes / decorridos * dias_mes if decorridos else 0
    por_dia = verba_por_dia(orcamento, gasto_mes, mes['gasto_hoje'], restantes)
    return {
        'orcamento': orcamento,
        'gasto_mes': gasto_mes,
        'pct': _div(gasto_mes, orcamento, 100, 1),
        'ideal_ate_hoje': round(ideal, 2),
        'desvio': round(gasto_mes - ideal, 2),
        'projecao': round(projecao, 2),
        'saldo': round(orcamento - gasto_mes, 2),
        'gasto_hoje': mes['gasto_hoje'],
        'diario_restante': round(por_dia, 2),
        'diario_restante_meta': round(strip_meta_tax(por_dia), 2),
        'dias_mes': dias_mes, 'dia': decorridos,
        'mes': hoje.strftime('%m/%Y'),
        # Resultado no mesmo ritmo até o fim do mês: o acumulado do mês ÷ dias
        # decorridos × dias do mês — a mesma conta da projeção do gasto.
        'receita_mes': mes['receita'],
        'compras_mes': mes['compras'],
        'conversas_mes': mes['conversas'],
        'projecao_receita': round(mes['receita'] / decorridos * dias_mes, 2),
        'projecao_compras': round(mes['compras'] / decorridos * dias_mes, 1),
        'projecao_conversas': round(mes['conversas'] / decorridos * dias_mes, 1),
        'conversa_3_mes': mes['conversa_3'],
        'projecao_conversa_3': round(mes['conversa_3'] / decorridos * dias_mes, 1),
        'roas_mes': _div(mes['receita'], gasto_mes),
    }


def _periodo_anterior(since, until):
    s = datetime.strptime(since, '%Y-%m-%d').date()
    u = datetime.strptime(until, '%Y-%m-%d').date()
    dur = (u - s).days + 1
    pu = s - timedelta(days=1)
    return (pu - timedelta(days=dur - 1)).isoformat(), pu.isoformat()


# ── Rotas ────────────────────────────────────────────────────────────────────

@ecommerce_bp.before_request
def _exigir_link():
    """Login ou ?t= do cliente — o repositório é público e o slug é chutável."""
    from modules.dash_links import acesso_por_link
    slug = (request.view_args or {}).get('slug', '')
    if acesso_por_link(f'ecommerce:{slug}'):
        return None
    if request.path.startswith('/api/'):
        return jsonify({'success': False, 'error': 'Link inválido ou expirado.'}), 403
    return render_template('dash_error.html',
                           message='Link inválido ou expirado. Peça um novo link.',
                           code='DSH-403'), 403


@ecommerce_bp.route('/dash/ecommerce/<slug>')
def ecommerce_page(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'ecommerce-page:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return render_template('dash_error.html', message='Cliente não encontrado.',
                               code='DSH-404'), 404
    return render_template('dash_ecommerce.html', slug=slug, nome=cfg['nome'])


@ecommerce_bp.route('/api/dash/ecommerce/<slug>/data')
def ecommerce_data(slug):
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'ecommerce-api:{slug}')

    cfg = _cfg(slug)
    if not cfg:
        return jsonify({'success': False, 'error': 'Cliente não encontrado'}), 404

    from modules.meta_client import _hoje_br, periodo_invalido
    hoje = _hoje_br()
    # Padrão: do dia 1 do mês até hoje — o orçamento é mensal, e a tela abre
    # no mesmo recorte do ritmo de gasto.
    since = request.args.get('since') or hoje.replace(day=1).isoformat()
    until = min(request.args.get('until') or hoje.isoformat(), hoje.isoformat())
    erro = periodo_invalido(since, until)
    if erro:
        return jsonify({'success': False, 'error': erro}), 400

    from modules.meta_cache import get_or_fetch, invalidate
    if request.args.get('refresh') == '1' and _atualizar_liberado():
        invalidate(f'ecommerce:{slug}')

    from app import obter_token
    token = obter_token(cfg['ad_account_id'])
    if not token:
        return jsonify({'success': False,
                        'error': 'Sistema não autenticado na Meta.'}), 502

    def cache(nome, a, b, fn):
        return get_or_fetch((f'ecommerce:{slug}', nome, a, b), CACHE_TTL, fn)

    avisos = []
    try:
        rows = cache('ads', since, until,
                     lambda: _fetch_por_anuncio(cfg, since, until, token))
    except Exception as e:
        logger.error(f'[ecommerce:{slug}] insights falharam: {e}')
        return jsonify({'success': False, 'error': f'Meta Ads: {e}'}), 502

    ps, pu = _periodo_anterior(since, until)
    try:
        anteriores = cache('ads', ps, pu,
                           lambda: _fetch_por_anuncio(cfg, ps, pu, token))
    except Exception as e:
        anteriores = None
        logger.warning(f'[ecommerce:{slug}] período anterior falhou: {e}')

    try:
        diario = cache('diario', since, until,
                       lambda: _fetch_diario(cfg, since, until, token))
    except Exception as e:
        diario = {}
        avisos.append(f'Série diária indisponível: {e}')

    try:
        alcance = cache('alcance', since, until,
                        lambda: _fetch_alcance(cfg, since, until, token))
    except Exception as e:
        alcance = {}
        avisos.append(f'Alcance indisponível: {e}')

    try:
        gasto_mes = cache('mes-resultado-3', hoje.isoformat(), '',
                          lambda: _fetch_gasto_mes(cfg, token, hoje))
    except Exception as e:
        gasto_mes = None
        avisos.append(f'Gasto do mês indisponível: {e}')

    # Identidade e miniatura de todos os anúncios ANTES de agrupar: é ela que
    # junta o mesmo criativo rodando com nomes diferentes.
    ids = sorted({r['ad_id'] for r in rows if r['custo'] or r['impressoes']})
    try:
        mini = cache('mini', since, until,
                     lambda: _fetch_miniaturas(cfg, ids, token))
    except Exception as e:
        mini = {}
        logger.warning(f'[ecommerce:{slug}] miniaturas falharam: {e}')
    _consolidar_criativos(rows, mini)

    segmentos = {}
    for seg, scfg in cfg['segmentos'].items():
        linhas = [r for r in rows if r['segmento'] == seg]
        t = _soma(linhas)
        alc = (alcance.get(seg) or {})
        ant = None
        if anteriores is not None:
            ta = _soma([r for r in anteriores if r['segmento'] == seg])
            ant = {**_limpo(ta), **_metricas(ta)}
        criativos = _agrupar(linhas, 'criativo')
        for c in criativos:
            c.update({k: v for k, v in (mini.get(c['ad_id']) or {}).items()
                      if k != 'chave'})
        segmentos[seg] = {
            'label': scfg['label'],
            'totais': {**_limpo(t), **_metricas(t),
                       'alcance': alc.get('alcance'),
                       'alcance_exato': alc.get('exato', True),
                       'frequencia': _div(t['impressoes'], alc.get('alcance'))},
            'anterior': ant,
            'funil': _funil(t, seg, alc.get('alcance')),
            'campanhas': _agrupar(linhas, 'campanha'),
            'criativos': criativos,
            'diario': diario.get(seg, []),
            'ritmo': (_ritmo(_orcamento_do_mes(scfg, hoje), gasto_mes[seg], hoje)
                      if gasto_mes is not None else None),
        }
        if alc and not alc.get('exato'):
            avisos.append(
                f'{scfg["label"]}: o alcance soma {alc["campanhas"]} campanhas — '
                'quem viu mais de uma conta duas vezes, então é um teto e a '
                'frequência, um piso.')

    return jsonify({
        'success': True,
        'config': {'nome': cfg['nome'], 'imposto': META_TAX_RATE,
                   'referencias': REFERENCIAS,
                   'padroes_loja': cfg['segmentos']['loja'].get('padroes')},
        'periodo': {'since': since, 'until': until,
                    'anterior': {'since': ps, 'until': pu}},
        'segmentos': segmentos,
        'avisos': avisos,
        'gerado_em': datetime.now().isoformat(),
    })


def _atualizar_liberado():
    """"Atualizar" do link público apaga o cache: no máximo 1x a cada 5 min."""
    from modules.meta_guard import allow_refresh
    return allow_refresh(f'{request.endpoint}:{sorted((request.view_args or {}).items())}')
