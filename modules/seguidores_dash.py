"""
Dash de distribuição de conteúdo — funil C1 → C2 → C3 e ganho de seguidores.

Substitui o relatório que era montado à mão (gerenciador + Social Blade):
valor gasto com imposto, seguidores novos do perfil, custo por seguidor,
alcance, melhores posts ativos e os vídeos de C2 e C3.

Etapas, pelo nome da campanha:
  C1 — posts turbinados ("Post do Instagram: ...", "DIST: Post do Instagram: ...")
  C2 — campanha com [C2] no nome
  C3 — campanha com [C3] no nome

Dois números de seguidores, que NÃO são a mesma coisa:
  * do perfil  — crescimento líquido do perfil no dia (entrou menos saiu, todas
    as origens). É o do relatório. Vem da tabela ig_seguidores_dia: histórico
    importado da planilha e, daí em diante, a diferença entre o total de um dia
    e o do anterior, gravado sozinho perto da meia-noite.
  * via anúncio — o que a Meta atribui a cada anúncio (campo
    instagram_profile_follow dos insights; NÃO vem dentro de `actions`, o que
    deixou a primeira versão desta tela zerada). É o que permite comparar posts.

Peso na API (docs/auditoria-meta-api-2026-12-05.md): abertura com cache vazio
faz ~9 chamadas; dias fechados ficam 6 h em cache, o dia de hoje 10 min. Período
limitado a 92 dias. Não há ?refresh= público.

Rotas:
  GET /dash/seguidores/<slug>            — página (login ou ?t=)
  GET /api/dash/seguidores/<slug>/data   — JSON (?since=&until=)
"""

import json
import logging
import threading
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from flask import Blueprint, jsonify, render_template, request

from modules.meta_client import GRAPH_BASE, META_TAX_RATE

logger = logging.getLogger(__name__)

seguidores_bp = Blueprint('seguidores_dash', __name__)

BR_TZ = ZoneInfo('America/Sao_Paulo')
MAX_DIAS = 92

# O ID do perfil fica fixo: a conta de anúncios tem 18 perfis de Instagram
# vinculados e o primeiro da lista NÃO é o do cliente.
CONTAS = {
    'sorveteiro': {
        'nome': 'Sorveteiro Raiz',
        'ad_account_id': '741348911043132',
        'ig_user_id': '17841459165826420',
        'ig_username': 'sorveteiroraiz',
        'etapas': {
            'c1': ['post do instagram:', 'publicação do instagram:'],
            'c2': ['[c2]'],
            'c3': ['[c3]'],
        },
        'cps_ideal': 1.00,            # custo por seguidor combinado com o cliente
        'gasto_minimo': 20.0,         # abaixo disso, pouco dado para julgar o post
        'tolerancia': 1.3,            # até 30% acima do ideal = observar
    },
}

# Histórico de "AUMENTO SEGUIDORES DIARIOS" da planilha de métricas (Social
# Blade, lançado à mão até 07/12/2026). Entra uma vez só no banco; o que já
# existir lá não é sobrescrito.
_HIST_INICIO = date(2026, 10, 1)
_HIST = {
    'sorveteiro': [
        271, 271, 258, 268, 378, 350, 302, 334, 378, 375, 369, 549, 560, 304,
        461, 473, 396, 412, 602, 418, 328, 333, 369, 264, 305, 365, 414, 274,
        323, 342, 240,                                               # outubro
        369, 385, 423, 278, 202, 333, 243, 136, 214, 144, 189, 180, 156, 146,
        172, 225, 186, 132, 114, 135, 168, 140, 202, 194, 169, 177, 101, 111,
        191, 217,                                                    # novembro
        369, 253, 380, 283, 650, 400, 214,                           # 01–07/12
    ],
}


# Saldo diário e total do perfil lidos no Social Blade em 14/12/2026 (ele só
# mostra 14 dias). (saldo do dia, total no fim do dia), a partir de 30/11.
# O Social Blade fotografa o perfil no começo do dia dele: a linha "13/12"
# (140.734) é o fim do dia 12 aqui — a API marcava 140.901 na noite de 13/12.
# Por isso a série entra um dia antes do rótulo dele.
_SB_INICIO = date(2026, 11, 29)
_SB = {
    'sorveteiro': [
        (217, 138727), (170, 138897), (168, 139065), (196, 139261), (170, 139431),
        (176, 139607), (95, 139702), (151, 139853), (152, 140005), (158, 140163),
        (139, 140302), (174, 140476), (134, 140610), (124, 140734),
    ],
}


# "Seguidores" por dia do Instagram no Meta Business Suite (Insights →
# Resultados), lido em 14/12/2026: quem começou a seguir, sem descontar quem
# saiu. É o número oficial de "entraram" e substitui o da planilha, que na
# prática era o saldo. O dia do painel é o do horário do Pacífico.
_BS_INICIO = date(2026, 9, 15)
_BS = {
    'sorveteiro': [
        203, 215, 185, 171, 167, 189, 196, 184, 247, 239, 229, 208, 276, 276,
        267, 299,                                                    # 15–30/09
        310, 305, 249, 404, 418, 369, 343, 398, 390, 387, 607, 536, 477, 534,
        496, 471, 444, 559, 556, 415, 435, 407, 320, 328, 416, 530, 392, 345,
        333, 322, 295,                                               # outubro
        369, 385, 287, 315, 331, 281, 306, 264, 184, 231, 217, 197, 186, 215,
        267, 215, 199, 160, 181, 222, 205, 263, 245, 210, 213, 179, 167, 217,
        278, 233,                                                    # novembro
        216, 210, 209, 215, 187, 231, 202, 202, 206, 232, 168, 165,  # 01–12/12
    ],
}


def _cfg(slug):
    return CONTAS.get((slug or '').lower())


def _acct(cfg):
    a = cfg['ad_account_id']
    return a if a.startswith('act_') else f'act_{a}'


def _hoje():
    return datetime.now(BR_TZ).date()


def _etapa(nome, cfg):
    n = (nome or '').lower()
    for etapa, padroes in cfg['etapas'].items():
        if any(p in n for p in padroes):
            return etapa
    return None


def _titulo(nome):
    n = nome or ''
    low = n.lower()
    for sep in ('post do instagram:', 'publicação do instagram:'):
        i = low.find(sep)
        if i >= 0:
            n = n[i + len(sep):]
            break
    return n.strip().strip('“”"').strip() or nome


def _int(v):
    try:
        return int(float(v or 0))
    except (TypeError, ValueError):
        return 0


def _acao(lista, *tipos):
    """Primeiro action_type da lista que existir (nunca soma dois)."""
    mapa = {}
    for a in lista or []:
        mapa[a.get('action_type')] = mapa.get(a.get('action_type'), 0) + _int(a.get('value'))
    for t in tipos:
        if t in mapa:
            return mapa[t]
    return 0


def _com_imposto(v):
    return round(v * (1 + META_TAX_RATE), 2)


def _div(a, b):
    return round(a / b, 2) if b else None


def _tr(since, until):
    return json.dumps({'since': since, 'until': until}, separators=(',', ':'))


def _so_campanhas(ids):
    return json.dumps([{'field': 'campaign.id', 'operator': 'IN', 'value': list(ids)}],
                      separators=(',', ':'))


# ── Histórico diário do perfil (banco) ───────────────────────────────────────

_esquema_ok = False
_esquema_lock = threading.Lock()


def _garantir_esquema():
    """Cria a tabela e importa o histórico da planilha. Uma vez por processo."""
    global _esquema_ok
    if _esquema_ok:
        return
    with _esquema_lock:
        if _esquema_ok:
            return
        from modules.database import execute, ligar_rls
        execute("""
            CREATE TABLE IF NOT EXISTS ig_seguidores_dia (
                slug          TEXT NOT NULL,
                dia           DATE NOT NULL,
                total         INTEGER,          -- seguidores do perfil no fim do dia
                novos         INTEGER,          -- crescimento líquido lançado à mão
                fonte         TEXT NOT NULL DEFAULT 'auto',
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (slug, dia)
            )""")
        ligar_rls(['ig_seguidores_dia'])   # server-only: RLS e zero policies
        for slug, valores in _HIST.items():
            linhas = [(slug, (_HIST_INICIO + timedelta(days=i)).isoformat(), v)
                      for i, v in enumerate(valores)]
            marcas = ','.join(['(%s,%s,%s,\'planilha\')'] * len(linhas))
            execute(f"INSERT INTO ig_seguidores_dia (slug, dia, novos, fonte) "
                    f"VALUES {marcas} ON CONFLICT (slug, dia) DO NOTHING",
                    [x for l in linhas for x in l])
        # Saldo (entrou menos saiu) separado de "novos" (quem entrou). Nada do
        # que já está gravado é sobrescrito.
        execute("ALTER TABLE ig_seguidores_dia ADD COLUMN IF NOT EXISTS saldo INTEGER")
        for slug, valores in _SB.items():
            linhas = [(slug, (_SB_INICIO + timedelta(days=i)).isoformat(), tot, sal)
                      for i, (sal, tot) in enumerate(valores)]
            marcas = ','.join(['(%s,%s,%s,%s,\'socialblade\')'] * len(linhas))
            execute(f"INSERT INTO ig_seguidores_dia AS t (slug, dia, total, saldo, fonte) "
                    f"VALUES {marcas} ON CONFLICT (slug, dia) DO UPDATE SET "
                    f"saldo = EXCLUDED.saldo, total = EXCLUDED.total",
                    [x for l in linhas for x in l])
            # 13/12 tinha recebido o saldo do rótulo errado; o total daquele dia
            # é o da API, então o saldo volta a sair da diferença entre totais.
            execute("UPDATE ig_seguidores_dia SET saldo = NULL "
                    "WHERE slug = %s AND dia = '2026-12-13' AND saldo = 124 "
                    "AND total <> 140734", (slug,))
        # O que veio da planilha fica guardado em coluna própria antes de o
        # número oficial do Business Suite ocupar "novos".
        execute("ALTER TABLE ig_seguidores_dia ADD COLUMN IF NOT EXISTS planilha INTEGER")
        execute("UPDATE ig_seguidores_dia SET planilha = novos "
                "WHERE fonte = 'planilha' AND planilha IS NULL AND novos IS NOT NULL")
        for slug, valores in _BS.items():
            linhas = [(slug, (_BS_INICIO + timedelta(days=i)).isoformat(), v)
                      for i, v in enumerate(valores)]
            marcas = ','.join(['(%s,%s,%s,\'business_suite\')'] * len(linhas))
            execute(f"INSERT INTO ig_seguidores_dia (slug, dia, novos, fonte) "
                    f"VALUES {marcas} ON CONFLICT (slug, dia) DO UPDATE SET "
                    f"novos = EXCLUDED.novos, fonte = EXCLUDED.fonte",
                    [x for l in linhas for x in l])
        _esquema_ok = True


def _gravar_total(slug, total):
    """Guarda o total de seguidores de hoje. O dia é o do banco, em Brasília."""
    if total is None:
        return
    from modules.database import execute
    execute("""
        INSERT INTO ig_seguidores_dia (slug, dia, total, fonte)
        VALUES (%s, (NOW() AT TIME ZONE 'America/Sao_Paulo')::date, %s, 'auto')
        ON CONFLICT (slug, dia) DO UPDATE
           SET total = EXCLUDED.total, atualizado_em = NOW()""", (slug, total))


def _ler_crescimento(slug, since, until):
    """[{dia, total, estimado}] — seguidores do perfil no fim de cada dia.

    Usa o total gravado. Onde ele falta, anda para trás a partir do dia seguinte
    descontando o aumento daquele dia (saldo ou, antes de 29/11, o aumento
    diário da planilha, que tem o mesmo dia de atraso do Social Blade) e marca
    o ponto como estimado.
    """
    from modules.database import fetch_all
    rows = fetch_all("""
        SELECT dia, total,
               COALESCE(saldo, LAG(planilha) OVER (ORDER BY dia DESC)) AS aumento
          FROM ig_seguidores_dia
         WHERE slug = %s AND dia BETWEEN %s::date AND %s::date + 2
         ORDER BY dia DESC""", (slug, since, until))
    saida, prox = [], None          # prox = (dia, total, aumento) do dia seguinte
    for r in rows:
        total, estimado = r['total'], False
        if (total is None and prox and prox[1] is not None and prox[2] is not None
                and prox[0] - r['dia'] == timedelta(days=1)):
            total, estimado = prox[1] - prox[2], True
        prox = (r['dia'], total, r['aumento'])
        d = r['dia'].isoformat()
        if total is not None and d <= until:
            saida.append({'dia': d, 'total': total, 'estimado': estimado})
    return saida[::-1]


def _ler_dias(slug, since, until):
    """{dia: {'entraram', 'saldo', 'parcial'}} do período; cada um pode faltar.

    entraram — quem começou a seguir no dia (coluna `novos`, do Business Suite).
    saldo    — entrou menos saiu: o valor gravado ou, sem ele, o total do dia
               menos o do dia anterior (só quando os dois existem).
    """
    from modules.database import fetch_all
    rows = fetch_all("""
        SELECT dia, total, novos, saldo,
               (dia = (NOW() AT TIME ZONE 'America/Sao_Paulo')::date) AS hoje
          FROM ig_seguidores_dia
         WHERE slug = %s AND dia BETWEEN %s::date - 1 AND %s::date
         ORDER BY dia""", (slug, since, until))
    por_dia = {r['dia'].isoformat(): r for r in rows}
    saida = {}
    for dia, r in por_dia.items():
        if dia < since:
            continue
        saldo, parcial = r['saldo'], False
        if saldo is None and r['total'] is not None:
            ontem = (datetime.strptime(dia, '%Y-%m-%d').date() - timedelta(days=1)).isoformat()
            ant = por_dia.get(ontem)
            if ant and ant['total'] is not None:
                saldo, parcial = r['total'] - ant['total'], bool(r['hoje'])
        if r['novos'] is not None or saldo is not None:
            saida[dia] = {'entraram': r['novos'], 'saldo': saldo, 'parcial': parcial}
    return saida


# Total do dia gravado sozinho perto da meia-noite, para o "novos do dia" não
# depender de alguém abrir a dash. Uma thread por worker; o upsert é idempotente.
_relogio_ok = False


def _fotografar_todos():
    from modules.meta_client import meta_get
    from modules.robo_meta import token_da_conta
    _garantir_esquema()
    for slug, cfg in CONTAS.items():
        try:
            token = token_da_conta(cfg['ad_account_id'])
            if not token:
                continue
            r = meta_get(f'{GRAPH_BASE}/{cfg["ig_user_id"]}',
                         {'fields': 'followers_count', 'access_token': token}, timeout=30)
            _gravar_total(slug, r.get('followers_count'))
        except Exception as e:
            logger.warning(f'[seguidores:{slug}] foto diária falhou: {e}')


def _relogio():
    while True:
        agora = datetime.now(BR_TZ)
        # 23:50 no relógio da aplicação (~100 s atrás do banco): ainda é o
        # mesmo dia nos dois.
        alvo = agora.replace(hour=23, minute=50, second=0, microsecond=0)
        if alvo <= agora:
            alvo += timedelta(days=1)
        time.sleep(max(60, (alvo - agora).total_seconds()))
        try:
            _fotografar_todos()
        except Exception as e:
            logger.warning(f'[seguidores] relógio: {e}')


@seguidores_bp.before_app_request
def _ligar_relogio():
    global _relogio_ok
    if not _relogio_ok:
        _relogio_ok = True
        threading.Thread(target=_relogio, daemon=True, name='seguidores-relogio').start()


# ── Meta ─────────────────────────────────────────────────────────────────────

_CAMPOS = ('spend,impressions,reach,instagram_profile_follow,actions,'
           'video_thruplay_watched_actions,video_p50_watched_actions')


_CAMPOS_VIDEO = (f'{_CAMPOS},video_play_actions,video_p75_watched_actions,'
                 'video_p95_watched_actions')


def _metricas_video(r):
    """Métricas do anúncio mais a retenção: de quem deu play, quantos por cento
    chegaram a 50, 75 e 95% do vídeo."""
    m = _metricas(r)
    m['plays'] = _acao(r.get('video_play_actions'), 'video_view')
    m['views75'] = _acao(r.get('video_p75_watched_actions'), 'video_view')
    m['views95'] = _acao(r.get('video_p95_watched_actions'), 'video_view')
    for p in (50, 75, 95):
        m[f'ret{p}'] = round(m[f'views{p}'] / m['plays'] * 100, 1) if m['plays'] else None
    return m


def _metricas(r):
    acoes = r.get('actions')
    return {
        'gasto': float(r.get('spend') or 0),
        'impressoes': _int(r.get('impressions')),
        'alcance': _int(r.get('reach')),
        'seguidores': _int(r.get('instagram_profile_follow')),
        'thruplays': _acao(r.get('video_thruplay_watched_actions'), 'video_view'),
        'views50': _acao(r.get('video_p50_watched_actions'), 'video_view'),
        'salvos': _acao(acoes, 'onsite_conversion.post_save'),
        'compart': _acao(acoes, 'post'),
    }


def _fetch_diario(cfg, since, until, token):
    """Uma linha por campanha × dia, só das campanhas do funil."""
    from modules.meta_client import meta_get_insights_rows
    rows = meta_get_insights_rows(f'{GRAPH_BASE}/{_acct(cfg)}/insights', {
        'access_token': token, 'level': 'campaign', 'time_increment': 1,
        'fields': f'campaign_id,campaign_name,{_CAMPOS}', 'limit': 500,
        'time_range': _tr(since, until)}, timeout=60)
    saida = []
    for r in rows:
        etapa = _etapa(r.get('campaign_name'), cfg)
        if etapa:
            saida.append({'campaign_id': r.get('campaign_id', ''),
                          'nome': r.get('campaign_name', ''), 'etapa': etapa,
                          'dia': r.get('date_start', ''), **_metricas(r)})
    return saida


def _fetch_alcance(cfg, since, until, token, ids_c1, ids_todas):
    """Alcance sem contar a mesma pessoa duas vezes.

    Alcance não se soma entre campanhas nem entre dias; a Meta só desduplica
    quando a consulta é uma só. Por campanha (C2 e C3 são uma cada), do C1
    inteiro e do funil inteiro.
    """
    from modules.meta_client import meta_get, meta_get_paginated
    base = f'{GRAPH_BASE}/{_acct(cfg)}/insights'
    por_camp = {r['campaign_id']: _int(r.get('reach')) for r in meta_get_paginated(base, {
        'access_token': token, 'level': 'campaign', 'fields': 'campaign_id,reach',
        'filtering': _so_campanhas(ids_todas), 'time_range': _tr(since, until),
        'limit': 500}, timeout=60)}

    def _conta(ids):
        if not ids:
            return 0
        d = meta_get(base, {'access_token': token, 'level': 'account', 'fields': 'reach',
                            'filtering': _so_campanhas(ids),
                            'time_range': _tr(since, until)}, timeout=60).get('data') or []
        return _int(d[0].get('reach')) if d else 0

    return {'por_campanha': por_camp, 'c1': _conta(ids_c1), 'total': _conta(ids_todas)}


def _fetch_videos(cfg, since, until, token, ids):
    """Vídeos de C2 e C3: uma linha por anúncio no período."""
    if not ids:
        return []
    from modules.meta_client import meta_get_paginated
    rows = meta_get_paginated(f'{GRAPH_BASE}/{_acct(cfg)}/insights', {
        'access_token': token, 'level': 'ad',
        'fields': f'ad_id,ad_name,campaign_id,{_CAMPOS_VIDEO}', 'limit': 500,
        'filtering': _so_campanhas(ids), 'time_range': _tr(since, until)}, timeout=60)
    return [{'ad_id': r.get('ad_id', ''), 'nome': r.get('ad_name', ''),
             'campaign_id': r.get('campaign_id', ''), **_metricas_video(r)} for r in rows]


def _fetch_videos_historico(cfg, token):
    """Todo vídeo de C2 e C3 que já gastou, com o resultado da vida inteira."""
    from modules.meta_client import meta_get_paginated
    rows = []
    for etapa in ('c2', 'c3'):
        for termo in cfg['etapas'][etapa]:
            rows += meta_get_paginated(f'{GRAPH_BASE}/{_acct(cfg)}/insights', {
                'access_token': token, 'level': 'ad', 'date_preset': 'maximum',
                'fields': f'ad_id,ad_name,campaign_id,campaign_name,{_CAMPOS_VIDEO}',
                'filtering': json.dumps([{'field': 'campaign.name', 'operator': 'CONTAIN',
                                          'value': termo.upper()}], separators=(',', ':')),
                'limit': 100}, timeout=90, max_pages=10)
    vistos, saida = set(), []
    for r in rows:
        etapa = _etapa(r.get('campaign_name'), cfg)
        if etapa not in ('c2', 'c3') or r.get('ad_id') in vistos:
            continue
        vistos.add(r.get('ad_id'))
        saida.append({'ad_id': r.get('ad_id', ''), 'nome': r.get('ad_name', ''),
                      'campaign_id': r.get('campaign_id', ''), 'etapa': etapa,
                      **_metricas_video(r)})
    return saida


# A Meta só passou a atribuir seguidores a anúncio por volta de set–out/2024:
# os posts de antes disso têm milhares de visitas ao perfil e zero seguidores.
_SEGUIDORES_DESDE = '2024-11-01'


def _visitas(r):
    """Visitas ao perfil vindas do anúncio. None quando a Meta não informa."""
    if r.get('instagram_profile_visits') is not None:
        return _int(r['instagram_profile_visits'])
    for x in r.get('results') or []:
        if 'profile_visit' in (x.get('indicator') or ''):
            return sum(_int(v.get('value')) for v in x.get('values') or [])
    return None


def _fetch_posts(cfg, token, periodo, filtro):
    """Posts do C1 num período (ou na vida inteira): uma linha por campanha."""
    from modules.meta_client import meta_get_paginated
    rows = meta_get_paginated(f'{GRAPH_BASE}/{_acct(cfg)}/insights', {
        'access_token': token, 'level': 'campaign', 'limit': 200,
        'fields': 'campaign_id,campaign_name,spend,reach,instagram_profile_follow,'
                  'instagram_profile_visits,results',
        'filtering': filtro, **periodo}, timeout=90, max_pages=10)
    saida = []
    for r in rows:
        if _etapa(r.get('campaign_name'), cfg) != 'c1':
            continue
        seg = r.get('instagram_profile_follow')
        saida.append({'campaign_id': r.get('campaign_id', ''),
                      'titulo': _titulo(r.get('campaign_name', '')),
                      'gasto': float(r.get('spend') or 0), 'alcance': _int(r.get('reach')),
                      'seguidores': None if seg is None else _int(seg),
                      'visitas': _visitas(r)})
    return saida


def _fetch_posts_historico(cfg, token):
    """Todo post do C1 que já gastou, com miniatura e status de cada um."""
    posts = {}
    for termo in cfg['etapas']['c1']:
        filtro = json.dumps([{'field': 'campaign.name', 'operator': 'CONTAIN',
                              'value': termo}], separators=(',', ':'))
        for p in _fetch_posts(cfg, token, {'date_preset': 'maximum'}, filtro):
            posts[p['campaign_id']] = p
    ids, info = sorted(posts), {}
    for i in range(0, len(ids), 80):      # em blocos: os IDs vão na URL
        info.update(_fetch_anuncios(cfg, token, ids[i:i + 80])['por_campanha'])
    saida = []
    for p in posts.values():
        if p['gasto'] <= 0:
            continue
        x = info.get(p['campaign_id']) or {}
        # Zero aqui é falta de medição: ver _SEGUIDORES_DESDE.
        if not p['seguidores'] and (x.get('criado') or '') < _SEGUIDORES_DESDE:
            p = {**p, 'seguidores': None}
        custo = _com_imposto(p['gasto'])
        saida.append({**p, 'custo': custo,
                      'cps': _div(custo, p['seguidores'] or 0),
                      'custo_visita': _div(custo, p['visitas'] or 0),
                      'selo': None if p['seguidores'] is None
                      else _selo(custo, p['seguidores'], cfg),
                      'thumb': x.get('thumb'), 'link': x.get('link'),
                      'criado': x.get('criado'), 'ativo': bool(x.get('ativo')),
                      'encerrado': bool(x.get('encerrado'))})
    saida.sort(key=lambda p: p['custo'], reverse=True)
    return saida


def _montar_videos(videos, info_ad, etapa_de=None):
    vids = []
    for v in videos or []:
        if v['gasto'] <= 0:
            continue
        info = info_ad.get(v['ad_id']) or {}
        vids.append({**_fechar(dict(v)), 'etapa': v.get('etapa') or (etapa_de or {}).get(v['campaign_id']),
                     'thumb': info.get('thumb'), 'link': info.get('link'),
                     'criado': info.get('criado'),
                     'ativo': bool(info.get('ativo')),
                     'encerrado': bool(info.get('encerrado'))})
    vids.sort(key=lambda v: v['custo'], reverse=True)
    return vids


def _terminou(agora, *fins):
    """True se alguma das datas de término já passou. A Meta devolve ACTIVE para
    sempre numa campanha com fim: só a data diz que ela não roda mais."""
    for f in fins:
        if f and datetime.strptime(f, '%Y-%m-%dT%H:%M:%S%z') <= agora:
            return True
    return False


def _fetch_anuncios(cfg, token, ids):
    """Miniatura, link do post e status; e a verba diária das campanhas ativas."""
    from modules.database import fetch_one
    from modules.meta_client import meta_get_paginated
    acct = _acct(cfg)
    agora = fetch_one('SELECT NOW() AS agora')['agora']
    ads = meta_get_paginated(f'{GRAPH_BASE}/{acct}/ads', {
        'access_token': token, 'limit': 200, 'filtering': _so_campanhas(ids),
        'fields': 'campaign_id,effective_status,created_time,adset{end_time},campaign{stop_time},'
                  'creative{thumbnail_url,instagram_permalink_url}'},
        timeout=60, max_pages=5)
    por_camp, por_ad = {}, {}
    for a in ads:
        cr = a.get('creative') or {}
        ligado = a.get('effective_status') == 'ACTIVE'
        fim = _terminou(agora, (a.get('adset') or {}).get('end_time'),
                        (a.get('campaign') or {}).get('stop_time'))
        info = {'thumb': cr.get('thumbnail_url'), 'link': cr.get('instagram_permalink_url'),
                'criado': (a.get('created_time') or '')[:10] or None,
                'ativo': ligado and not fim, 'encerrado': ligado and fim}
        por_ad[a.get('id')] = info
        c = por_camp.setdefault(a.get('campaign_id'),
                                {'thumb': None, 'link': None, 'ativo': False,
                                 'encerrado': False, 'criado': None})
        c['thumb'] = c['thumb'] or info['thumb']
        c['link'] = c['link'] or info['link']
        c['ativo'] = c['ativo'] or info['ativo']
        c['encerrado'] = c['encerrado'] or info['encerrado']
        c['criado'] = min(filter(None, (c['criado'], info['criado'])), default=None)

    # Verba: da campanha quando o orçamento é dela, senão dos conjuntos ativos.
    conjuntos = meta_get_paginated(f'{GRAPH_BASE}/{acct}/adsets', {
        'access_token': token, 'limit': 200, 'filtering': _so_campanhas(ids),
        'fields': 'campaign_id,effective_status,end_time,daily_budget,'
                  'campaign{daily_budget,stop_time}'},
        timeout=60, max_pages=5)
    verba = {}
    for s in conjuntos:
        if s.get('effective_status') != 'ACTIVE' or _terminou(
                agora, s.get('end_time'), (s.get('campaign') or {}).get('stop_time')):
            continue
        cid = s.get('campaign_id')
        da_campanha = _int((s.get('campaign') or {}).get('daily_budget'))
        if da_campanha:
            verba[cid] = da_campanha / 100
        else:
            verba[cid] = verba.get(cid, 0) + _int(s.get('daily_budget')) / 100
    return {'por_campanha': por_camp, 'por_ad': por_ad, 'verba': verba}


def _fetch_fluxo_ig(cfg, dia, token):
    """Quem seguiu e quem deixou de seguir no dia, pelos insights do Instagram.

    Só diagnóstico por enquanto: precisa de permissão de insights no token.
    """
    from modules.meta_client import meta_get
    ini = datetime.strptime(dia, '%Y-%m-%d').replace(tzinfo=BR_TZ)
    return meta_get(f'{GRAPH_BASE}/{cfg["ig_user_id"]}/insights', {
        'metric': 'follows_and_unfollows', 'period': 'day', 'metric_type': 'total_value',
        'breakdown': 'follow_type', 'since': int(ini.timestamp()),
        'until': int((ini + timedelta(days=1)).timestamp()),
        'access_token': token}, timeout=30)


def _fetch_perfil(cfg, token):
    from modules.meta_client import meta_get
    r = meta_get(f'{GRAPH_BASE}/{cfg["ig_user_id"]}',
                 {'fields': 'username,followers_count', 'access_token': token}, timeout=30)
    return {'username': r.get('username') or cfg['ig_username'],
            'seguidores': r.get('followers_count')}


# ── Montagem ─────────────────────────────────────────────────────────────────

_SOMA = ('gasto', 'impressoes', 'seguidores', 'thruplays', 'views50', 'salvos', 'compart')


def _zero():
    return {k: 0 for k in _SOMA}


def _somar(alvo, linha):
    for k in _SOMA:
        alvo[k] += linha[k]


def _fechar(m):
    """Arredonda e calcula os custos, sempre sobre o gasto com imposto."""
    m['gasto'] = round(m['gasto'], 2)
    m['custo'] = _com_imposto(m['gasto'])
    m['cps'] = _div(m['custo'], m['seguidores'])
    m['custo_thruplay'] = _div(m['custo'], m['thruplays'])
    m['custo_view50'] = _div(m['custo'], m['views50'])
    return m


def _selo(custo, seguidores, cfg):
    if custo < cfg['gasto_minimo']:
        return 'pouco_dado'
    if not seguidores:
        return 'trocar'
    cps = custo / seguidores
    if cps <= cfg['cps_ideal']:
        return 'manter'
    return 'observar' if cps <= cfg['cps_ideal'] * cfg['tolerancia'] else 'trocar'


def montar(cfg, linhas, since, until, ant_since, perfil_dias, alcance, videos, anuncios,
           visitas=None):
    """Junta tudo no formato da tela. Sem I/O, para ser testável."""
    dias = []
    d = datetime.strptime(since, '%Y-%m-%d').date()
    fim = datetime.strptime(until, '%Y-%m-%d').date()
    while d <= fim:
        dias.append(d.isoformat())
        d += timedelta(days=1)

    etapas = {e: _zero() for e in cfg['etapas']}
    anterior = {e: _zero() for e in cfg['etapas']}
    por_dia = {x: {'gasto': 0.0, 'seguidores_ads': 0} for x in dias}
    campanhas = {}
    for l in linhas:
        atual = since <= l['dia'] <= until
        if not atual and not (ant_since <= l['dia'] < since):
            continue
        _somar((etapas if atual else anterior)[l['etapa']], l)
        c = campanhas.setdefault(l['campaign_id'], {
            'campaign_id': l['campaign_id'], 'nome': l['nome'], 'etapa': l['etapa'],
            'titulo': _titulo(l['nome']), 'atual': _zero(), 'anterior': _zero(),
            'dias': {}})
        _somar(c['atual' if atual else 'anterior'], l)
        if atual:
            por_dia[l['dia']]['gasto'] += l['gasto']
            por_dia[l['dia']]['seguidores_ads'] += l['seguidores']
            if l['etapa'] == 'c1':
                c['dias'][l['dia']] = l['seguidores']

    info_camp = (anuncios or {}).get('por_campanha') or {}
    verbas = (anuncios or {}).get('verba') or {}
    alc_camp = (alcance or {}).get('por_campanha') or {}

    for e, m in etapas.items():
        _fechar(m)
        _fechar(anterior[e])
        ids = [c['campaign_id'] for c in campanhas.values() if c['etapa'] == e]
        m['alcance'] = ((alcance or {}).get('c1') if e == 'c1'
                        else sum(alc_camp.get(i, 0) for i in ids)) if alcance else None
        m['verba_dia'] = _com_imposto(sum(verbas.get(i, 0) for i in ids))
        m['anterior'] = anterior[e]

    total = _zero()
    total_ant = _zero()
    for e in etapas:
        _somar(total, etapas[e])
        _somar(total_ant, anterior[e])
    _fechar(total)
    _fechar(total_ant)
    total['alcance'] = (alcance or {}).get('total') if alcance else None
    total['verba_dia'] = round(sum(m['verba_dia'] for m in etapas.values()), 2)
    total['imposto'] = round(total['custo'] - total['gasto'], 2)

    # Perfil. Cada custo por seguidor só usa o gasto dos dias que têm aquela
    # contagem: dividir o gasto do mês por 7 dias de seguidores inflaria o custo.
    serie = []
    ent = sal = sai = 0
    g_ent = g_sal = 0.0
    d_ent, d_sal, d_sai = [], [], 0
    for x in dias:
        p = perfil_dias.get(x) or {}
        e, s_ = p.get('entraram'), p.get('saldo')
        if e is not None:
            ent += e
            g_ent += por_dia[x]['gasto']
            d_ent.append(x)
        if s_ is not None:
            sal += s_
            g_sal += por_dia[x]['gasto']
            d_sal.append(x)
        saiu = e - s_ if e is not None and s_ is not None else None
        if saiu is not None:
            sai += saiu
            d_sai += 1
        # As duas fontes fecham o dia em horas diferentes; num dia isolado a
        # conta pode dar negativa. O total do período não sofre com isso.
        serie.append({'dia': x, 'entraram': e, 'saldo': s_,
                      'sairam': max(saiu, 0) if saiu is not None else None,
                      'parcial': bool(p.get('parcial')),
                      'seguidores_ads': por_dia[x]['seguidores_ads'],
                      'custo': _com_imposto(por_dia[x]['gasto'])})
    perfil = {
        'dias': len(dias),
        'entraram': ent if d_ent else None, 'dias_entraram': len(d_ent),
        'faltam_entraram': [x for x in dias if x not in d_ent],
        'custo_entraram': _com_imposto(g_ent),
        'cps': _div(_com_imposto(g_ent), ent) if ent > 0 else None,
        'saldo': sal if d_sal else None, 'dias_saldo': len(d_sal),
        'faltam_saldo': [x for x in dias if x not in d_sal],
        'custo_saldo': _com_imposto(g_sal),
        'cps_saldo': _div(_com_imposto(g_sal), sal) if sal > 0 else None,
        'sairam': sai if d_sai else None, 'dias_sairam': d_sai,
    }

    posts = []
    for c in campanhas.values():
        if c['etapa'] != 'c1':
            continue
        _fechar(c['atual'])
        _fechar(c['anterior'])
        info = info_camp.get(c['campaign_id']) or {}
        vis = (visitas or {}).get(c['campaign_id'])
        posts.append({
            'visitas': vis, 'custo_visita': _div(c['atual']['custo'], vis),
            'criado': info.get('criado'),
            'campaign_id': c['campaign_id'], 'titulo': c['titulo'],
            'thumb': info.get('thumb'), 'link': info.get('link'),
            'ativo': bool(info.get('ativo')), 'encerrado': bool(info.get('encerrado')),
            'alcance': alc_camp.get(c['campaign_id']),
            **{k: c['atual'][k] for k in ('gasto', 'custo', 'seguidores', 'cps')},
            'cps_anterior': c['anterior']['cps'],
            'custo_anterior': c['anterior']['custo'],
            'por_dia': [c['dias'].get(x, 0) for x in dias],
            'selo': _selo(c['atual']['custo'], c['atual']['seguidores'], cfg),
        })
    posts = [p for p in posts if p['custo'] > 0 or p['custo_anterior'] > 0]
    posts.sort(key=lambda p: (p['custo'] <= 0, p['cps'] if p['cps'] is not None else 9e9))

    etapa_de = {c['campaign_id']: c['etapa'] for c in campanhas.values()}
    info_ad = (anuncios or {}).get('por_ad') or {}
    vids = _montar_videos(videos, info_ad, etapa_de)

    total['anterior'] = total_ant
    return {'total': total, 'etapas': etapas, 'perfil_periodo': perfil,
            'serie': serie, 'posts': posts, 'videos': vids}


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


def _data(txt, padrao):
    try:
        return datetime.strptime((txt or '')[:10], '%Y-%m-%d').date()
    except ValueError:
        return padrao


@seguidores_bp.route('/api/dash/seguidores/<slug>/videos')
def seguidores_videos(slug):
    """Histórico de vídeos de C2 e C3. Só é pedido quando alguém abre o filtro."""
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
    chave = f'seguidores:{slug}'
    try:
        videos = get_or_fetch((chave, 'videos_hist'), TTL_CLOSED,
                              lambda: _fetch_videos_historico(cfg, token))
        ids = sorted({v['campaign_id'] for v in videos})
        info = get_or_fetch((chave, 'anuncios2', tuple(ids)), TTL_LIVE,
                            lambda: _fetch_anuncios(cfg, token, ids)) if ids else {}
    except Exception as e:
        logger.error(f'[seguidores:{slug}] histórico de vídeos falhou: {e}')
        return jsonify({'success': False, 'error': 'Histórico indisponível agora.'}), 502
    return jsonify({'success': True, 'videos': _montar_videos(videos, info.get('por_ad') or {})})


@seguidores_bp.route('/api/dash/seguidores/<slug>/posts')
def seguidores_posts(slug):
    """Histórico de posts do C1. Só é pedido quando alguém abre o filtro."""
    from modules.rate_limiter import check_rate_limit
    check_rate_limit(f'seguidores-api:{slug}')
    cfg = _cfg(slug)
    if not cfg:
        return jsonify({'success': False, 'error': 'Dashboard não encontrada'}), 404
    from app import obter_token
    token = obter_token(cfg['ad_account_id'])
    if not token:
        return jsonify({'success': False, 'error': 'Sistema não autenticado na Meta.'}), 502
    from modules.meta_cache import TTL_CLOSED, get_or_fetch
    try:
        posts = get_or_fetch((f'seguidores:{slug}', 'posts_hist'), TTL_CLOSED,
                             lambda: _fetch_posts_historico(cfg, token))
    except Exception as e:
        logger.error(f'[seguidores:{slug}] histórico de posts falhou: {e}')
        return jsonify({'success': False, 'error': 'Histórico indisponível agora.'}), 502
    return jsonify({'success': True, 'posts': posts})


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

    from modules.meta_cache import TTL_CLOSED, TTL_LIVE, get_or_fetch, ttl_for_period

    hoje = _hoje()
    until = min(_data(request.args.get('until'), hoje), hoje)
    since = min(_data(request.args.get('since'), until.replace(day=1)), until)
    if (until - since).days >= MAX_DIAS:
        since = until - timedelta(days=MAX_DIAS - 1)
    n = (until - since).days + 1
    ant_since = since - timedelta(days=n)
    s_since, s_until, s_ant = since.isoformat(), until.isoformat(), ant_since.isoformat()
    chave = f'seguidores:{slug}'
    avisos = []

    # Dias fechados numa consulta (6 h de cache), hoje em outra (10 min).
    try:
        linhas = []
        ontem = hoje - timedelta(days=1)
        if ant_since <= min(until, ontem):
            f_until = min(until, ontem).isoformat()
            linhas += get_or_fetch((chave, 'diario', s_ant, f_until), TTL_CLOSED,
                                   lambda: _fetch_diario(cfg, s_ant, f_until, token))
        if until == hoje:
            h = hoje.isoformat()
            linhas += get_or_fetch((chave, 'diario', h, h), TTL_LIVE,
                                   lambda: _fetch_diario(cfg, h, h, token))
    except Exception as e:
        logger.error(f'[seguidores:{slug}] insights falharam: {e}')
        return jsonify({'success': False, 'error': f'Meta Ads: {e}'}), 502

    do_periodo = [l for l in linhas if s_since <= l['dia'] <= s_until and l['gasto'] > 0]
    ids_todas = sorted({l['campaign_id'] for l in do_periodo})
    ids_c1 = sorted({l['campaign_id'] for l in do_periodo if l['etapa'] == 'c1'})
    ids_video = sorted({l['campaign_id'] for l in do_periodo if l['etapa'] != 'c1'})
    ttl = ttl_for_period(s_until)

    alcance = videos = anuncios = None
    if ids_todas:
        try:
            alcance = get_or_fetch((chave, 'alcance', s_since, s_until), ttl,
                                   lambda: _fetch_alcance(cfg, s_since, s_until, token,
                                                          ids_c1, ids_todas))
        except Exception as e:
            logger.warning(f'[seguidores:{slug}] alcance falhou: {e}')
            avisos.append('Alcance indisponível agora.')
        try:
            videos = get_or_fetch((chave, 'videos2', s_since, s_until), ttl,
                                  lambda: _fetch_videos(cfg, s_since, s_until, token, ids_video))
        except Exception as e:
            logger.warning(f'[seguidores:{slug}] vídeos falharam: {e}')
            avisos.append('Vídeos de C2 e C3 indisponíveis agora.')
        try:
            anuncios = get_or_fetch((chave, 'anuncios3', tuple(ids_todas)), TTL_LIVE,
                                    lambda: _fetch_anuncios(cfg, token, ids_todas))
        except Exception as e:
            logger.warning(f'[seguidores:{slug}] anúncios falharam: {e}')
            avisos.append('Miniaturas, status e verba indisponíveis agora.')

    visitas = {}
    if ids_c1:
        try:
            visitas = {p['campaign_id']: p['visitas'] for p in get_or_fetch(
                (chave, 'posts', s_since, s_until), ttl,
                lambda: _fetch_posts(cfg, token, {'time_range': _tr(s_since, s_until)},
                                     _so_campanhas(ids_c1)))}
        except Exception as e:
            logger.warning(f'[seguidores:{slug}] visitas ao perfil falharam: {e}')
            avisos.append('Visitas ao perfil indisponíveis agora.')

    perfil = None
    try:
        perfil = get_or_fetch((chave, 'perfil'), TTL_LIVE, lambda: _fetch_perfil(cfg, token))
    except Exception as e:
        logger.warning(f'[seguidores:{slug}] perfil falhou: {e}')

    perfil_dias = {}
    crescimento = []
    try:
        _garantir_esquema()
        if perfil:
            _gravar_total(slug, perfil.get('seguidores'))
        perfil_dias = _ler_dias(slug, s_since, s_until)
        crescimento = _ler_crescimento(slug, s_since, s_until)
    except Exception as e:
        logger.error(f'[seguidores:{slug}] histórico do perfil falhou: {e}')
        avisos.append('Histórico de seguidores do perfil indisponível agora.')

    # Diagnóstico (só logado): o que os insights do Instagram devolvem num dia.
    diag = None
    from flask import session
    if request.args.get('diag') and session.get('user_id'):
        import re
        diag = {}
        for dia in request.args['diag'].split(',')[:4]:
            try:
                diag[dia] = _fetch_fluxo_ig(cfg, dia.strip(), token)
            except Exception as e:
                diag[dia] = 'ERRO: ' + re.sub(r'access_token=[^&\s]+', 'access_token=***', str(e))

    dados = montar(cfg, linhas, s_since, s_until, s_ant, perfil_dias,
                   alcance, videos, anuncios, visitas)
    return jsonify({
        'success': True,
        'conta': {'nome': cfg['nome'], 'ig': cfg['ig_username'],
                  'imposto': META_TAX_RATE, 'cps_ideal': cfg['cps_ideal'],
                  'gasto_minimo': cfg['gasto_minimo'], 'tolerancia': cfg['tolerancia']},
        'periodo': {'since': s_since, 'until': s_until, 'dias': n,
                    'anterior_since': s_ant,
                    'anterior_until': (since - timedelta(days=1)).isoformat(),
                    'inclui_hoje': until == hoje},
        'perfil': perfil,
        'crescimento': crescimento,
        **dados,
        'avisos': avisos,
        **({'diag': diag} if diag is not None else {}),
        'gerado_em': datetime.now(BR_TZ).isoformat(),
    })
