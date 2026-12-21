"""
Meta Graph API client central — ponto único de passagem para TODAS as leituras
da Graph API (insights, status, estruturas).

Motivação: conformidade com o Meta Platform Terms 7.e.i.2 ("harming the Platform").
A conta de desenvolvedor anterior foi desativada após consultas históricas em
volume/ritmo atípicos. Este módulo garante que nenhum caller consiga metralhar
a API, independente de quantas threads estejam ativas (SSE dos dashboards roda
período atual + anterior + top ads em paralelo via ThreadPoolExecutor).

Camadas de proteção (detalhes em modules/meta_guard.py):
  1. Freio compartilhado pelos workers: intervalo mínimo, espaçamento extra com
     uso >= 50% e descanso da conta com uso >= 75% ou erro de limite
  2. Erro de limite NUNCA é repetido — vira MetaRateLimited na hora
  3. Série diária semana a semana, semanas encerradas guardadas no banco
  4. Toda página de cursor passa pelo freio

Uso:
    from modules.meta_client import meta_get, meta_get_paginated

    body = meta_get(url, params)                    # 1 request (com paging manual)
    items = meta_get_paginated(url, params)         # segue paging.next, retorna data[]
    resp = meta_request('POST', url, data=...)      # escrita: Response cru
"""

import json
from datetime import datetime, timedelta

import requests

# ── Versão da Graph API (ponto ÚNICO de mudança para upgrades) ───────────────
# Atual: v22.0 (jan/2025, suportada). Última disponível: v25.0 (fev/2026).
# Para fazer upgrade: mudar APENAS esta linha e testar.
GRAPH_API_VERSION = 'v22.0'
GRAPH_BASE = f'https://graph.facebook.com/{GRAPH_API_VERSION}'

# ── Imposto sobre veiculação (Meta Ads) ──────────────────────────────────────
# A Meta cobra 12,15% de impostos sobre o valor veiculado que NÃO aparecem no
# Gerenciador de Anúncios (o /insights devolve o valor líquido). Para que CAC,
# CPL, CPM, ROAS e Lucro reflitam o custo real, o multiplicador é aplicado
# num ÚNICO lugar: nos pontos onde o spend é extraído da resposta da API.
# Tudo que consome esses fetchers já recebe o valor com imposto — NUNCA
# reaplicar (double counting).
META_TAX_RATE = 0.1215
META_SPEND_MULTIPLIER = 1.0 + META_TAX_RATE


def apply_meta_tax(spend_raw):
    """Converte o gasto bruto do Gerenciador no custo real com imposto."""
    try:
        return float(spend_raw or 0) * META_SPEND_MULTIPLIER
    except (TypeError, ValueError):
        return 0.0


def verba_por_dia(orcamento, gasto_mes, gasto_hoje, dias_ate_o_fim):
    """Verba diária que fecha o mês exatamente no orçamento, na mesma unidade
    dos argumentos (com ou sem imposto). `dias_ate_o_fim` inclui hoje.

    O orçamento diário da Meta vale para o dia inteiro, então o que hoje já
    gastou faz parte da verba de hoje: volta para o saldo antes de dividir.
    Se hoje já passou desse valor, sobra o saldo para os dias seguintes.
    """
    saldo = orcamento - gasto_mes
    if saldo <= 0:
        return 0.0
    por_dia = (saldo + gasto_hoje) / dias_ate_o_fim
    if gasto_hoje > por_dia and dias_ate_o_fim > 1:
        por_dia = saldo / (dias_ate_o_fim - 1)
    return por_dia


def strip_meta_tax(spend_with_tax):
    """Inverso de apply_meta_tax — recupera o valor do Gerenciador."""
    try:
        return float(spend_with_tax or 0) / META_SPEND_MULTIPLIER
    except (TypeError, ValueError, ZeroDivisionError):
        return 0.0


# ── Freio compartilhado (modules/meta_guard.py) ──────────────────────────────
# Intervalo mínimo, espaçamento por uso, descanso da conta ao bater o limite —
# tudo vale para os 3 workers juntos. Erro de limite NÃO é repetido: a Meta pede
# para parar, e repetir dentro do bloqueio alonga a recuperação.

from modules import meta_guard
from modules.meta_guard import (MetaRateLimited, account_from_url,  # noqa: F401
                                is_rate_limit_error, normalize_account)

RATE_LIMIT_ERROR_CODES = meta_guard.RATE_LIMIT_CODES

# Semanas de série diária guardadas no banco (meta_insights_cache).
# A Meta diz que os números "estabilizam" em 28 dias (conversão atribuída
# depois): semana fechada recente vale 6 h, semana com mais de 28 dias, 30 dias.
TTL_SEMANA_RECENTE = 6 * 3600
TTL_SEMANA_ANTIGA = 30 * 86400


def _log_api_call(url, status_code, usage_pct):
    """Registra a chamada em api_call_logs (auditoria de conformidade).

    Loga apenas o PATH (nunca query string — contém access_token).
    Falha de log nunca afeta a chamada (best-effort).
    """
    try:
        from urllib.parse import urlparse
        endpoint = urlparse(url).path
        from modules.database import execute
        execute(
            "INSERT INTO api_call_logs (endpoint, response_code, usage_pct) VALUES (%s, %s, %s)",
            (endpoint, status_code, usage_pct)
        )
    except Exception:
        pass  # log é best-effort — nunca derruba a chamada


def _error_of(resp):
    """(code, subcode, mensagem rica) do body de erro da Meta. Nunca levanta."""
    try:
        err = (resp.json() or {}).get('error', {}) or {}
        code = err.get('code')
        detail = err.get('error_user_msg') or err.get('message') or 'sem detalhe'
        msg = (
            f'Meta API: {detail} '
            f'(code={code}, subcode={err.get("error_subcode")}, '
            f'type={err.get("type")}, fbtrace={err.get("fbtrace_id")})'
        )
        return code, err.get('error_subcode'), msg
    except (ValueError, AttributeError):
        return None, None, f'Meta API: HTTP {resp.status_code} — {resp.text[:300]}'


def _extract_error(resp):
    code, _sub, msg = _error_of(resp)
    return code, msg


def meta_request(method, url, *, params=None, data=None, files=None,
                 timeout=30, account=None):
    """Chamada crua (GET/POST) pelo freio. Devolve o requests.Response.

    Para quem precisa tratar o erro da Meta por conta própria (escritas do
    upload, checagem de @ do Instagram). Levanta MetaRateLimited, sem chamar a
    Meta, se a conta ou o app está em descanso. Erro HTTP NÃO levanta: o uso e
    o erro de limite são registrados, e a resposta volta para o chamador.
    """
    acct = normalize_account(account) or account_from_url(url)
    meta_guard.acquire(acct)
    try:
        resp = requests.request(method, url, params=params, data=data,
                                files=files, timeout=timeout)
    except requests.RequestException as e:
        from modules.seguranca import sem_segredos
        raise Exception(f'Meta API: falha de rede ({type(e).__name__}): '
                        f'{sem_segredos(e)}') from None
    code = msg = None
    if not resp.ok:
        code, _sub, msg = _error_of(resp)
    else:
        # Batch e alguns POSTs devolvem 200 com erro no corpo
        try:
            body = resp.json()
            if isinstance(body, dict) and isinstance(body.get('error'), dict):
                code = body['error'].get('code')
                msg = body['error'].get('message') or ''
        except ValueError:
            pass
    usage = meta_guard.record(resp.headers, acct, error_code=code, error_message=msg or '')
    _log_api_call(url, resp.status_code, usage)
    return resp


def meta_get(url, params=None, *, timeout=30, account=None):
    """GET na Graph API pelo freio compartilhado.

    Levanta MetaRateLimited (conta/app em descanso ou erro de limite) ou
    Exception com mensagem rica em qualquer outro erro.
    Retorna o body JSON (dict) em sucesso.
    """
    acct = normalize_account(account) or account_from_url(url)
    meta_guard.acquire(acct)
    try:
        resp = requests.get(url, params=params, timeout=timeout)
    except requests.RequestException as e:
        # A mensagem do requests traz a URL com access_token. `from None`
        # também tira a exceção original do traceback impresso no log.
        from modules.seguranca import sem_segredos
        raise Exception(f'Meta API: falha de rede ({type(e).__name__}): '
                        f'{sem_segredos(e)}') from None

    if resp.ok:
        usage = meta_guard.record(resp.headers, acct)
        _log_api_call(url, resp.status_code, usage)
        return resp.json()

    code, _sub, msg = _error_of(resp)
    usage = meta_guard.record(resp.headers, acct, error_code=code, error_message=msg)
    _log_api_call(url, resp.status_code, usage)
    if is_rate_limit_error(code, msg):
        raise MetaRateLimited(meta_guard.blocked_for(acct) or meta_guard.STOP_SECONDS, acct)
    raise Exception(msg)


def _split_time_range(since_str, until_str, max_days=90):
    """Divide um período em blocos de até max_days dias.

    Retorna lista de tuplas (since, until) como strings YYYY-MM-DD.
    Se as datas forem inválidas, retorna o período original (sem split).
    """
    try:
        since = datetime.strptime(str(since_str)[:10], '%Y-%m-%d').date()
        until = datetime.strptime(str(until_str)[:10], '%Y-%m-%d').date()
    except (ValueError, TypeError):
        return [(since_str, until_str)]
    if since > until:
        return [(since_str, until_str)]

    chunks = []
    cursor = since
    while cursor <= until:
        chunk_end = min(cursor + timedelta(days=max_days - 1), until)
        chunks.append((cursor.isoformat(), chunk_end.isoformat()))
        cursor = chunk_end + timedelta(days=1)
    return chunks


MAX_DIAS_PERIODO = 93   # ~3 meses: teto dos períodos personalizados de telas sem série diária


def periodo_invalido(since, until, max_dias=MAX_DIAS_PERIODO):
    """Mensagem de erro se o período personalizado não serve; None se serve.

    Períodos longos em consultas agregadas (por campanha/anúncio, sem série
    diária) não aproveitam o cache semanal — 3+ meses numa consulta pesada foi
    o padrão que derrubou o app anterior.
    """
    if not (since and until):
        return None
    try:
        s = datetime.strptime(str(since)[:10], '%Y-%m-%d').date()
        u = datetime.strptime(str(until)[:10], '%Y-%m-%d').date()
    except (ValueError, TypeError):
        return 'Datas inválidas (use AAAA-MM-DD).'
    if s > u:
        return 'A data inicial é depois da final.'
    if (u - s).days + 1 > max_dias:
        return f'Período máximo: {max_dias} dias. Escolha um intervalo menor.'
    return None


def _hoje_br():
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo('America/Sao_Paulo')).date()


def _semanas(since, until, today):
    """Blocos semanais (segunda a domingo) que cobrem [since, until].

    Semana já encerrada é buscada INTEIRA, mesmo que o período comece ou
    termine no meio dela: assim a mesma semana guardada serve para qualquer
    período que a cruze. A semana corrente vai só no trecho pedido.
    Retorna [(desde, ate, ttl_ou_None)] — ttl None = não guardar (tem hoje).
    """
    out = []
    monday = since - timedelta(days=since.weekday())
    limite_antiga = today - timedelta(days=28)
    while monday <= until:
        sunday = monday + timedelta(days=6)
        if sunday < today:
            ttl = TTL_SEMANA_ANTIGA if sunday < limite_antiga else TTL_SEMANA_RECENTE
            out.append((monday, sunday, ttl))
        else:
            s, u = max(since, monday), min(until, sunday)
            out.append((s, u, TTL_SEMANA_RECENTE if u < today else None))
        monday += timedelta(days=7)
    return out


def _chave_semana(url, params):
    """Chave do bloco no cache persistente: caminho + parâmetros, sem token."""
    import hashlib
    from urllib.parse import urlparse
    q = sorted((k, str(v)) for k, v in params.items() if k != 'access_token')
    raw = json.dumps({'p': urlparse(url).path, 'q': q}, separators=(',', ':'))
    return hashlib.sha256(raw.encode()).hexdigest()


def _diario_por_semana(url, params, since, until, *, timeout, account):
    """Série diária (time_increment=1) buscada semana a semana.

    Linha diária não depende do tamanho do período consultado, então juntar
    semanas dá exatamente o mesmo resultado de uma consulta só. Ganho: semana
    encerrada fica no banco (vale para os 3 workers e sobrevive ao deploy) e
    só a semana corrente volta à Meta.
    """
    from modules import meta_cache
    since_iso, until_iso = since.isoformat(), until.isoformat()
    linhas, do_banco, da_meta = [], 0, 0
    for s, u, ttl in _semanas(since, until, _hoje_br()):
        p = dict(params)
        p['time_range'] = json.dumps({'since': s.isoformat(), 'until': u.isoformat()},
                                     separators=(',', ':'))
        chave = _chave_semana(url, p) if ttl else None
        parte = meta_cache.db_get(chave) if chave else None
        if parte is None:
            parte = meta_get_paginated(url, p, timeout=timeout, account=account)
            da_meta += 1
            if chave:
                meta_cache.db_put(chave, parte, ttl)
        else:
            do_banco += 1
        for r in parte:
            d = str(r.get('date_start') or '')[:10]
            if not d or since_iso <= d <= until_iso:
                linhas.append(r)
    print(f"📆 série diária {since_iso}→{until_iso}: {da_meta} semana(s) da Meta, "
          f"{do_banco} do cache")
    return linhas


def meta_get_insights_rows(url, params, *, timeout=30, chunk_days=90, account=None):
    """Busca insights com paginação E fragmentação temporal automática.

    Recomendação oficial da Meta ("break down the query into smaller queries
    by using filters like date range"):
      - série diária (time_increment=1): semana a semana, com as semanas
        encerradas guardadas no banco (ver _diario_por_semana);
      - demais consultas: blocos de até chunk_days dias. Seguro só para quem
        SOMA as linhas (alcance/frequência não somam entre blocos).
    """
    time_range_raw = (params or {}).get('time_range')
    if not time_range_raw:
        return meta_get_paginated(url, params, timeout=timeout, account=account)

    try:
        tr = json.loads(time_range_raw) if isinstance(time_range_raw, str) else dict(time_range_raw)
        since_s, until_s = tr.get('since'), tr.get('until')
    except (ValueError, TypeError):
        return meta_get_paginated(url, params, timeout=timeout, account=account)

    if str((params or {}).get('time_increment', '')).strip() == '1':
        try:
            since_d = datetime.strptime(str(since_s)[:10], '%Y-%m-%d').date()
            until_d = datetime.strptime(str(until_s)[:10], '%Y-%m-%d').date()
        except (ValueError, TypeError):
            since_d = until_d = None
        if since_d and until_d and since_d <= until_d:
            return _diario_por_semana(url, params, since_d, until_d,
                                      timeout=timeout, account=account)

    chunks = _split_time_range(since_s, until_s, max_days=chunk_days)
    if len(chunks) <= 1:
        return meta_get_paginated(url, params, timeout=timeout, account=account)

    print(f"📆 meta_get_insights_rows: período longo dividido em {len(chunks)} blocos de até {chunk_days} dias")
    rows = []
    for since, until in chunks:
        chunk_params = dict(params)
        chunk_params['time_range'] = json.dumps({'since': since, 'until': until},
                                                separators=(',', ':'))
        rows.extend(meta_get_paginated(url, chunk_params, timeout=timeout, account=account))
    return rows


def meta_get_paginated(url, params=None, *, timeout=30, max_pages=None, account=None):
    """Segue paging.next e retorna a lista concatenada de data[].

    Cada página passa pelo freio (intervalo entre páginas garantido).
    max_pages: limite defensivo opcional de páginas (None = sem limite).
    """
    results = []
    next_url = url
    cur_params = params
    pages = 0
    while next_url:
        body = meta_get(next_url, cur_params, timeout=timeout, account=account)
        results.extend(body.get('data', []))
        next_url = (body.get('paging', {}) or {}).get('next')
        cur_params = None  # next já embute os params
        pages += 1
        if max_pages and pages >= max_pages:
            print(f"⚠️ meta_get_paginated: limite de {max_pages} páginas atingido — truncando")
            break
    return results
