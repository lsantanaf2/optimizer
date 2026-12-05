"""
Freio da Graph API compartilhado pelos workers do gunicorn.

Por que existe: a conta de desenvolvedor anterior foi desativada (Platform
Terms 7.e.i.2) depois de consultas longas e pesadas. As regras oficiais da Meta
(docs/auditoria-meta-api-2026-12-05.md):

  - limite por conta de anúncio, numa janela de 1 h; no tier Limited, estourou
    = conta bloqueada por 300 s;
  - "bateu o limite, pare": continuar chamando aumenta a contagem e alonga a
    recuperação. O tempo de espera vem em estimated_time_to_regain_access.

O que este módulo garante, para TODOS os processos do container (o estado fica
num arquivo em /tmp, com trava de arquivo — antes era por processo e os 3
workers não sabiam um do outro):

  1. Intervalo mínimo entre chamadas, somando todos os workers.
  2. Uso >= 50% numa conta: espaçamento extra.
  3. Uso >= 75% numa conta, ou erro de limite: a conta DESCANSA (nenhuma
     chamada) pelo maior entre 300 s e o tempo que a Meta informou. Quem pedir
     dado nesse intervalo recebe MetaRateLimited na hora, sem tocar na Meta —
     as dashs servem o último dado salvo.
  4. Uso alto do app inteiro (x-app-usage) ou erro de limite do app (código 4):
     o descanso vale para todas as contas.

Nunca derruba uma chamada por problema próprio: se o arquivo de estado não
puder ser lido ou escrito, segue como se não houvesse restrição.
"""

import json
import os
import re
import tempfile
import threading
import time
from contextlib import contextmanager

try:
    import fcntl            # Linux (VPS). No Windows só vale a trava de thread.
except ImportError:          # pragma: no cover
    fcntl = None

STATE_PATH = os.path.join(tempfile.gettempdir(), 'meta_guard_state.json')
LOCK_PATH = STATE_PATH + '.lock'

MIN_INTERVAL = 0.5          # s entre chamadas, somando todos os workers
SLOW_USAGE = 50             # % — a partir daqui, espaçamento extra
SLOW_EXTRA = 2.0            # s extras entre chamadas
STOP_USAGE = 75             # % — a partir daqui, a conta descansa
STOP_SECONDS = 300          # descanso mínimo (= bloqueio do tier Limited)
USAGE_FRESH = 600           # s — leitura de uso mais velha que isso é ignorada

# Códigos de limite da Meta (rate limiting da Marketing API e da Graph API).
# 4 = app; 17 = usuário; 32 = página; 613 = conta/abuso;
# 80000-80014 = Business Use Case (insights, ads_management, catálogo...).
RATE_LIMIT_CODES = {4, 17, 32, 613, 80000, 80001, 80002, 80003, 80004,
                    80005, 80006, 80008, 80009, 80014}
APP_LEVEL_CODES = {4}

_ACT_RE = re.compile(r'act_(\d+)')
_thread_lock = threading.Lock()


class MetaRateLimited(Exception):
    """A conta (ou o app) está descansando — nenhuma chamada foi feita."""

    def __init__(self, seconds, account=None):
        self.seconds = int(max(seconds, 1))
        self.account = account
        minutos = max(1, round(self.seconds / 60))
        alvo = ' desta conta' if account else ''
        super().__init__(
            f'A Meta pediu uma pausa nas consultas{alvo}. '
            f'Tente de novo em ~{minutos} min.')


def normalize_account(account):
    """'act_123' | '123' | URL com act_123 → '123'. None se não der."""
    if not account:
        return None
    s = str(account)
    m = _ACT_RE.search(s)
    if m:
        return m.group(1)
    return s if s.isdigit() else None


def account_from_url(url):
    m = _ACT_RE.search(url or '')
    return m.group(1) if m else None


def is_rate_limit_error(code, message=''):
    try:
        code = int(code) if code is not None else None
    except (TypeError, ValueError):
        code = None
    return code in RATE_LIMIT_CODES or 'request limit' in (message or '').lower()


# ── Estado compartilhado ─────────────────────────────────────────────────────

@contextmanager
def _locked():
    with _thread_lock:
        fh = None
        if fcntl is not None:
            try:
                fh = open(LOCK_PATH, 'a+')
                fcntl.flock(fh, fcntl.LOCK_EX)
            except OSError:
                if fh:
                    fh.close()
                fh = None
        try:
            yield
        finally:
            if fh:
                try:
                    fcntl.flock(fh, fcntl.LOCK_UN)
                except OSError:
                    pass
                fh.close()


def _load():
    try:
        with open(STATE_PATH, encoding='utf-8') as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _save(state):
    tmp = f'{STATE_PATH}.{os.getpid()}.{threading.get_ident()}.tmp'
    try:
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(state, f)
        os.replace(tmp, STATE_PATH)
    except OSError:
        try:
            os.remove(tmp)
        except OSError:
            pass


def _remaining(state, account, now):
    """Segundos de descanso que faltam para o app e para a conta."""
    rem = float((state.get('app') or {}).get('until', 0) or 0) - now
    if account:
        acc = (state.get('acc') or {}).get(account) or {}
        rem = max(rem, float(acc.get('until', 0) or 0) - now)
    return rem


def _fresh_usage(state, account, now):
    best = 0
    app = state.get('app') or {}
    if now - float(app.get('at', 0) or 0) < USAGE_FRESH:
        best = max(best, int(app.get('pct', 0) or 0))
    if account:
        acc = (state.get('acc') or {}).get(account) or {}
        if now - float(acc.get('at', 0) or 0) < USAGE_FRESH:
            best = max(best, int(acc.get('pct', 0) or 0))
    return best


def blocked_for(account=None):
    """Segundos de descanso restantes (0 se liberado). Não reserva vez."""
    account = normalize_account(account)
    return max(0.0, _remaining(_load(), account, time.time()))


def acquire(account=None):
    """Reserva a vez da próxima chamada e espera por ela.

    Levanta MetaRateLimited, sem esperar, se a conta ou o app está em
    descanso. A reserva é feita sob a trava e a espera fora dela, para não
    segurar os outros processos.
    """
    account = normalize_account(account)
    with _locked():
        now = time.time()
        state = _load()
        rem = _remaining(state, account, now)
        if rem > 0:
            raise MetaRateLimited(rem, account)
        extra = SLOW_EXTRA if _fresh_usage(state, account, now) >= SLOW_USAGE else 0.0
        slot = max(now, float(state.get('last_call', 0) or 0) + MIN_INTERVAL + extra)
        state['last_call'] = slot
        _save(state)
    wait = slot - time.time()
    if wait > 0:
        time.sleep(wait)


# ── Leitura dos headers de uso ───────────────────────────────────────────────

def _json_header(headers, name):
    try:
        raw = headers.get(name) if headers is not None else None
        return json.loads(raw) if raw else None
    except (ValueError, TypeError, AttributeError):
        return None


def _pct(d, keys):
    best = 0
    for k in keys:
        try:
            best = max(best, int(float(d.get(k, 0) or 0)))
        except (TypeError, ValueError, AttributeError):
            pass
    return best


def parse_usage(headers, account=None):
    """Extrai uso dos headers da Meta.

    Retorna (app_pct, {conta: (pct, regain_s)}). regain_s vem de
    estimated_time_to_regain_access (minutos) ou reset_time_duration (s).
    """
    account = normalize_account(account)
    app_pct = 0
    accounts = {}

    def _put(acct, pct, regain=0):
        acct = normalize_account(acct)
        if not acct:
            return
        old_pct, old_regain = accounts.get(acct, (0, 0))
        accounts[acct] = (max(old_pct, pct), max(old_regain, regain))

    app = _json_header(headers, 'x-app-usage')
    if isinstance(app, dict):
        app_pct = max(app_pct, _pct(app, ('call_count', 'total_time', 'total_cputime')))

    buc = _json_header(headers, 'x-business-use-case-usage')
    if isinstance(buc, dict):
        for obj_id, entries in buc.items():
            for e in entries or []:
                if not isinstance(e, dict):
                    continue
                pct = _pct(e, ('call_count', 'total_time', 'total_cputime'))
                try:
                    regain = int(float(e.get('estimated_time_to_regain_access', 0) or 0)) * 60
                except (TypeError, ValueError):
                    regain = 0
                _put(obj_id, pct, regain)

    acc_usage = _json_header(headers, 'x-ad-account-usage')
    if isinstance(acc_usage, dict) and account:
        pct = _pct(acc_usage, ('acc_id_util_pct',))
        try:
            regain = int(float(acc_usage.get('reset_time_duration', 0) or 0))
        except (TypeError, ValueError):
            regain = 0
        _put(account, pct, regain if pct >= STOP_USAGE else 0)

    ins = _json_header(headers, 'x-fb-ads-insights-throttle')
    if isinstance(ins, dict):
        app_pct = max(app_pct, _pct(ins, ('app_id_util_pct',)))
        if account:
            _put(account, _pct(ins, ('acc_id_util_pct',)))

    return app_pct, accounts


def record(headers, account=None, error_code=None, error_message=''):
    """Registra o uso lido numa resposta e põe em descanso quem precisa.

    error_code: código de erro da Meta, se a resposta foi erro.
    Retorna o maior % de uso lido (para o api_call_logs).
    """
    account = normalize_account(account)
    app_pct, accounts = parse_usage(headers, account)
    rate_limited = error_code is not None and is_rate_limit_error(error_code, error_message)
    try:
        code_int = int(error_code) if error_code is not None else None
    except (TypeError, ValueError):
        code_int = None
    max_pct = max([app_pct] + [p for p, _ in accounts.values()])

    with _locked():
        now = time.time()
        state = _load()
        app = state.setdefault('app', {})
        acc_map = state.setdefault('acc', {})

        if app_pct:
            app.update(pct=app_pct, at=now)
        if app_pct >= STOP_USAGE:
            app['until'] = max(float(app.get('until', 0) or 0), now + STOP_SECONDS)
            print(f'🛑 Meta: uso do app em {app_pct}% — todas as contas descansam {STOP_SECONDS}s')

        for acct, (pct, regain) in accounts.items():
            entry = acc_map.setdefault(acct, {})
            entry.update(pct=pct, at=now)
            if pct >= STOP_USAGE or regain > 0:
                pausa = max(STOP_SECONDS, regain)
                entry['until'] = max(float(entry.get('until', 0) or 0), now + pausa)
                print(f'🛑 Meta: conta {acct} em {pct}% — descanso de {pausa}s')
            elif pct >= SLOW_USAGE:
                print(f'⚠️ Meta: conta {acct} em {pct}% — espaçamento extra de {SLOW_EXTRA}s')

        if rate_limited:
            regain = max([STOP_SECONDS] + [r for _, r in accounts.values()])
            if code_int in APP_LEVEL_CODES or not account:
                app['until'] = max(float(app.get('until', 0) or 0), now + regain)
                print(f'🛑 Meta: limite do app (code={error_code}) — tudo descansa {regain}s')
            else:
                entry = acc_map.setdefault(account, {})
                entry['until'] = max(float(entry.get('until', 0) or 0), now + regain)
                print(f'🛑 Meta: limite na conta {account} (code={error_code}) — descanso de {regain}s')

        # Limpeza: contas sem descanso e sem leitura recente saem do arquivo
        for acct in [a for a, e in acc_map.items()
                     if float(e.get('until', 0) or 0) < now
                     and now - float(e.get('at', 0) or 0) > 3 * USAGE_FRESH]:
            acc_map.pop(acct, None)
        _save(state)
    return max_pct


def allow_refresh(scope, cooldown=300):
    """Libera um "Atualizar" forçado por escopo no máximo a cada `cooldown` s.

    Os botões de atualizar das dashs públicas apagam o cache; sem isto, quem
    tem o link força a busca completa na Meta quantas vezes quiser.
    """
    with _locked():
        now = time.time()
        state = _load()
        ref = state.setdefault('refresh', {})
        if now - float(ref.get(scope, 0) or 0) < cooldown:
            return False
        ref[scope] = now
        for k in [k for k, t in ref.items() if now - float(t or 0) > 86400]:
            ref.pop(k, None)
        _save(state)
    return True
