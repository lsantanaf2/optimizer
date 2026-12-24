import os
import json
import time
import glob
import uuid
import requests
from modules.meta_client import GRAPH_BASE, meta_get
import tempfile
import queue
import threading
from datetime import datetime
from flask import (
    Flask, request, redirect, session, render_template,
    jsonify, Response, stream_with_context, url_for, copy_current_request_context
)
from dotenv import load_dotenv
from facebook_business.api import FacebookAdsApi
from facebook_business.adobjects.user import User
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.campaign import Campaign
from facebook_business.adobjects.adset import AdSet
from facebook_business.adobjects.business import Business
from meta_api import MetaUploader, GeoComplianceError

load_dotenv('notepad.env')

APP_ID = os.getenv('APP_ID')
APP_SECRET = os.getenv('APP_SECRET')
REDIRECT_URI = os.getenv('REDIRECT_URI', 'http://localhost:5000/callback')
TOKEN_FILE = 'token.json'

# ── Validação de variáveis obrigatórias ────────────────────────────────────────
_missing = [k for k, v in {'APP_ID': APP_ID, 'APP_SECRET': APP_SECRET}.items() if not v]
if _missing:
    print(f"🚨 ATENÇÃO: Variáveis de ambiente AUSENTES: {', '.join(_missing)}")
    print("   O login via Facebook NÃO funcionará até que estas variáveis sejam definidas.")
    print("   Use: docker run ... -e APP_ID=<valor> -e APP_SECRET=<valor> ...")

app = Flask(__name__, static_folder='static')
# Troca o template antigo pelo refeito para quem ligou a versão nova. Antes de
# qualquer uso do jinja_env, que é criado uma vez só.
from modules import visual_v2
app.jinja_environment = visual_v2.Ambiente
app.secret_key = os.getenv('FLASK_SECRET_KEY') or os.urandom(32)

# Cookie seguro, checagem de origem dos POSTs, cabeçalhos e limpeza de token
# nas respostas públicas (ver modules/seguranca.py).
from modules import seguranca
seguranca.instalar(app)

# ── Cache-busting para assets estáticos (hot-reload via ?v=VERSION) ────────────
# Flask por padrão envia Cache-Control: public, max-age=43200 (12h). Isso faz
# com que navegadores segurem CSS/JS antigos mesmo depois de novo deploy.
# Setamos max-age=0 para forçar revalidação; combinado com ?v={{ version }} nos
# templates, cada bump de VERSION invalida o cache imediatamente.
app.config['SEND_FILE_MAX_AGE_DEFAULT'] = 0

from modules.optimization import optimization_bp
app.register_blueprint(optimization_bp)

from modules.dash import dash_bp
app.register_blueprint(dash_bp)

from modules.anuncios import anuncios_bp
app.register_blueprint(anuncios_bp)

from modules.instagram_downloader import instagram_dl_bp
app.register_blueprint(instagram_dl_bp)

from modules.robo_meta import token_da_conta
from modules.auth import auth_bp, login_required, meta_required, barrar_cliente_wa, sessao_valida, so_whatsapp, token_meta_do_usuario, vigiar_origem
app.register_blueprint(auth_bp)

from modules.meta_compliance import compliance_bp
app.register_blueprint(compliance_bp)

from modules.hotmart_dash import hotmart_dash_bp
app.register_blueprint(hotmart_dash_bp)

from modules.lancamento_dash import lancamento_bp
app.register_blueprint(lancamento_bp)

from modules.perpetuo_dash import perpetuo_bp
app.register_blueprint(perpetuo_bp)

from modules.seguidores_dash import seguidores_bp
app.register_blueprint(seguidores_bp)

from modules.ecommerce_dash import ecommerce_bp
app.register_blueprint(ecommerce_bp)

from modules.conversas_dash import conversas_bp
app.register_blueprint(conversas_bp)
from modules.leads_dash import leads_bp
app.register_blueprint(leads_bp)

from modules.biblioteca import biblioteca_bp
app.register_blueprint(biblioteca_bp)

from modules.crm import crm_bp
app.register_blueprint(crm_bp)

from modules.visitor_api import visitor_api_bp
app.register_blueprint(visitor_api_bp)

app.register_blueprint(visual_v2.visual_bp)

from modules.lead_corretor import lead_corretor_bp
app.register_blueprint(lead_corretor_bp)

from modules.wa.rotas import wa_bp
app.register_blueprint(wa_bp)

from modules.database import init_db, close_db
from modules.account_settings import (
    get_or_create_imported_account,
    save_upload_assets,
    save_upload_history,
)

import atexit
atexit.register(close_db)

# O container nao tem /etc/mime.types, entao o Python cai no mapa embutido e
# devolve application/octet-stream para .webp. Registrar explicitamente faz o
# Flask servir os estaticos com o Content-Type certo.
import mimetypes
mimetypes.add_type('image/webp', '.webp')
mimetypes.add_type('image/avif', '.avif')

VERSION = "v3.2.1"

# ======================== STAGING DE UPLOAD (v2.11.0) ========================
# Desacoplamento: o Service Worker sobe cada arquivo UMA vez para a VPS (staging),
# e o request SSE de criação do anúncio só referencia o arquivo já salvo via stage_id.
# Elimina o transfer duplo (browser→VPS + VPS→Meta) dentro do mesmo request limitado
# pelo timeout do Gunicorn (300s) — que matava o worker em vídeos grandes (155-187MB).
STAGE_DIR = os.path.join(tempfile.gettempdir(), 'optimizer_stage')


def _sweep_stage_dir(max_age_seconds=6 * 3600):
    """Remove arquivos staged órfãos mais velhos que max_age_seconds."""
    try:
        now = time.time()
        for p in glob.glob(os.path.join(STAGE_DIR, '*')):
            try:
                if now - os.path.getmtime(p) > max_age_seconds:
                    os.remove(p)
            except OSError:
                pass
    except Exception:
        pass


def _resolve_stage(stage_id):
    """Resolve um stage_id para o caminho do arquivo no STAGE_DIR (ou None)."""
    if not stage_id:
        return None
    safe = os.path.basename(str(stage_id))  # anti path-traversal
    if not safe:
        return None
    matches = glob.glob(os.path.join(STAGE_DIR, f'{safe}__*'))
    return matches[0] if matches else None


@app.route('/sw.js')
def service_worker():
    """Serve o Service Worker no root scope (necessário para interceptar rotas)."""
    from flask import send_from_directory, make_response
    resp = make_response(send_from_directory('static', 'sw.js'))
    resp.headers['Content-Type'] = 'application/javascript'
    resp.headers['Service-Worker-Allowed'] = '/'
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate'
    return resp

_compliance_swept = False

@app.before_request
def ensure_db():
    """Inicializa pool de DB no primeiro request de cada worker.
    No primeiro request, roda o sweep de conformidade (Platform Terms 3.d.ii —
    retenção mínima de Platform Data) e migrações idempotentes leves."""
    global _compliance_swept
    init_db()
    if not _compliance_swept:
        _compliance_swept = True
        from modules.database import execute
        # Login depende destas colunas (segundo fator e sessão revogável):
        # bloco próprio para não ser pulado por falha nas outras migrações.
        # Ver database/migrations/2026-12-05-segundo-fator-e-sessao.sql.
        try:
            execute("""
                ALTER TABLE app_users
                    ADD COLUMN IF NOT EXISTS sessao_versao integer NOT NULL DEFAULT 1,
                    ADD COLUMN IF NOT EXISTS totp_segredo text,
                    ADD COLUMN IF NOT EXISTS totp_pendente text,
                    ADD COLUMN IF NOT EXISTS totp_ativado_em timestamptz,
                    ADD COLUMN IF NOT EXISTS totp_ultimo_passo bigint,
                    ADD COLUMN IF NOT EXISTS totp_recuperacao jsonb,
                    ADD COLUMN IF NOT EXISTS totp_falhas integer NOT NULL DEFAULT 0,
                    ADD COLUMN IF NOT EXISTS totp_bloqueado_ate timestamptz,
                    ADD COLUMN IF NOT EXISTS escopo text""")
        except Exception as e:
            print(f"🚨 Migração do segundo fator falhou — login vai quebrar: {e}")
        # Ver database/migrations/2026-12-24-sequencias-contas.sql.
        try:
            execute("ALTER TABLE app_users ADD COLUMN IF NOT EXISTS sequencias_contas jsonb NOT NULL DEFAULT '[]'::jsonb")
        except Exception as e:
            print(f"⚠️ Migração das sequências de contas falhou (não-fatal): {e}")
        # Migrações idempotentes (CREATE/ALTER IF NOT EXISTS — seguras em 4 workers)
        try:
            execute("""
                CREATE TABLE IF NOT EXISTS api_call_logs (
                    id BIGSERIAL PRIMARY KEY,
                    endpoint TEXT NOT NULL,
                    response_code INT,
                    usage_pct INT,
                    called_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )""")
            execute("CREATE INDEX IF NOT EXISTS idx_api_call_logs_called ON api_call_logs (called_at DESC)")
            execute("ALTER TABLE app_users ADD COLUMN IF NOT EXISTS meta_consent_at TIMESTAMPTZ")
            execute("""
                CREATE TABLE IF NOT EXISTS dash_snapshots (
                    slug TEXT NOT NULL,
                    endpoint TEXT NOT NULL,
                    period_key TEXT NOT NULL,
                    events JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (slug, endpoint, period_key)
                )""")
        except Exception as e:
            print(f"⚠️ Migração idempotente falhou (não-fatal): {e}")
        # Semanas encerradas de série diária da Meta (meta_client). Server-only:
        # RLS ligado, zero policies. Ver database/migrations/2026-12-05-meta-insights-cache.sql.
        try:
            execute("""
                CREATE TABLE IF NOT EXISTS meta_insights_cache (
                    cache_key TEXT PRIMARY KEY,
                    rows JSONB NOT NULL,
                    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    expires_at TIMESTAMPTZ NOT NULL
                )""")
            execute("ALTER TABLE meta_insights_cache ENABLE ROW LEVEL SECURITY")
            execute("CREATE INDEX IF NOT EXISTS idx_meta_insights_cache_expires ON meta_insights_cache (expires_at)")
        except Exception as e:
            print(f"⚠️ Migração idempotente falhou (não-fatal): {e}")
        # Estas três nasceram sem RLS (as outras já são criadas com ele).
        try:
            from modules.database import ligar_rls
            sem_rls = ligar_rls(('api_call_logs', 'dash_snapshots', 'crm_push_subs'))
            if sem_rls:
                print(f"⚠️ Tabelas sem RLS: {', '.join(sem_rls)}")
        except Exception as e:
            print(f"⚠️ Conferência de RLS falhou (não-fatal): {e}")
        # Token do robô da agência. Ver database/migrations/2026-12-12-meta-robo.sql.
        try:
            execute("""
                CREATE TABLE IF NOT EXISTS meta_robo (
                    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
                    access_token TEXT NOT NULL,
                    meta_user_id TEXT NOT NULL,
                    contas JSONB NOT NULL DEFAULT '{}'::jsonb,
                    escopos TEXT,
                    expires_at TIMESTAMPTZ,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )""")
            execute("ALTER TABLE meta_robo ENABLE ROW LEVEL SECURITY")
        except Exception as e:
            print(f"⚠️ Migração idempotente falhou (não-fatal): {e}")
        # Acesso de leitura ao Google Drive (Subir criativos). Server-only: RLS sem policies.
        # Ver database/migrations/2026-12-17-google-drive.sql.
        try:
            execute("""
                CREATE TABLE IF NOT EXISTS google_drive_tokens (
                    user_id UUID PRIMARY KEY REFERENCES app_users(id) ON DELETE CASCADE,
                    refresh_token TEXT NOT NULL,
                    email TEXT,
                    conectado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )""")
            execute("ALTER TABLE google_drive_tokens ENABLE ROW LEVEL SECURITY")
        except Exception as e:
            print(f"⚠️ Migração do Google Drive falhou (não-fatal): {e}")
        # WhatsApp oficial (tabelas wa_*). Ver database/migrations/2026-12-12-whatsapp.sql.
        try:
            from modules.wa import esquema as wa_esquema
            wa_esquema.garantir()
        except Exception as e:
            print(f"⚠️ Migração do WhatsApp falhou (não-fatal): {e}")
        # Sweep de retenção
        for label, sql in (
            ('tokens Meta expirados',
             "DELETE FROM user_meta_tokens WHERE expires_at IS NOT NULL AND expires_at < NOW()"),
            ('api_call_logs > 90 dias',
             "DELETE FROM api_call_logs WHERE called_at < NOW() - INTERVAL '90 days'"),
            ('upload_history > 90 dias',
             "DELETE FROM upload_history WHERE created_at < NOW() - INTERVAL '90 days'"),
            ('meta_insights_cache vencido há 7+ dias',
             "DELETE FROM meta_insights_cache WHERE expires_at < NOW() - INTERVAL '7 days'"),
        ):
            try:
                removed = execute(sql)
                if removed:
                    print(f"🧹 Sweep: {removed} registro(s) removido(s) — {label}.")
            except Exception as e:
                print(f"⚠️ Sweep '{label}' falhou (não-fatal): {e}")

@app.before_request
def barrar_sessao_sem_acesso():
    """Sessão inválida vira anônima: conta sem acesso liberado ou excluída,
    sessão de antes do segundo fator, revogada (troca de senha, "encerrar
    sessões") ou aberta há mais de 7 dias. Sessão que segue valendo passa
    pelo vigiar_origem: rede ou navegador novo nela gera alerta por push.

    Os decorators de login só olham session['user_id']; o cookie é assinado
    pelo FLASK_SECRET_KEY e não expira sozinho. Sem isto, quem se cadastrou
    enquanto o registro estava aberto continuaria entrando no CRM.
    Registrado depois de ensure_db: precisa do pool.
    """
    if session.get('user_id'):
        if not sessao_valida():
            session.clear()
        else:
            vigiar_origem()
            return barrar_cliente_wa()

@app.context_processor
def inject_version():
    return dict(version=VERSION, so_whatsapp=bool(session.get('user_id')) and so_whatsapp())

@app.after_request
def add_no_cache_headers(response):
    """
    Cache-busting em duas frentes:

    1. /static/* (CSS/JS/imagens) → no-cache + must-revalidate
       O browser sempre revalida com o servidor. Combinado com
       ?v={{ version }} nos templates, cada bump de VERSION invalida
       o cache imediatamente.

    2. HTML dinâmico (render_template) → no-cache também.
       Crítico: se o HTML ficar cacheado, o navegador nunca re-busca
       a página e continua apontando pra URLs de CSS antigas (sem o
       ?v= novo). Força HTML sempre fresco.

    Content-Type image/*, font/* e outros binários em /static/ já são
    cobertos pelo branch 1. Assets servidos por CDN externa (Google
    Fonts) não passam por aqui.
    """
    path = request.path or ''
    ctype = (response.headers.get('Content-Type') or '').lower()

    is_static = path.startswith('/static/')
    is_html = 'text/html' in ctype

    if is_static or is_html:
        response.headers['Cache-Control'] = 'no-cache, no-store, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'

    return response

# --- Funções auxiliares para persistência do token ---

def salvar_token(access_token):
    """Salva o access_token em um arquivo local."""
    with open(TOKEN_FILE, 'w') as f:
        json.dump({'access_token': access_token}, f)

def carregar_token():
    """Carrega o access_token do arquivo local, se existir."""
    if os.path.exists(TOKEN_FILE):
        with open(TOKEN_FILE, 'r') as f:
            data = json.load(f)
            return data.get('access_token')
    return None

_db_token_cache = {'token': None, 'at': 0.0}

def _token_from_db():
    """Fallback: token Meta válido mais recente do banco (decifrado).

    O token.json morre a cada rebuild do container (deploy) — antes disso,
    os dashboards públicos ficavam 503 até alguém reconectar o OAuth. O banco
    é a fonte durável: pega o token não-expirado atualizado mais recentemente.
    Cache de 60s em memória para não bater no banco a cada request de dash.
    """
    now = time.time()
    if _db_token_cache['token'] and now - _db_token_cache['at'] < 60:
        return _db_token_cache['token']
    try:
        from modules.database import fetch_one
        from modules.token_crypto import decrypt_token
        row = fetch_one(
            """SELECT access_token FROM user_meta_tokens
               WHERE expires_at IS NULL OR expires_at > NOW()
               ORDER BY updated_at DESC LIMIT 1"""
        )
        if row:
            token = decrypt_token(row['access_token'])
            _db_token_cache['token'] = token
            _db_token_cache['at'] = now
            return token
    except Exception as e:
        print(f"⚠️ [obter_token] fallback do banco falhou: {e}")
    return None

# Rotas que um visitante SEM login pode abrir usando o token Meta da agência:
# as dashboards de cliente, que validam ?t=. Fora daqui, sem login não há token.
#
# Antes o fallback valia para qualquer rota: anônimo listava as contas de
# anúncio de todos os clientes, abria o /dash admin com os links de todos e
# podia pausar campanha ou mudar orçamento via /api/account/<id>/entity/*.
_PREFIXOS_PUBLICOS_COM_TOKEN = ('/dash/', '/api/dash/')


def _rota_publica_com_token():
    return request.path.startswith(_PREFIXOS_PUBLICOS_COM_TOKEN)


def _conta_da_campanha():
    """Conta em uso nas rotas que só trazem o id da campanha ou da página."""
    if not session.get('user_id'):      # anônimo: nem lê o corpo do upload
        return None
    return request.form.get('account_id') or session.get('account_id')


def obter_token(conta=None):
    """Token Meta para o request atual.

    Conta atendida pelo robô da agência usa o token dele (modules/robo_meta).
    `conta` é a de anúncios que vai ser consultada; sem ela, vale a da URL.
    Logado: o do usuário no banco, senão o do arquivo, senão o mais recente,
    senão o do robô (Facebook conectado é opcional desde a v2.119.0).
    Anônimo: só nas rotas públicas acima.
    Nunca vai para a sessão: o cookie do Flask é assinado, não cifrado — quem
    pegasse o cookie leria o token, que funciona fora daqui por 60 dias.
    """
    if 'access_token' in session:          # cookie antigo com o token dentro
        session.pop('access_token')
    uid = session.get('user_id')
    if not uid:
        if not _rota_publica_com_token():
            return None
    robo = token_da_conta(conta or (request.view_args or {}).get('account_id'))
    if robo:
        return robo
    from modules.robo_meta import token_geral
    if not uid:
        return carregar_token() or _token_from_db() or token_geral()
    # Facebook conectado é opcional: sem ele, vale o robô (só as contas dele)
    return token_meta_do_usuario(uid) or carregar_token() or _token_from_db() or token_geral()

def inicializar_api(access_token):
    """Inicializa a API do Facebook com o token fornecido e a devolve.

    Passe o retorno em `api=` ao criar objetos do SDK: o padrão é global no
    processo, e outra thread pode trocá-lo pelo token de outra conta.
    """
    return FacebookAdsApi.init(APP_ID, APP_SECRET, access_token)

def limpar_token():
    """Remove o token da sessão e do arquivo."""
    session.pop('access_token', None)
    if os.path.exists(TOKEN_FILE):
        os.remove(TOKEN_FILE)

# --- Rotas ---
ACCOUNTS_CACHE = {} # Memory Cache { token: { 'time': 1234, 'accounts': [...] } }

@app.route('/')
@meta_required
def index():
    token = obter_token()
    if token:
        try:
            inicializar_api(token)
            nova = visual_v2.ligada()
            if not session.get('account_id'):
                return redirect(url_for('listar_contas', next='turbinada' if nova else None))
            if nova:
                return redirect(url_for('optimization.turbinada_page', account_id=session['account_id']))
            return redirect(url_for('listar_campanhas', account_id=session.get('account_id')))
        except Exception:
            limpar_token()
            return redirect(url_for('auth.connect_meta_page'))
    return redirect(url_for('auth.connect_meta_page'))

# Rotas legadas redirecionam para novo auth
@app.route('/login')
def pagina_login():
    return redirect(url_for('auth.login_page'))

@app.route('/callback')
def callback():
    # Delega para o handler do auth, sem redirect (preserva query params do Facebook)
    from modules.auth import meta_callback
    return meta_callback()

@app.route('/logout')
def logout():
    return redirect(url_for('auth.logout'))

# Telas que precisam de uma conta de anúncios: ?next= → (endpoint, nome no menu).
DESTINOS_DA_CONTA = {
    'criativos': ('listar_campanhas', 'Criativos'),
    'otimizar': ('optimization.otimizar_campanhas', 'Otimizar'),
    'turbinada': ('optimization.turbinada_page', 'Turbinada'),
    'anuncios': ('anuncios.anuncios_page', 'Anúncios'),
}


def _destino_da_conta():
    """Tela pedida antes de escolher a conta; sem ?next= válido, Criativos."""
    destino = request.args.get('next')
    return destino if destino in DESTINOS_DA_CONTA else 'criativos'


def _pagina_de_contas(contas):
    destino = _destino_da_conta()
    return render_template('accounts.html', accounts=contas, destino=destino,
                           destino_nome=DESTINOS_DA_CONTA[destino][1])


@app.route('/set_account/<account_id>')
def set_account(account_id):
    """Define a conta globalmente na sessão e abre a tela pedida em ?next=."""
    access_token = obter_token()
    if not access_token:
        return redirect(url_for('auth.login_page'))

    if not account_id.startswith('act_'):
        account_id = f"act_{account_id}"

    session['account_id'] = account_id

    # Busca o nome da conta para exibir no Top Bar
    try:
        api = inicializar_api(access_token)
        conta = AdAccount(account_id, api=api)
        info = conta.api_get(fields=['name'])
        session['account_name'] = info.get('name', 'Conta de Anúncios')
    except Exception as e:
        print(f"❌ Erro ao buscar nome da conta {account_id}: {e}")
        session['account_name'] = account_id

    # Squad 1.3 — persistir conta no banco
    user_id = session.get('user_id')
    if user_id:
        get_or_create_imported_account(user_id, account_id, session['account_name'])

    # Se for chamada AJAX, retorna JSON
    if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
        return jsonify({'success': True, 'account_id': account_id, 'account_name': session['account_name']})

    endpoint = DESTINOS_DA_CONTA[_destino_da_conta()][0]
    return redirect(url_for(endpoint, account_id=account_id))

def _com_contas_do_robo(contas, origem=None):
    """Soma às contas ativas do token pessoal as do robô que faltam nela."""
    from modules.robo_meta import contas_do_robo
    ids = {c['account_id'] for c in contas}
    for c in contas_do_robo('name,account_id,currency,account_status,business_name'):
        if c.get('account_status') == 1 and c['account_id'] not in ids:
            item = {'name': c.get('name'), 'account_id': c['account_id'], 'currency': c.get('currency'),
                    'business_name': c.get('business_name') or 'Robô da agência'}
            if origem:
                item['source'] = origem
            contas.append(item)
    return contas


@app.route('/api/accounts')
def listar_contas():
    token = obter_token()
    if not token:
        return redirect(url_for('auth.login_page'))
        
    # Check cache to prevent slow navigation (holds for 1 hour)
    if token in ACCOUNTS_CACHE:
        if time.time() - ACCOUNTS_CACHE[token]['time'] < 3600:
            return _pagina_de_contas(ACCOUNTS_CACHE[token]['accounts'])

    try:
        api = inicializar_api(token)
        me = User(fbid='me', api=api)
        # Fetch accounts directly from user context
        # Fields: name, id, currency, status, business info
        contas_raw = me.get_ad_accounts(
            fields=['name', 'account_id', 'currency', 'account_status', 'business_name'],
            params={'limit': 100}
        )

        contas = []
        # SDK handles pagination automatically when iterating
        for conta in contas_raw:
            # We list all accounts, let the template decide how to show non-active ones if needed
            # or filter here. The request didn't specify hiding inactive, but previous code did.
            # Let's keep showing only active (status=1) for cleaner UX, or maybe all?
            # User said "list accounts", passing extra fields. I'll stick to active for now to reduce noise,
            # but I'll store the object.
            
            # Status: 1=ACTIVE, 2=DISABLED, 3=UNSETTLED, 7=PENDING_RISK_REVIEW, etc.
            if conta.get('account_status') == 1: 
                contas.append({
                    'name': conta.get('name'),
                    'account_id': conta.get('account_id'),
                    'currency': conta.get('currency'),
                    'business_name': conta.get('business_name') or 'Conta Pessoal'
                })

        _com_contas_do_robo(contas)

        # Save to memory cache
        ACCOUNTS_CACHE[token] = {
            'time': time.time(),
            'accounts': contas
        }

        return _pagina_de_contas(contas)

    except Exception as e:
        print(f"❌ Error listing accounts: {e}")
        limpar_token()
        return redirect(url_for('index'))

@app.route('/api/accounts/saved')
def api_accounts_saved():
    """Retorna contas salvas no banco para o usuário logado (resposta imediata)."""
    from modules.database import fetch_all
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({'accounts': []})
    try:
        rows = fetch_all(
            "SELECT meta_account_id, account_name FROM imported_ad_accounts WHERE user_id = %s ORDER BY pinned_order, created_at DESC",
            (user_id,)
        )
        contas = [{'account_id': r['meta_account_id'], 'name': r['account_name'] or r['meta_account_id'], 'source': 'saved'} for r in (rows or [])]
        return jsonify({'accounts': contas})
    except Exception as e:
        return jsonify({'accounts': []})


@app.route('/api/accounts/json')
def api_accounts_json():
    """Retorna lista de contas da API Meta como JSON (pode ser lento)."""
    token = obter_token()
    if not token:
        return jsonify({'error': 'Not authenticated'}), 401

    # Usar cache se disponível
    if token in ACCOUNTS_CACHE:
        if time.time() - ACCOUNTS_CACHE[token]['time'] < 3600:
            return jsonify({'accounts': ACCOUNTS_CACHE[token]['accounts']})

    try:
        api = inicializar_api(token)
        me = User(fbid='me', api=api)
        contas_raw = me.get_ad_accounts(
            fields=['name', 'account_id', 'currency', 'account_status', 'business_name'],
            params={'limit': 100}
        )
        contas = []
        for conta in contas_raw:
            if conta.get('account_status') == 1:
                contas.append({
                    'name': conta.get('name'),
                    'account_id': conta.get('account_id'),
                    'currency': conta.get('currency'),
                    'business_name': conta.get('business_name') or 'Conta Pessoal',
                    'source': 'meta'
                })
        _com_contas_do_robo(contas, 'meta')
        ACCOUNTS_CACHE[token] = {'time': time.time(), 'accounts': contas}
        return jsonify({'accounts': contas})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/businesses')
def api_businesses():
    """Retorna lista de Business Portfolios (BMs) que o usuário tem acesso."""
    access_token = obter_token()
    if not access_token:
        return jsonify({'error': 'Não autenticado'}), 401
    
    try:
        api = inicializar_api(access_token)
        me = User(fbid='me', api=api)
        bms_raw = me.get_businesses(fields=['name', 'id'])
        
        bms = []
        for bm in bms_raw:
            bms.append({
                'id': bm.get('id'),
                'name': bm.get('name')
            })
        return jsonify({'businesses': bms})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/conta/<account_id>')
def listar_campanhas(account_id):
    """Renderiza a página de campanhas. Dados carregados via AJAX (lazy)."""
    if not account_id.startswith('act_'):
        account_id = f"act_{account_id}"
    access_token = obter_token()
    if not access_token:
        return redirect(url_for('index'))
    from modules.account_settings import usar_conta
    usar_conta(account_id)
    return render_template('campaigns.html', campaigns=[], account_id=account_id)

@app.route('/api/conta/<account_id>/campanhas')
def api_campanhas(account_id):
    """API: lista campanhas da conta. Parâmetros:
       - status: 'ACTIVE' (default) ou 'PAUSED' ou 'ACTIVE,PAUSED'
       - after: cursor para paginação (só para PAUSED)
       - limit: máximo de resultados (default 50)
    """
    if not account_id.startswith('act_'):
        account_id = f"act_{account_id}"
    access_token = obter_token()
    if not access_token:
        return jsonify({'error': 'Não autenticado'}), 401
    try:
        api = inicializar_api(access_token)

        # Aproveita para setar o nome da conta na sessão se ainda não foi feito
        if not session.get('account_name'):
            try:
                info = AdAccount(account_id, api=api).api_get(fields=['name'])
                session['account_name'] = info.get('name', account_id)
            except Exception:
                pass

        status_filter = request.args.get('status', 'ACTIVE')
        after_cursor = request.args.get('after', '')
        limit = min(int(request.args.get('limit', 50)), 200)

        statuses = [s.strip() for s in status_filter.split(',')]

        # Chamada direta (não o SDK) para controlar a paginação por cursor,
        # mas via meta_get: throttle, backoff e monitor de uso da API
        url = f"{GRAPH_BASE}/{account_id}/campaigns"
        params = {
            'access_token': access_token,
            'fields': 'id,name,objective,effective_status',
            'filtering': json.dumps([{'field': 'effective_status', 'operator': 'IN', 'value': statuses}]),
            'limit': limit,
        }
        if after_cursor:
            params['after'] = after_cursor

        body = meta_get(url, params)

        campanhas = []
        for c in body.get('data', []):
            campanhas.append({
                'id': c.get('id'),
                'name': c.get('name'),
                'objective': c.get('objective'),
                'status': c.get('effective_status', 'UNKNOWN')
            })

        # Cursor para próxima página
        paging = body.get('paging', {})
        next_cursor = paging.get('cursors', {}).get('after', '') if paging.get('next') else ''

        return jsonify({
            'campaigns': campanhas,
            'account_name': session.get('account_name', ''),
            'has_more': bool(next_cursor),
            'after': next_cursor,
        })
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({'error': str(e)}), 500

@app.route('/campanha/<campaign_id>/setup', methods=['GET'])
def setup_campanha(campaign_id):
    access_token = obter_token(_conta_da_campanha())
    if not access_token:
        return redirect('/')

    try:
        api = inicializar_api(access_token)
        account_id = session.get('account_id', '')

        # O SDK não passa pelo freio compartilhado: ao menos respeita o descanso
        from modules.meta_guard import blocked_for, MetaRateLimited
        restante = blocked_for(account_id)
        if restante:
            raise MetaRateLimited(restante, account_id)

        campanha = Campaign(campaign_id, api=api)
        campanha_info = campanha.api_get(fields=['name'])
        campaign_name = campanha_info.get('name', campaign_id)

        adsets_data = campanha.get_ad_sets(
            fields=['id', 'name', 'effective_status']
        )
        adsets = [{'id': a.get('id'), 'name': a.get('name'), 'status': a.get('effective_status', '')} for a in adsets_data]

        return render_template(
            'setup.html',
            campaign_id=campaign_id,
            campaign_name=campaign_name,
            account_id=account_id,
            adsets=adsets
        )

    except Exception as e:
        err_str = str(e)
        from html import escape as _h
        from modules.meta_guard import MetaRateLimited as _Pausa
        if (isinstance(e, _Pausa) or 'User request limit reached' in err_str
                or 'error_subcode": 2446079' in err_str or 'code": 17' in err_str):
            return (
                "<div style='font-family:sans-serif;padding:40px;max-width:600px;margin:40px auto;"
                "background:#1a1a2e;color:#e0e0e0;border-radius:12px;border:1px solid #ff6b35;'>"
                "<h2 style='color:#ff6b35'>⚠️ Limite de Requisições da Meta</h2>"
                "<p>A conta de anúncios atingiu o limite temporário de chamadas à API do Facebook.</p>"
                "<p style='color:#aaa;font-size:0.9em'>Isso não é um erro do sistema — é uma proteção automática da Meta.</p>"
                "<p><strong>O que fazer:</strong> Aguarde <strong>15 a 30 minutos</strong> e tente novamente.</p>"
                f"<a href='/campanha/{_h(campaign_id)}/setup' style='display:inline-block;margin-top:16px;"
                "padding:10px 20px;background:#ff6b35;color:#fff;border-radius:8px;text-decoration:none;'>"
                "🔄 Tentar novamente</a>&nbsp;&nbsp;"
                "<a href='/' style='display:inline-block;margin-top:16px;padding:10px 20px;"
                "background:#333;color:#fff;border-radius:8px;text-decoration:none;'>← Voltar</a>"
                "</div>"
            )
        # A mensagem da Meta repete o id que veio na URL: escapar, senão um
        # link com <script> no lugar do id roda na sessão de quem abrir.
        return f"Erro ao carregar setup: {_h(err_str)}<br><a href='/'>Voltar</a>"

# ======================== API: IDENTITY & TRACKING ========================

@app.route('/api/conta/<account_id>/identity')
def api_identity(account_id):
    """Endpoint combinado: páginas + instagrams + pixels em 1 chamada."""
    access_token = obter_token()
    if not access_token: return jsonify({'error': 'Not authenticated'}), 401
    try:
        if not account_id.startswith('act_'): account_id = f'act_{account_id}'
        inicializar_api(access_token)
        
        uploader = MetaUploader(account_id, access_token, APP_ID, APP_SECRET)
        data = uploader.get_identity_data()
        return jsonify(data)
    except Exception as e:
        print(f"❌ Error fetching identity: {e}")
        return jsonify({'error': str(e)}), 500

# ======================== API: SAVED ASSETS / PRESETS ========================

@app.route('/api/conta/<account_id>/saved-assets')
def api_saved_assets(account_id):
    """Retorna saved_assets para o setup pré-preencher."""
    from modules.account_settings import get_settings_for_setup
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({}), 401
    return jsonify(get_settings_for_setup(user_id, account_id))


@app.route('/api/conta/<account_id>/save-asset', methods=['POST'])
def api_save_asset(account_id):
    """Salva/favorita um asset individual."""
    from modules.account_settings import save_single_asset
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401
    data = request.get_json() or {}
    ok = save_single_asset(
        user_id, account_id,
        asset_type=data.get('asset_type'),
        key_field=data.get('key_field'),
        value=data.get('value'),
        extra=data.get('extra')
    )
    return jsonify({'success': ok})


@app.route('/api/conta/<account_id>/remove-asset', methods=['POST'])
def api_remove_asset(account_id):
    """Remove um asset dos salvos."""
    from modules.account_settings import remove_single_asset
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401
    data = request.get_json() or {}
    ok = remove_single_asset(
        user_id, account_id,
        asset_type=data.get('asset_type'),
        key_field=data.get('key_field'),
        value=data.get('value')
    )
    return jsonify({'success': ok})



@app.route('/api/conta/<account_id>/save-cac', methods=['POST'])
def api_save_cac(account_id):
    """Salva o CAC ideal da conta."""
    from modules.account_settings import save_cac_target
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401
    data = request.get_json() or {}
    cac = data.get('cac_target_value')
    ok = save_cac_target(user_id, account_id, float(cac) if cac else None)
    return jsonify({'success': ok})


# ======================== GOOGLE ADS INTEGRATION ========================

@app.route('/api/google-ads/status')
def api_google_ads_status():
    """Retorna status da integração Google Ads para o frontend."""
    from modules.google_ads import is_google_ads_configured, get_google_ads_config_from_db
    user_id = session.get('user_id')
    account_id = session.get('account_id', '')
    configured = is_google_ads_configured()
    connected = False
    customer_id = None
    if configured and user_id:
        ga_config = get_google_ads_config_from_db(user_id, account_id)
        if ga_config and ga_config.get('refresh_token'):
            connected = True
            customer_id = ga_config.get('customer_id')
    return jsonify({
        'configured': configured,
        'connected': connected,
        'customer_id': customer_id,
    })


@app.route('/auth/google-ads')
def google_ads_auth():
    """Redireciona para consent screen do Google para conectar Google Ads."""
    from modules.google_ads import get_google_ads_auth_url, is_google_ads_configured
    from modules.auth import oauth_state
    if not session.get('user_id'):
        return redirect(url_for('auth.login_page'))
    if not is_google_ads_configured():
        return jsonify({'error': 'Google Ads não configurado no servidor'}), 400
    # Guarda de onde veio (opcional): /auth/google-ads?from=test → volta para /google-ads/test
    session['ga_return_to'] = request.args.get('from', '')
    # state = nonce anti-CSRF + account_id (que já viajava no state antes)
    url = get_google_ads_auth_url(state=oauth_state('google', session.get('account_id', '')))
    if not url:
        return jsonify({'error': 'Erro ao gerar URL de autenticação'}), 500
    return redirect(url)


@app.route('/auth/google-drive')
def google_drive_auth():
    """Conecta o Google Drive (só leitura) para Subir criativos."""
    from modules import google_drive
    from modules.auth import oauth_state
    if not session.get('user_id'):
        return redirect(url_for('auth.login_page'))
    if not google_drive.configurado():
        return "Login do Google não configurado no servidor.", 400
    return redirect(google_drive.url_de_login(oauth_state('drive')))


def _google_drive_callback(code, error):
    """Volta do login do Drive. Usa o mesmo endereço do Google Ads (já cadastrado no Google)."""
    from modules import google_drive
    if error or not code:
        return redirect('/subir-criativos?drive=cancelado')
    try:
        google_drive.concluir_login(session['user_id'], code)
    except google_drive.ErroDrive as e:
        from html import escape as _h
        return (f"<p>{_h(str(e))}</p><p><a href='/subir-criativos'>← voltar</a></p>"), 400
    return redirect('/subir-criativos?drive=conectado')


@app.route('/callback/google-ads')
def google_ads_callback():
    """Callback OAuth do Google Ads — troca code por tokens e salva.

    Também recebe a volta do login do Google Drive: o state diz qual dos dois."""
    from modules.google_ads import (
        exchange_google_ads_code, list_accessible_customers,
        save_google_ads_config
    )

    from modules.auth import oauth_state_confere
    code = request.args.get('code')
    error = request.args.get('error')

    if oauth_state_confere('login', request.args.get('state', '')) is not None:
        from modules.auth import google_login_callback
        return google_login_callback(code, error)
    if session.get('user_id') and oauth_state_confere('drive', request.args.get('state', '')) is not None:
        return _google_drive_callback(code, error)

    if error:
        return "Erro na autorização Google.", 400
    if not code:
        return "Código de autorização não recebido", 400
    if not session.get('user_id'):
        return "Sessão expirada — faça login novamente", 401
    state_account_id = oauth_state_confere('google', request.args.get('state', ''))
    if state_account_id is None:
        return "Autorização expirada ou inválida. Tente conectar de novo.", 400

    tokens = exchange_google_ads_code(code)
    if not tokens:
        return "Erro ao trocar código por tokens", 500
    if tokens.get('error'):
        from html import escape as _h
        return (f"<h2>Erro ao trocar código por tokens</h2>"
                f"<p><b>Status HTTP:</b> {_h(str(tokens.get('status')))}</p>"
                f"<p><b>Redirect URI enviado:</b> {_h(str(tokens.get('redirect_uri_usado')))}</p>"
                f"<p><b>Resposta do Google:</b></p>"
                f"<pre style='background:#f4f4f4;padding:12px;border-radius:6px;'>"
                f"{_h(str(tokens.get('body')))}</pre>"
                f"<p><a href='/auth/account/profile'>← voltar</a></p>"), 500

    # Listar contas acessíveis para auto-selecionar
    customers = list_accessible_customers(tokens['access_token'])

    user_id = session.get('user_id')
    account_id = state_account_id or session.get('account_id', '')

    if not user_id:
        return "Sessão expirada — faça login novamente", 401

    # Salvar config com primeiro customer (usuário pode trocar depois)
    config = {
        'access_token':  tokens['access_token'],
        'refresh_token': tokens['refresh_token'],
        'expires_at':    tokens['expires_at'],
        'customer_id':   customers[0] if customers else '',
        'all_customers': customers,
        'connected_at':  datetime.now().isoformat(),
    }
    save_google_ads_config(user_id, account_id, config)

    # Redirecionar conforme origem (test page ou perfil — o /cruzamento saiu)
    return_to = session.pop('ga_return_to', '') or ''
    if return_to == 'test':
        return redirect('/google-ads/test')
    return redirect('/auth/account/profile')


@app.route('/api/google-ads/disconnect', methods=['POST'])
def api_google_ads_disconnect():
    """Desconecta Google Ads (remove tokens do banco)."""
    from modules.google_ads import save_google_ads_config
    user_id = session.get('user_id')
    account_id = session.get('account_id', '')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401
    save_google_ads_config(user_id, account_id, {})
    return jsonify({'success': True})


@app.route('/api/google-ads/select-customer', methods=['POST'])
def api_google_ads_select_customer():
    """Seleciona qual customer ID (conta Google Ads) usar."""
    from modules.google_ads import get_google_ads_config_from_db, save_google_ads_config
    user_id = session.get('user_id')
    account_id = session.get('account_id', '')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401
    data = request.get_json() or {}
    customer_id = data.get('customer_id', '')
    if not customer_id:
        return jsonify({'error': 'customer_id obrigatório'}), 400
    ga_config = get_google_ads_config_from_db(user_id, account_id)
    if not ga_config:
        return jsonify({'error': 'Google Ads não conectado'}), 400
    ga_config['customer_id'] = customer_id
    save_google_ads_config(user_id, account_id, ga_config)
    return jsonify({'success': True, 'customer_id': customer_id})


@app.route('/google-ads/test')
def google_ads_test_page():
    """Página de teste da integração Google Ads — lista contas e campanhas."""
    user_id = session.get('user_id')
    if not user_id:
        return redirect('/login')
    return render_template('google_ads_test.html')


@app.route('/api/google-ads/customers')
def api_google_ads_customers():
    """Retorna a lista de customer IDs acessíveis + o selecionado atualmente."""
    from modules.google_ads import (
        get_google_ads_config_from_db, _get_valid_token,
        list_accessible_customers, save_google_ads_config
    )
    user_id = session.get('user_id')
    account_id = session.get('account_id', '')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401

    ga_config = get_google_ads_config_from_db(user_id, account_id)
    if not ga_config:
        return jsonify({'error': 'Google Ads não conectado'}), 400

    access_token, updated_config = _get_valid_token(ga_config)
    if not access_token:
        return jsonify({'error': 'Token Google Ads inválido — reconecte'}), 400

    # Se token foi renovado, salva no banco
    if updated_config and updated_config != ga_config:
        updated_config['customer_id'] = ga_config.get('customer_id', '')
        updated_config['all_customers'] = ga_config.get('all_customers', [])
        save_google_ads_config(user_id, account_id, updated_config)
        ga_config = updated_config

    customers = list_accessible_customers(access_token)
    return jsonify({
        'customers':    customers,
        'selected':     ga_config.get('customer_id', ''),
        'login_cid':    os.getenv('GOOGLE_ADS_LOGIN_CUSTOMER_ID', ''),
    })


@app.route('/api/google-ads/campaigns')
def api_google_ads_campaigns():
    """Lista as campanhas do customer_id selecionado (ou do passado via ?customer_id=...)."""
    from modules.google_ads import (
        get_google_ads_config_from_db, _get_valid_token,
        fetch_google_ads_campaigns, save_google_ads_config
    )
    user_id = session.get('user_id')
    account_id = session.get('account_id', '')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401

    ga_config = get_google_ads_config_from_db(user_id, account_id)
    if not ga_config:
        return jsonify({'error': 'Google Ads não conectado'}), 400

    access_token, updated_config = _get_valid_token(ga_config)
    if not access_token:
        return jsonify({'error': 'Token inválido — reconecte'}), 400

    if updated_config and updated_config != ga_config:
        updated_config['customer_id'] = ga_config.get('customer_id', '')
        updated_config['all_customers'] = ga_config.get('all_customers', [])
        save_google_ads_config(user_id, account_id, updated_config)
        ga_config = updated_config

    customer_id = request.args.get('customer_id') or ga_config.get('customer_id', '')
    if not customer_id:
        return jsonify({'error': 'Nenhum customer_id selecionado'}), 400

    campaigns = fetch_google_ads_campaigns(access_token, customer_id)
    return jsonify({'customer_id': customer_id, 'campaigns': campaigns, 'count': len(campaigns)})


# ======================== GOOGLE ADS — SHEETS FALLBACK ========================

def _fetch_vinci_sheet(since_dt=None, until_dt=None):
    """
    Busca e agrega dados do Google Ads (planilha pública VINCI).
    Retorna dict: {'campaigns': [...], 'totals': {'spend','conversions','clicks'}, 'error': str|None}
    Função reutilizada pelos endpoints de Google Ads Sheets e Consolidado.
    """
    import requests as _req
    import csv
    import io

    SHEET_ID  = os.getenv('GOOGLE_ADS_SHEET_ID', '1vhctrrIBQujABaD0VROW8dNHuZIqA-MIX8ESZC77tLg')
    SHEET_GID = os.getenv('GOOGLE_ADS_SHEET_GID', '2054617579')
    FILTER_KW = 'VINCI'

    url = f'https://docs.google.com/spreadsheets/d/{SHEET_ID}/gviz/tq?tqx=out:csv&gid={SHEET_GID}'
    try:
        resp = _req.get(url, timeout=10)
        resp.raise_for_status()
    except Exception as e:
        return {'campaigns': [], 'totals': {'spend': 0.0, 'conversions': 0.0, 'clicks': 0},
                'error': f'Erro ao buscar Sheets: {str(e)}'}

    def parse_num(s):
        if not s:
            return 0.0
        s = s.strip().replace('%', '')
        if ',' in s and '.' in s:
            s = s.replace('.', '').replace(',', '.')
        elif ',' in s:
            s = s.replace(',', '.')
        try:
            return float(s)
        except ValueError:
            return 0.0

    reader = csv.DictReader(io.StringIO(resp.text))
    campaigns = {}
    headers_map = {}

    for row in reader:
        if not headers_map:
            for k in row.keys():
                kl = k.lower()
                if 'date' in kl or 'data' in kl:
                    headers_map['date'] = k
                elif 'campaign' in kl or 'campanha' in kl:
                    headers_map['campaign'] = k
                elif 'cost' in kl or 'custo' in kl or 'spend' in kl or 'gasto' in kl:
                    headers_map['cost'] = k
                elif 'conversion' in kl or 'conversao' in kl or 'conversão' in kl:
                    headers_map['conversions'] = k
                elif 'click' in kl or 'clique' in kl:
                    headers_map['clicks'] = k
                elif 'ctr' in kl:
                    headers_map['ctr'] = k

        date_col     = headers_map.get('date', 'Date (Segment)')
        campaign_col = headers_map.get('campaign', 'Campaign Name')
        cost_col     = headers_map.get('cost', 'Cost')
        conv_col     = headers_map.get('conversions', 'Conversions')
        clicks_col   = headers_map.get('clicks', 'Clicks')
        ctr_col      = headers_map.get('ctr', 'CTR')

        name = row.get(campaign_col, '').strip()
        if FILTER_KW.upper() not in name.upper():
            continue

        date_str = row.get(date_col, '').strip()
        if (since_dt or until_dt) and date_str:
            try:
                row_dt = datetime.strptime(date_str, '%d/%m/%Y').date()
                if since_dt and row_dt < since_dt:
                    continue
                if until_dt and row_dt > until_dt:
                    continue
            except ValueError:
                pass

        spend       = parse_num(row.get(cost_col, '0'))
        conversions = parse_num(row.get(conv_col, '0'))
        clicks      = int(parse_num(row.get(clicks_col, '0')))
        ctr_raw     = parse_num(row.get(ctr_col, '0'))

        if name not in campaigns:
            campaigns[name] = {'campaign_name': name, 'spend': 0.0, 'conversions': 0.0,
                               'clicks': 0, 'ctr_sum': 0.0, 'days': 0}
        campaigns[name]['spend']       += spend
        campaigns[name]['conversions'] += conversions
        campaigns[name]['clicks']      += clicks
        campaigns[name]['ctr_sum']     += ctr_raw
        campaigns[name]['days']        += 1

    result = []
    total_spend = total_conv = 0.0
    total_clicks = 0
    for c in campaigns.values():
        days = c['days'] or 1
        cpc  = c['spend'] / c['clicks']      if c['clicks'] > 0      else 0
        cpa  = c['spend'] / c['conversions'] if c['conversions'] > 0 else 0
        ctr  = c['ctr_sum'] / days
        result.append({
            'campaign_name': c['campaign_name'],
            'spend':         round(c['spend'], 2),
            'conversions':   round(c['conversions'], 2),
            'clicks':        c['clicks'],
            'ctr':           round(ctr, 2),
            'cpc':           round(cpc, 2),
            'cpa':           round(cpa, 2),
        })
        total_spend  += c['spend']
        total_conv   += c['conversions']
        total_clicks += c['clicks']

    result.sort(key=lambda x: x['spend'], reverse=True)
    return {
        'campaigns': result,
        'totals': {
            'spend':       round(total_spend, 2),
            'conversions': round(total_conv, 2),
            'clicks':      total_clicks,
        },
        'error': None,
    }


# ======================== GOOGLE DRIVE ========================

@app.route('/api/drive/list_folder', methods=['POST'])
def api_drive_list_folder():
    """Lista arquivos de uma pasta do Drive e faz o pareamento automático."""
    from meta_api import list_drive_folder
    if not session.get('user_id'):
        return jsonify({'error': 'não autenticado'}), 401
    data = request.get_json(silent=True) or {}
    folder_url = data.get('url')
    if not folder_url:
        return jsonify({'error': 'URL da pasta não fornecida'}), 400

    res = list_drive_folder(folder_url)
    if 'error' in res:
        return jsonify({'error': res['error']}), 500

    files = res.get('files', [])
    
    # Lógica de Pareamento
    # Arquivos: "Anuncio1_FEED.mp4", "Anuncio1_REELS.mp4"
    pares = {} # { prefixo: {feed_url, reels_url, nome} }
    
    for f in files:
        name = f['name']
        f_id = f['id']
        direct_url = f"https://drive.google.com/uc?export=download&id={f_id}"
        
        # Tenta identificar sufixos
        clean_name = os.path.splitext(name)[0].upper()
        
        if '_FEED' in clean_name:
            prefix = clean_name.split('_FEED')[0]
            if prefix not in pares: pares[prefix] = {'nome': prefix}
            pares[prefix]['feed_url'] = direct_url
            pares[prefix]['feed_name'] = name
        elif '_REELS' in clean_name:
            prefix = clean_name.split('_REELS')[0]
            if prefix not in pares: pares[prefix] = {'nome': prefix}
            pares[prefix]['reels_url'] = direct_url
            pares[prefix]['reels_name'] = name
        elif '_STORIES' in clean_name: # Fallback para stories
            prefix = clean_name.split('_STORIES')[0]
            if prefix not in pares: pares[prefix] = {'nome': prefix}
            pares[prefix]['reels_url'] = direct_url
            pares[prefix]['reels_name'] = name

    # Converter para lista e filtrar apenas os que tem pelo menos um dos dois
    resultado = [v for v in pares.values() if 'feed_url' in v or 'reels_url' in v]
    
    return jsonify({'pares': resultado})

@app.route('/api/pagina/<page_id>/leadgen_forms')
def api_leadgen_forms(page_id):
    """Busca formulários de lead de uma página."""
    access_token = obter_token(_conta_da_campanha())
    if not access_token: return jsonify({'error': 'Not authenticated'}), 401
    try:
        account_id = session.get('account_id', '')
        uploader = MetaUploader(account_id, access_token, APP_ID, APP_SECRET)
        forms = uploader.get_leadgen_forms(page_id)
        return jsonify({'forms': forms})
    except Exception as e:
        print(f"❌ Error fetching lead forms: {e}")
        return jsonify({'error': str(e)}), 500

# ======================== API: HISTÓRICO ========================

@app.route('/api/campanha/<campaign_id>/historico_textos')
def historico_textos(campaign_id):
    """Busca criativos recentes da campanha e retorna URLs, UTMs, textos e títulos únicos."""
    access_token = obter_token(_conta_da_campanha())
    if not access_token:
        return jsonify({'error': 'Não autenticado'}), 401

    try:
        api = inicializar_api(access_token)

        campanha = Campaign(campaign_id, api=api)
        ads = campanha.get_ads(
            fields=['creative{effective_object_story_spec,url_tags,name,body,title,link_url,asset_feed_spec}'],
            params={'limit': 50}
        )

        urls, utms, textos, titulos = set(), set(), set(), set()

        for ad in ads:
            creative = ad.get('creative', {})

            link_url = creative.get('link_url')
            if link_url:
                if '?' in link_url:
                    base_url, query = link_url.split('?', 1)
                    urls.add(base_url)
                    utms.add(query)
                else:
                    urls.add(link_url)

            url_tags = creative.get('url_tags')
            if url_tags:
                utms.add(url_tags)

            body = creative.get('body')
            if body:
                textos.add(body)

            title = creative.get('title')
            if title:
                titulos.add(title)

            asset_feed = creative.get('asset_feed_spec', {})
            if asset_feed:
                for b in asset_feed.get('bodies', []):
                    if b.get('text'):
                        textos.add(b['text'])
                for t in asset_feed.get('titles', []):
                    if t.get('text'):
                        titulos.add(t['text'])
                for lu in asset_feed.get('link_urls', []):
                    if lu.get('website_url'):
                        u = lu['website_url']
                        if '?' in u:
                            base, q = u.split('?', 1)
                            urls.add(base)
                            utms.add(q)
                        else:
                            urls.add(u)

            story_spec = creative.get('effective_object_story_spec', {})
            if story_spec:
                ld = story_spec.get('link_data', {})
                if ld:
                    if ld.get('link'):
                        lk = ld['link']
                        if '?' in lk:
                            base, q = lk.split('?', 1)
                            urls.add(base)
                            utms.add(q)
                        else:
                            urls.add(lk)
                    if ld.get('message'):
                        textos.add(ld['message'])
                    if ld.get('name'):
                        titulos.add(ld['name'])

                vd = story_spec.get('video_data', {})
                if vd:
                    if vd.get('message'):
                        textos.add(vd['message'])
                    if vd.get('title'):
                        titulos.add(vd['title'])

        return jsonify({
            'urls': sorted(urls),
            'utms': sorted(utms),
            'textos': sorted(textos),
            'titulos': sorted(titulos),
        })

    except Exception as e:
        return jsonify({'error': str(e)}), 500


# ======================== UPLOAD: STAGING (v2.11.0) ========================

@app.route('/campanha/<campaign_id>/upload/stage', methods=['POST'])
def upload_stage(campaign_id):
    """Recebe UM arquivo do Service Worker e persiste no STAGE_DIR.
    Retorna um stage_id que o request SSE de criação usa para referenciar
    o arquivo já salvo — evitando o transfer duplo no mesmo request."""
    access_token = obter_token(_conta_da_campanha())
    if not access_token:
        return jsonify({'success': False, 'error': 'Não autenticado'}), 401

    if 'file' not in request.files:
        return jsonify({'success': False, 'error': 'Nenhum arquivo enviado'}), 400
    f = request.files['file']
    if not f.filename:
        return jsonify({'success': False, 'error': 'Arquivo vazio'}), 400

    try:
        os.makedirs(STAGE_DIR, exist_ok=True)
        _sweep_stage_dir()  # limpa órfãos antigos a cada novo staging
        stage_id = uuid.uuid4().hex
        safe_name = os.path.basename(f.filename) or 'media'
        dest = os.path.join(STAGE_DIR, f'{stage_id}__{safe_name}')
        f.save(dest)
        size_kb = os.path.getsize(dest) / 1024
        print(f"📥 [STAGE] {dest} ({size_kb:.0f} KB)")
        return jsonify({'success': True, 'stage_id': stage_id, 'filename': safe_name})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


# ======================== UPLOAD: ESTADO DURÁVEL (v2.12.0) ========================
# Desacoplamento do job da conexão HTTP. O POST /upload/start inicia a thread e
# devolve job_id NA HORA; a thread grava progresso + ad_id num arquivo de estado
# no STAGE_DIR (cross-worker, sobrevive à morte do Service Worker). O cliente faz
# polling curto em /upload/status/<job_id> — requests de ~1s que não dependem de
# manter conexão por minutos (o que o Chrome matava ao terminar o SW no meio do
# lote). Idempotência por job_key impede recriar anúncio em retry.

def _job_path(job_id):
    safe = os.path.basename(str(job_id))
    return os.path.join(STAGE_DIR, f'job_{safe}.json')


def _job_read(job_id):
    try:
        with open(_job_path(job_id), 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return None


def _job_write(job_id, data):
    """Escrita atômica (tmp + os.replace) — o poller nunca lê arquivo pela metade."""
    try:
        os.makedirs(STAGE_DIR, exist_ok=True)
        path = _job_path(job_id)
        tmp = f'{path}.{uuid.uuid4().hex}.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except Exception as e:
        print(f"⚠️ _job_write falhou ({job_id}): {e}")


def _make_job_emit(job_id):
    """Cria uma função emit() que persiste cada evento no arquivo de estado do job.
    Substitui o msg_queue do SSE — mas o core de upload é o mesmo."""
    state = {
        'job_id': job_id, 'status': 'running', 'percent': 5,
        'message': '🚀 Iniciando...', 'ad_id': None, 'error': None,
        'geo': None, 'logs': [],
        'started_at': time.time(), 'updated_at': time.time(),
    }
    _job_write(job_id, state)
    lock = threading.Lock()

    def emit(etype, **kw):
        with lock:
            state['updated_at'] = time.time()  # heartbeat (detecta thread morta)
            if etype == 'log':
                msg = kw.get('message')
                if msg:
                    state['logs'].append(msg)
            elif etype == 'progress':
                if 'percent' in kw:
                    state['percent'] = kw['percent']
                if kw.get('message'):
                    state['message'] = kw['message']
                    state['logs'].append(kw['message'])
            elif etype == 'done':
                state['status'] = 'done'
                state['percent'] = 100
                state['ad_id'] = kw.get('ad_id')
                state['message'] = kw.get('message')
                if kw.get('logs'):
                    state['logs'] = kw['logs']
            elif etype == 'error':
                state['status'] = 'error'
                state['error'] = kw.get('message')
                if kw.get('logs'):
                    state['logs'] = kw['logs']
            elif etype == 'geo_compliance_error':
                state['status'] = 'error'
                state['error'] = kw.get('message')
                state['geo'] = {
                    'country_code': kw.get('country_code'),
                    'country_name': kw.get('country_name'),
                }
            # cap de logs para não inflar o arquivo
            if len(state['logs']) > 800:
                state['logs'] = state['logs'][-800:]
            _job_write(job_id, dict(state))
    return emit


# ======================== UPLOAD: PARSE + CORE COMPARTILHADOS ========================

def _parse_upload_params(campaign_id, access_token):
    """Extrai todos os campos do request (form+files) ANTES da thread.
    Retorna (params_dict, None) em sucesso ou (None, (response, status)) em erro."""
    # v2.7.1: Fila multi-conta — cada item envia seu próprio account_id (fallback para session)
    account_id = (request.form.get('account_id') or session.get('account_id', '') or '').strip()
    if account_id and not account_id.startswith('act_'):
        account_id = f'act_{account_id}'
    user_id = session.get('user_id')
    page_id = request.form.get('page_id')
    instagram_actor_id = request.form.get('instagram_actor_id') or None
    pixel_id = request.form.get('pixel_id') or None
    estrategia = request.form.get('estrategia')
    destino = request.form.get('destino_conjunto', '')
    adset_existente = request.form.get('adset_existente', '')
    adset_modelo = request.form.get('adset_modelo', '')
    ad_name = request.form.get('ad_name', 'Anúncio sem nome')
    ad_status = request.form.get('ad_status', 'PAUSED').upper()
    if ad_status not in ('ACTIVE', 'PAUSED'):
        ad_status = 'PAUSED'
    url_destino = request.form.get('url_destino', '')
    utm_pattern = request.form.get('utm_pattern', '')
    cta = request.form.get('cta', 'LEARN_MORE')
    textos = request.form.getlist('primary_text[]')
    titulos = request.form.getlist('headline[]')
    lead_gen_form_id = request.form.get('lead_gen_form_id') or None
    url_feed_remote = request.form.get('url_feed_remote') or None
    url_stories_remote = request.form.get('url_stories_remote') or None
    tipo_criativo = (request.form.get('tipo_criativo') or 'single').lower()
    excluded_countries_raw = request.form.get('excluded_countries', '')
    excluded_countries = [c.strip().upper() for c in excluded_countries_raw.split(',') if c.strip()] or None

    temp_dir = tempfile.mkdtemp(prefix='optimizer_')
    feed_path = None
    stories_path = None

    carousel_cards = []  # lista de dicts: {local_path, url_remote, link}
    if tipo_criativo == 'carousel':
        try:
            card_count = int(request.form.get('card_count', '0') or 0)
        except ValueError:
            card_count = 0
        if card_count < 2:
            return None, (jsonify({'success': False, 'error': 'Carrossel exige no mínimo 2 cards.'}), 400)
        if card_count > 10:
            return None, (jsonify({'success': False, 'error': 'Carrossel aceita no máximo 10 cards.'}), 400)
        for i in range(card_count):
            c_url = request.form.get(f'card_{i}_url_remote') or None
            c_link = request.form.get(f'card_{i}_link') or None
            c_path = None
            c_stage_path = _resolve_stage(request.form.get(f'card_{i}_stage_id'))
            if c_stage_path:
                c_path = c_stage_path
                print(f"📁 [UPLOAD CARROSSEL STAGED] Card {i+1}: {c_path}")
            else:
                fkey = f'card_{i}_arquivo'
                if fkey in request.files:
                    f = request.files[fkey]
                    if f.filename:
                        safe_name = f"card{i}_" + os.path.basename(f.filename)
                        c_path = os.path.join(temp_dir, safe_name)
                        f.save(c_path)
                        print(f"📁 [UPLOAD CARROSSEL] Card {i+1}: {c_path} ({os.path.getsize(c_path) / 1024:.0f} KB)")
            if not c_path and not c_url:
                return None, (jsonify({'success': False, 'error': f'Card {i+1} sem mídia (arquivo ou link).'}), 400)
            carousel_cards.append({'local_path': c_path, 'url_remote': c_url, 'link': c_link})
    else:
        staged_feed = _resolve_stage(request.form.get('feed_stage_id'))
        staged_stories = _resolve_stage(request.form.get('stories_stage_id'))
        if staged_feed:
            feed_path = staged_feed
            print(f"📁 [UPLOAD STAGED] Feed: {feed_path}")
        elif 'arquivo_feed' in request.files:
            f = request.files['arquivo_feed']
            if f.filename:
                safe_name = os.path.basename(f.filename)
                feed_path = os.path.join(temp_dir, safe_name)
                f.save(feed_path)
                print(f"📁 [UPLOAD LOCAL] Feed salvo: {feed_path} ({os.path.getsize(feed_path) / 1024:.0f} KB)")

        if staged_stories:
            stories_path = staged_stories
            print(f"📁 [UPLOAD STAGED] Stories: {stories_path}")
        elif 'arquivo_stories' in request.files:
            f = request.files['arquivo_stories']
            if f.filename:
                safe_name = os.path.basename(f.filename)
                stories_path = os.path.join(temp_dir, safe_name)
                f.save(stories_path)
                print(f"📁 [UPLOAD LOCAL] Stories salvo: {stories_path} ({os.path.getsize(stories_path) / 1024:.0f} KB)")

        if not feed_path and not stories_path and not url_feed_remote and not url_stories_remote:
            return None, (jsonify({'success': False, 'error': 'Nenhuma mídia (arquivo ou link) enviada'}), 400)

    params = {
        'campaign_id': campaign_id, 'access_token': access_token,
        'account_id': account_id, 'user_id': user_id, 'page_id': page_id,
        'instagram_actor_id': instagram_actor_id, 'pixel_id': pixel_id,
        'estrategia': estrategia, 'destino': destino,
        'adset_existente': adset_existente, 'adset_modelo': adset_modelo,
        'ad_name': ad_name, 'ad_status': ad_status, 'url_destino': url_destino,
        'utm_pattern': utm_pattern, 'cta': cta, 'textos': textos, 'titulos': titulos,
        'lead_gen_form_id': lead_gen_form_id, 'url_feed_remote': url_feed_remote,
        'url_stories_remote': url_stories_remote, 'tipo_criativo': tipo_criativo,
        'excluded_countries': excluded_countries, 'temp_dir': temp_dir,
        'feed_path': feed_path, 'stories_path': stories_path,
        'carousel_cards': carousel_cards,
    }
    return params, None


def _run_upload_core(p, emit):
    """Corpo de upload de um anúncio. Recebe params (de _parse_upload_params) e uma
    função emit(type, **kw). emit pode escrever no SSE (legado) ou no arquivo de
    estado do job (start/poll). A lógica de criação do anúncio é idêntica."""
    # Unpack para locais (corpo abaixo inalterado em relação ao SSE original)
    campaign_id = p['campaign_id']; access_token = p['access_token']
    account_id = p['account_id']; user_id = p['user_id']; page_id = p['page_id']
    instagram_actor_id = p['instagram_actor_id']; pixel_id = p['pixel_id']
    estrategia = p['estrategia']; destino = p['destino']
    adset_existente = p['adset_existente']; adset_modelo = p['adset_modelo']
    ad_name = p['ad_name']; ad_status = p['ad_status']; url_destino = p['url_destino']
    utm_pattern = p['utm_pattern']; cta = p['cta']; textos = p['textos']; titulos = p['titulos']
    lead_gen_form_id = p['lead_gen_form_id']; url_feed_remote = p['url_feed_remote']
    url_stories_remote = p['url_stories_remote']; tipo_criativo = p['tipo_criativo']
    excluded_countries = p['excluded_countries']; temp_dir = p['temp_dir']
    feed_path = p['feed_path']; stories_path = p['stories_path']
    carousel_cards = p['carousel_cards']

    uploader = None
    try:
        def _evt(type, **kw):
            emit(type, **kw)

        uploader = MetaUploader(account_id, access_token, APP_ID, APP_SECRET)
        uploader.set_callback(lambda msg: _evt('log', message=msg))

        target_adset_id = adset_existente or adset_modelo
        if not target_adset_id:
            raise ValueError('Nenhum Ad Set selecionado')
        if not page_id:
            raise ValueError('Página do Facebook Obrigatória')

        carousel_media = []  # ordered list of media dicts (para carrossel)
        feed_media = None
        stories_media = None

        if tipo_criativo == 'carousel':
            total_cards = len(carousel_cards)
            for idx, c in enumerate(carousel_cards):
                pct = 10 + int((idx / max(1, total_cards)) * 35)
                _evt('progress', percent=pct, stage=f'upload_card_{idx}',
                     message=f'📤 Enviando card {idx+1}/{total_cards} para Meta...')
                if c.get('url_remote'):
                    m = uploader.upload_media(url=c['url_remote'])
                else:
                    m = uploader.upload_media(file_path=c['local_path'])
                carousel_media.append({'media': m, 'link': c.get('link')})
                uploader.smart_delay()
        else:
            _evt('progress', percent=10, stage='upload_feed',
                 message='📤 Enviando mídia feed para Meta...')

            if url_feed_remote:
                feed_media = uploader.upload_media(url=url_feed_remote)
                uploader.smart_delay()
            elif feed_path:
                feed_media = uploader.upload_media(file_path=feed_path)
                uploader.smart_delay()

            has_stories = url_stories_remote or stories_path
            if has_stories:
                _evt('progress', percent=30, stage='upload_stories',
                     message='📤 Enviando mídia stories para Meta...')
                if url_stories_remote:
                    stories_media = uploader.upload_media(url=url_stories_remote)
                    uploader.smart_delay()
                elif stories_path:
                    stories_media = uploader.upload_media(file_path=stories_path)
                    uploader.smart_delay()

        actual_adset_id = target_adset_id
        if destino == 'duplicar' and estrategia == 'agrupado':
            try:
                actual_adset_id = uploader.duplicate_adset(
                    target_adset_id,
                    excluded_countries=excluded_countries)
            except GeoComplianceError as geo_err:
                _evt('geo_compliance_error', **{
                    'country_code': geo_err.country_code,
                    'country_name': geo_err.country_name,
                    'message': str(geo_err),
                })
                return
            uploader.smart_delay()

        # Aguardar processamento de vídeos
        if tipo_criativo == 'carousel':
            for idx, entry in enumerate(carousel_media):
                m = entry['media']
                if m and m.get('type') == 'video' and m.get('id'):
                    _evt('progress', percent=50 + idx, stage=f'meta_processing_card_{idx}',
                         message=f'⏳ Meta processando vídeo do card {idx+1}...', polling=True)
                    uploader.wait_for_video_ready(m['id'])
        else:
            if feed_media and feed_media.get('type') == 'video' and feed_media.get('id'):
                _evt('progress', percent=45, stage='meta_processing',
                     message='⏳ Meta processando vídeo do feed...', polling=True)
                uploader.wait_for_video_ready(feed_media['id'])
                _evt('progress', percent=60, stage='meta_processing_done',
                     message='✅ Vídeo feed pronto.')

            if stories_media and stories_media.get('type') == 'video' and stories_media.get('id'):
                _evt('progress', percent=65, stage='meta_processing_stories',
                     message='⏳ Meta processando vídeo stories...', polling=True)
                uploader.wait_for_video_ready(stories_media['id'])
                _evt('progress', percent=75, stage='meta_processing_stories_done',
                     message='✅ Vídeo stories pronto.')

        _evt('progress', percent=82, stage='create_creative',
             message='🎨 Criando criativo...')
        if tipo_criativo == 'carousel':
            creative_id = uploader.create_carousel_creative(
                page_id=page_id,
                cards=carousel_media,
                link_url_fallback=url_destino,
                primary_texts=textos,
                headlines=titulos,
                cta_type=cta,
                instagram_user_id=instagram_actor_id,
                url_tags=utm_pattern,
                lead_gen_form_id=lead_gen_form_id,
            )
        else:
            creative_id = uploader.create_creative_with_placements(
                page_id=page_id,
                feed_media=feed_media,
                stories_media=stories_media,
                link_url=url_destino,
                primary_texts=textos,
                headlines=titulos,
                cta_type=cta,
                instagram_user_id=instagram_actor_id,
                url_tags=utm_pattern,
                lead_gen_form_id=lead_gen_form_id,
            )
        uploader.smart_delay()

        _evt('progress', percent=92, stage='create_ad',
             message='📢 Criando anúncio...')
        ad_id = uploader.create_ad(actual_adset_id, creative_id, ad_name,
                                   pixel_id=pixel_id, ad_status=ad_status)

        # v2.11.1: emite 'done' ANTES das escritas no banco (bookkeeping).
        # O anúncio já existe na Meta; o SW só precisa do ad_id. Se o banco
        # estiver lento/stale, NÃO pode travar o pipeline visível — era o que
        # congelava entre "Ad criado" e o 'done' (sem erro, sem progresso),
        # porque um socket Postgres morto fica pendurado sem timeout.
        _evt('done', percent=100, success=True, ad_id=ad_id,
             message=f'✅ Anúncio "{ad_name}" criado com sucesso.',
             logs=uploader.logs)

        # Bookkeeping best-effort — NUNCA bloqueia o 'done' acima.
        if user_id:
            try:
                save_upload_assets(user_id, account_id, {
                    'page_id': page_id,
                    'instagram_id': instagram_actor_id,
                    'pixel_id': pixel_id,
                    'primary_texts': textos,
                    'headlines': titulos,
                    'url': url_destino,
                    'utm': utm_pattern,
                    'cta': cta,
                })
            except Exception as _bk_err:
                print(f"⚠️ save_upload_assets falhou (ignorado): {_bk_err}")
            try:
                save_upload_history(
                    user_id, account_id,
                    campaign_name=campaign_id,
                    ad_name=ad_name,
                    strategy=estrategia,
                    success=True
                )
            except Exception as _bk_err:
                print(f"⚠️ save_upload_history falhou (ignorado): {_bk_err}")

    except Exception as e:
        import traceback
        traceback.print_exc()
        try:
            if user_id and account_id:
                save_upload_history(
                    user_id, account_id,
                    campaign_name=campaign_id,
                    ad_name=ad_name,
                    strategy=estrategia,
                    success=False,
                    error_message=str(e)[:500]
                )
        except Exception:
            pass
        emit('error', message=str(e),
             logs=uploader.logs if uploader else [])
    finally:
        # v2.9.14: cleanup do temp_dir SEMPRE (sucesso ou falha) — antes era só
        # no caminho feliz, e cada exceção vazava um diretório no /tmp da VPS.
        try:
            if feed_path and os.path.exists(feed_path):
                try: os.remove(feed_path)
                except OSError: pass
            if stories_path and os.path.exists(stories_path):
                try: os.remove(stories_path)
                except OSError: pass
            for c in carousel_cards:
                cp = c.get('local_path')
                if cp and os.path.exists(cp):
                    try: os.remove(cp)
                    except OSError: pass
            if temp_dir and os.path.exists(temp_dir):
                try: os.rmdir(temp_dir)
                except OSError: pass
        except Exception:
            pass


# ======================== UPLOAD: START + POLL (v2.12.0) ========================

@app.route('/campanha/<campaign_id>/upload/start', methods=['POST'])
def upload_start(campaign_id):
    """Inicia o upload de UM anúncio em background e devolve job_id imediatamente.
    Idempotente via job_key: um retry NUNCA recria o anúncio. O progresso é gravado
    no arquivo de estado do job (STAGE_DIR), lido pelo /upload/status/<job_id>."""
    access_token = obter_token(_conta_da_campanha())
    if not access_token:
        return jsonify({'success': False, 'error': 'Não autenticado'}), 401

    raw_key = (request.form.get('job_key') or '').strip()
    job_id = os.path.basename(raw_key) if raw_key else uuid.uuid4().hex

    # --- Idempotência ---
    existing = _job_read(job_id)
    if existing:
        st = existing.get('status')
        if st == 'done':
            return jsonify({'success': True, 'job_id': job_id, 'status': 'done',
                            'ad_id': existing.get('ad_id'), 'resumed': True})
        if st == 'running' and (time.time() - existing.get('updated_at', 0) < 180):
            # Thread ainda viva em algum worker (heartbeat < 180s). O cliente só faz polling.
            return jsonify({'success': True, 'job_id': job_id, 'status': 'running', 'resumed': True})
        # st == 'error' (nenhum anúncio criado — 'done' é emitido antes de qualquer
        # falha pós-criação) OU 'running' obsoleto (worker morto) → reprocessa.

    params, err = _parse_upload_params(campaign_id, access_token)
    if err:
        resp, code = err
        return resp, code

    emit = _make_job_emit(job_id)

    def _thread():
        _run_upload_core(params, emit)

    threading.Thread(target=_thread, daemon=True).start()
    return jsonify({'success': True, 'job_id': job_id, 'status': 'running'})


@app.route('/campanha/<campaign_id>/upload/status/<job_id>', methods=['GET'])
def upload_status(campaign_id, job_id):
    """Polling do estado do job. Sobrevive à morte do Service Worker porque o estado
    mora em disco compartilhado (não na memória do worker nem na conexão HTTP)."""
    if not session.get('user_id'):
        return jsonify({'success': False, 'error': 'Não autenticado'}), 401
    data = _job_read(job_id)
    if not data:
        return jsonify({'success': False, 'status': 'unknown',
                        'error': 'job não encontrado'}), 404
    return jsonify({'success': True, **data})


# ======================== UPLOAD: SSE (legado, v2.11.x) ========================

@app.route('/campanha/<campaign_id>/upload', methods=['POST'])
def upload_single(campaign_id):
    """Upload de um único anúncio via SSE stream (legado). Mantido como fallback;
    o caminho padrão do Service Worker agora é /upload/start + /upload/status."""
    access_token = obter_token(_conta_da_campanha())
    if not access_token:
        return jsonify({'success': False, 'error': 'Não autenticado'}), 401

    params, err = _parse_upload_params(campaign_id, access_token)
    if err:
        resp, code = err
        return resp, code

    msg_queue = queue.Queue()

    def emit(etype, **kw):
        msg_queue.put({'type': etype, **kw})

    def _thread():
        try:
            _run_upload_core(params, emit)
        finally:
            msg_queue.put(None)  # sentinel

    thread = threading.Thread(target=_thread, daemon=True)

    def _generate():
        thread.start()
        yield f"data: {json.dumps({'type': 'progress', 'percent': 5, 'stage': 'start', 'message': '🚀 Iniciando...'})}\n\n"
        while True:
            try:
                item = msg_queue.get(timeout=180)
            except queue.Empty:
                yield ": keepalive\n\n"
                continue
            if item is None:
                break
            yield f"data: {json.dumps(item)}\n\n"
            if item.get('type') in ('done', 'error'):
                break

    return Response(
        stream_with_context(_generate()),
        mimetype='text/event-stream',
        headers={
            'X-Accel-Buffering': 'no',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive',
        }
    )


@app.route('/campanha/<campaign_id>/duplicate-adset', methods=['POST'])
def duplicate_adset_route(campaign_id):
    """Duplica um Ad Set 1x. Retorna o ID do novo. Chamado ANTES do loop de criativos."""
    access_token = obter_token(_conta_da_campanha())
    if not access_token:
        return jsonify({'success': False, 'error': 'Não autenticado'}), 401

    try:
        # v2.7.1: Fila multi-conta — aceita account_id do form (fallback para session)
        account_id = (request.form.get('account_id') or session.get('account_id', '') or '').strip()
        if account_id and not account_id.startswith('act_'):
            account_id = f'act_{account_id}'
        adset_modelo = request.form.get('adset_modelo', '')
        adset_name = request.form.get('adset_name', '')
        adset_status = request.form.get('adset_status', 'PAUSED').upper()
        if adset_status not in ('ACTIVE', 'PAUSED'):
            adset_status = 'PAUSED'
        excluded_countries_raw = request.form.get('excluded_countries', '')
        excluded_countries = [c.strip().upper() for c in excluded_countries_raw.split(',') if c.strip()] or None
        start_time_raw = request.form.get('start_time', '').strip()

        if not adset_modelo:
            return jsonify({'success': False, 'error': 'Nenhum Ad Set modelo informado'}), 400

        uploader = MetaUploader(account_id, access_token, APP_ID, APP_SECRET)
        try:
            new_adset_id = uploader.duplicate_adset(
                adset_modelo, new_name=adset_name or None,
                adset_status=adset_status,
                excluded_countries=excluded_countries,
                start_time=start_time_raw or None)
        except GeoComplianceError as geo_err:
            return jsonify({
                'success': False,
                'compliance_error': True,
                'country_code': geo_err.country_code,
                'country_name': geo_err.country_name,
                'error': str(geo_err),
                'logs': uploader.logs,
            }), 200  # 200 para o frontend processar o JSON normalamente

        return jsonify({
            'success': True,
            'adset_id': new_adset_id,
            'logs': uploader.logs,
        })

    except Exception as e:
        import traceback
        traceback.print_exc()
        # Inclui logs do uploader (se existir) para o frontend conseguir mostrar o detalhe
        try:
            logs = uploader.logs if 'uploader' in locals() else []
        except Exception:
            logs = []
        return jsonify({'success': False, 'error': str(e), 'logs': logs}), 500



# ============================================================
# UPLOAD HISTORY (sessão Flask, sem persistência em DB)
# ============================================================
# Mantém histórico curto (cap 20) dos últimos uploads de ads do
# usuário atual. Permite ver o que deu certo/errado sem recarregar
# tudo. Salvo apenas em session (cookie assinado, ~4KB max).
# ============================================================

UPLOAD_HISTORY_CAP = 20
UPLOAD_HISTORY_KEY = 'upload_history'
UPLOAD_HISTORY_ERROR_MAX = 80


@app.route('/api/upload-history', methods=['GET'])
def upload_history_get():
    """Retorna o histórico de uploads da sessão atual (mais recentes primeiro)."""
    history = session.get(UPLOAD_HISTORY_KEY, [])
    return jsonify({'success': True, 'history': history})


@app.route('/api/upload-history/add', methods=['POST'])
def upload_history_add():
    """Adiciona uma entrada ao histórico. Cap em UPLOAD_HISTORY_CAP entradas."""
    try:
        data = request.get_json(silent=True) or {}

        entry = {
            'ts': data.get('ts') or datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'campaign_id': str(data.get('campaign_id', ''))[:64],
            'ad_name': str(data.get('ad_name', ''))[:120],
            'status': 'ok' if data.get('status') == 'ok' else 'erro',
            'ad_id': str(data.get('ad_id', ''))[:64],
            'erro': str(data.get('erro', ''))[:UPLOAD_HISTORY_ERROR_MAX],
            'duracao': str(data.get('duracao', ''))[:16],
        }

        history = session.get(UPLOAD_HISTORY_KEY, [])
        # Mais recente no topo
        history.insert(0, entry)
        # Cap
        if len(history) > UPLOAD_HISTORY_CAP:
            history = history[:UPLOAD_HISTORY_CAP]

        session[UPLOAD_HISTORY_KEY] = history
        session.modified = True

        return jsonify({'success': True, 'history': history})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/upload-history', methods=['DELETE'])
def upload_history_clear():
    """Limpa o histórico de uploads."""
    session[UPLOAD_HISTORY_KEY] = []
    session.modified = True
    return jsonify({'success': True})


@app.route('/ping')
def ping_vps():
    # Keepalive do Supabase: SELECT 1 best-effort a cada ping. O timer do
    # auto-deploy chama /ping a cada 60s → banco com atividade constante →
    # free tier NUNCA mais pausa por inatividade (incidentes de 03/07 e 21/07).
    db = 'db:off'
    try:
        from modules.database import fetch_one
        fetch_one("SELECT 1 AS ok")
        db = 'db:ok'
        # Conferência de deploy: o login depende das colunas do segundo fator.
        try:
            fetch_one("SELECT sessao_versao, totp_segredo FROM app_users LIMIT 0")
            db += ' 2fa:ok'
        except Exception:
            db += ' 2fa:sem-colunas'
        # Toda tabela com RLS ligado? De fora só aparece ok/falta; os nomes,
        # só para quem está logado.
        try:
            from html import escape as _h
            from modules.database import tabelas_sem_rls
            sem = tabelas_sem_rls()
            db += ' rls:falta' if sem else ' rls:ok'
            if sem and session.get('user_id'):
                db += f" ({_h(', '.join(sem))})"
        except Exception:
            db += ' rls:?'
    except Exception:
        db = 'db:down'
    # Vigia da sessão do WhatsApp (lead do corretor). Pega carona neste ping
    # de 60s em vez de criar cron; ele mesmo só checa a cada 5 min e roda em
    # thread, então o ping não fica mais lento.
    try:
        from modules.lead_corretor import verificar_sessao
        verificar_sessao()
    except Exception:
        pass
    return f"🚀 BATEU NA VPS! O Docker novo está rodando o nosso código atualizado e a página subiu!! [{db}]", 200

# As LPs do Le Prime (Zaiden e Hub 240) sairam daqui: templates e imagens
# moram na pasta do cliente, fora deste repositorio, que e publico. O site
# que vale e apartamentosportobelo.com -- estas rotas eram so previa.

if __name__ == '__main__':
    print("Servidor rodando! Acesse http://localhost:5000 no seu navegador.")
    app.run(port=5000)
