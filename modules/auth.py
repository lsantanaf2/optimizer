"""
Módulo de autenticação — Login email/senha + OAuth Meta.
Fluxo: Login/Registro → Conectar Meta (se primeiro acesso) → Dashboard
"""

import os
import hashlib
import hmac
import json
import secrets
import logging
import threading
import time
import ipaddress
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from functools import wraps
from flask import Blueprint, request, redirect, session, url_for, render_template
from urllib.parse import quote
from werkzeug.security import generate_password_hash, check_password_hash

from modules.meta_client import GRAPH_BASE, GRAPH_API_VERSION
from modules.database import fetch_one, execute_returning, execute
from modules.token_crypto import encrypt_token, decrypt_token, is_encrypted

logger = logging.getLogger(__name__)

_BR_TZ = ZoneInfo('America/Sao_Paulo')

auth_bp = Blueprint('auth', __name__, url_prefix='/auth')

APP_ID = os.getenv('APP_ID')
APP_SECRET = os.getenv('APP_SECRET')
REDIRECT_URI = os.getenv('REDIRECT_URI', 'http://localhost:5000/callback')

# Cadastro público fechado. Estava aberto e qualquer conta criada ali entrava
# no CRM com leitura de todos os leads. Para abrir de novo: ALLOW_REGISTER=1
# no deploy.sh — e mesmo assim a conta nova nasce sem acesso (ver abaixo).
REGISTRO_ABERTO = os.getenv('ALLOW_REGISTER') == '1'
MSG_REGISTRO_FECHADO = 'Cadastro fechado. Peça acesso ao administrador.'


# --- Autorização ---

_conta_cache = {}           # user_id -> (estado, monotonic de quando checou)
_CONTA_TTL = 60

# Sessão aberta há mais que isto é derrubada, mesmo em uso contínuo. Sem uso,
# ela cai antes: PERMANENT_SESSION_LIFETIME (12 h, modules/seguranca.py).
# Limita quanto tempo um cookie roubado e mantido "aquecido" continua valendo.
SESSAO_MAX_SEGUNDOS = 7 * 86400


def _estado_conta(user_id):
    """{'liberado', 'versao', 'escopo'} da conta, com cache curto por worker. None se não existe.

    Erro de banco devolve None (fail closed) e não entra no cache.
    """
    if not user_id:
        return None
    chave = str(user_id)
    agora = time.monotonic()
    hit = _conta_cache.get(chave)
    if hit and agora - hit[1] < _CONTA_TTL:
        return hit[0]
    try:
        row = fetch_one("SELECT acesso_liberado, sessao_versao, escopo FROM app_users "
                        "WHERE id = %s", (chave,))
    except Exception as e:
        logger.error(f"Falha ao checar acesso de {chave}: {e}")
        return None
    estado = ({'liberado': bool(row.get('acesso_liberado')),
               'versao': row.get('sessao_versao'),
               'escopo': row.get('escopo')} if row else None)
    _conta_cache[chave] = (estado, agora)
    return estado


def _esquecer_conta(user_id):
    _conta_cache.pop(str(user_id), None)


def acesso_liberado(user_id):
    """True só para usuário que existe E tem app_users.acesso_liberado.

    Estar logado não basta: o cookie de sessão sobrevive à exclusão da conta,
    então a checagem é contra o banco, com cache curto por worker.
    """
    estado = _estado_conta(user_id)
    return bool(estado and estado['liberado'])


def _liberado_agora(user_id):
    """acesso_liberado lido do banco, sem o cache. Para o login: quem acabou de
    ser (re)liberado não pode esbarrar num "não liberado" guardado há 1 minuto."""
    if acesso_liberado(user_id):
        return True
    _esquecer_conta(user_id)
    return acesso_liberado(user_id)


def so_whatsapp(user_id=None):
    """True para quem só enxerga o WhatsApp (cliente do produto, não a equipe).

    app_users.escopo vazio = equipe da casa, vê o Optimizer inteiro.
    'wa' = cliente: fora de /whatsapp não abre nada (ver app.py).
    """
    estado = _estado_conta(user_id or session.get('user_id'))
    return bool(estado and estado.get('escopo'))


# Tudo o que um cliente do produto WhatsApp alcança. Lista do que PODE, não do
# que não pode: rota nova do Optimizer já nasce fechada para ele.
_LIVRE_PARA_CLIENTE_WA = (
    '/whatsapp', '/api/wa/', '/static/', '/logout', '/auth/logout', '/auth/change-password',
    '/auth/encerrar-sessoes', '/auth/2fa', '/auth/login', '/sw.js', '/favicon.ico', '/ping',
)


def barrar_cliente_wa():
    """Cliente do WhatsApp não é da equipe: CRM, dashboards e contas de anúncio
    não são dele. Devolve a recusa, ou None para deixar passar."""
    caminho = request.path
    if not so_whatsapp() or caminho.startswith(_LIVRE_PARA_CLIENTE_WA):
        return None
    if caminho.startswith('/api/') or request.method != 'GET':
        return {'error': 'Sem acesso a esta área.'}, 403
    return redirect('/whatsapp')


def sessao_valida():
    """A sessão logada atual ainda vale?

    O cookie é assinado e o servidor não guarda sessão, então revogar é trocar
    o número: app_users.sessao_versao sobe na troca de senha, no "encerrar
    sessões" e ao ativar o segundo fator; cookie com número velho cai. Sessão
    sem número é de antes do segundo fator e também cai.
    """
    sv = session.get('sv')

    def _confere(estado):
        return bool(estado and estado['liberado'] and sv is not None and sv == estado['versao'])

    if not _confere(_estado_conta(session.get('user_id'))):
        # O cache é por worker e vale 1 min: quem acabou de logar (ou de ter o
        # acesso refeito) em outro worker não pode cair por um estado velho.
        _esquecer_conta(session.get('user_id'))
        if not _confere(_estado_conta(session.get('user_id'))):
            return False
    return time.time() - (session.get('login_em') or 0) < SESSAO_MAX_SEGUNDOS


def _abrir_sessao(user_id, email, como='código do app'):
    """Login concluído (senha + segundo fator): sessão nova do zero."""
    _esquecer_conta(user_id)
    estado = _estado_conta(user_id) or {}
    session.clear()
    session.permanent = True
    session['user_id'] = str(user_id)
    session['user_email'] = email
    session['sv'] = estado.get('versao')
    session['login_em'] = int(time.time())
    ip, aparelho = _origem_atual()
    session['origens'] = [_chave_origem(ip, aparelho)]
    logger.warning(f"Login concluído: {user_id} ip={ip} ({aparelho}) via {como}.")
    _alertar('🔐 Login no OPTIMIZER',
             f'{email}\n{aparelho} · IP {ip}\nSegundo fator: {como}.\n'
             'Se não foi você: Perfil → Encerrar sessões e troque a senha.',
             tag='login')


# --- Alertas de acesso ---
#
# Roubo de cookie depois do 2FA (phishing com proxy, infostealer, extensão
# falsa) é o ataque que sobra. O servidor não tem como impedir o uso do cookie
# roubado, mas avisa: todo login concluído e toda vez que a sessão aparece
# numa rede ou aparelho que ela ainda não tinha usado.

def _alertar(titulo, corpo, tag):
    """Push para os navegadores inscritos, em thread: o request não espera."""
    def _worker():
        try:
            from modules import crm_push
            crm_push.avisar(titulo=titulo, corpo=corpo, url='/auth/account/profile', tag=tag)
        except Exception as e:
            logger.error(f"Alerta de acesso: push falhou: {e}")
    threading.Thread(target=_worker, daemon=True).start()


def _resumo_aparelho(ua):
    """'Chrome · Windows' a partir do User-Agent (só o grosso, para o alerta)."""
    ua = ua or ''
    so = next((nome for chave, nome in (
        ('iPhone', 'iPhone'), ('iPad', 'iPad'), ('Android', 'Android'),
        ('Windows', 'Windows'), ('Mac OS X', 'Mac'), ('Linux', 'Linux'))
        if chave in ua), 'sistema desconhecido')
    nav = next((nome for chave, nome in (
        ('Edg/', 'Edge'), ('OPR/', 'Opera'), ('Firefox/', 'Firefox'),
        ('CriOS/', 'Chrome'), ('Chrome/', 'Chrome'), ('Safari/', 'Safari'))
        if chave in ua), 'navegador desconhecido')
    return f'{nav} · {so}'


def _origem_atual():
    from modules.rate_limiter import _client_ip
    return _client_ip(), _resumo_aparelho(request.headers.get('User-Agent'))


def _chave_origem(ip, aparelho):
    """Rede (IPv4 /16, IPv6 /48) + aparelho. Trocar de IP dentro da mesma
    operadora não alerta; outra rede ou outro navegador alerta."""
    try:
        end = ipaddress.ip_address(ip)
        rede = ipaddress.ip_network(f'{ip}/{16 if end.version == 4 else 48}', strict=False)
        rede = str(rede)
    except ValueError:
        rede = str(ip)
    return f'{rede}|{aparelho}'


_MAX_ORIGENS = 8


def vigiar_origem():
    """Chamado a cada request logado. Origem nova na sessão → push (1x/h por origem)."""
    if not session.get('user_id'):
        return
    ip, aparelho = _origem_atual()
    chave = _chave_origem(ip, aparelho)
    origens = session.get('origens')
    if not isinstance(origens, list):
        # Sessão de antes deste controle: adota a origem atual sem alertar.
        session['origens'] = [chave]
        return
    if chave in origens:
        return
    session['origens'] = (origens + [chave])[-_MAX_ORIGENS:]
    from modules.rate_limiter import is_allowed
    uid = session['user_id']
    # O cookie roubado pode ser reusado sem guardar a versão nova (que já tem
    # esta origem): sem o limite, cada request dele geraria um push.
    if not is_allowed(f'alerta-origem|{uid}|{chave}', 1, 3600):
        return
    logger.warning(f"Sessão de {uid} usada de origem nova: ip={ip} ({aparelho}).")
    _alertar('⚠️ Sessão usada de outro lugar',
             f"{session.get('user_email') or uid}\n{aparelho} · IP {ip}\n"
             'Se não foi você (celular trocando de rede também dispara): '
             'Perfil → Encerrar sessões e troque a senha.',
             tag='sessao-origem')


def _revogar_sessoes(user_id):
    """Derruba todas as sessões da conta; a atual continua se reabrir com o número novo."""
    row = execute_returning(
        "UPDATE app_users SET sessao_versao = sessao_versao + 1 WHERE id = %s "
        "RETURNING sessao_versao", (str(user_id),))
    _esquecer_conta(user_id)
    return row['sessao_versao'] if row else None


# --- Token Meta do usuário ---
#
# Fica no banco (cifrado) e num cache de 60 s por worker. Antes ia para o
# cookie de sessão, que é assinado mas legível: quem pegasse o cookie levava
# um token com ads_management que vale 60 dias fora daqui.

_token_cache = {}           # user_id -> (token ou None, monotonic)


def token_meta_do_usuario(user_id):
    if not user_id:
        return None
    chave = str(user_id)
    agora = time.monotonic()
    hit = _token_cache.get(chave)
    if hit and agora - hit[1] < _CONTA_TTL:
        return hit[0]
    try:
        row = fetch_one(
            """SELECT access_token FROM user_meta_tokens
               WHERE user_id = %s AND (expires_at IS NULL OR expires_at > NOW())""",
            (chave,))
        token = decrypt_token(row['access_token']) if row else None
    except Exception as e:
        logger.error(f"Falha ao ler token Meta de {chave}: {e}")
        return None
    _token_cache[chave] = (token, agora)
    return token


def esquecer_token_meta(user_id):
    _token_cache.pop(str(user_id), None)


# --- Helpers de senha ---

# PBKDF2 com 600 mil iterações (recomendação OWASP para SHA-256). O formato
# antigo era "salt:sha256(salt+senha)" — uma rodada só, quebrável em GPU se o
# banco vazar. Hash antigo continua aceito e é regravado no próximo login.
_METODO_HASH = 'pbkdf2:sha256:600000'


def _hash_legado(stored_hash):
    return not stored_hash.startswith(('pbkdf2:', 'scrypt:'))


def hash_password(password):
    return generate_password_hash(password, method=_METODO_HASH)


_isca = []


def _hash_isca():
    """Hash de senha aleatória, com o mesmo custo do real (calculado 1x por worker)."""
    if not _isca:
        _isca.append(hash_password(secrets.token_hex(16)))
    return _isca[0]


def verify_password(password, stored_hash):
    """Verifica senha contra hash armazenado (formato novo ou legado).
    Defensivo: hash NULL/malformado retorna False em vez de crashar."""
    if not stored_hash:
        return False
    if not _hash_legado(stored_hash):
        try:
            return check_password_hash(stored_hash, password)
        except ValueError:
            return False
    if ':' not in stored_hash:
        return False
    salt, hashed = stored_hash.split(':', 1)
    calc = hashlib.sha256(f"{salt}{password}".encode()).hexdigest()
    return hmac.compare_digest(calc, hashed)


# --- State do OAuth (anti-CSRF) ---
#
# Sem state, um site de terceiro podia mandar o navegador de um usuário logado
# para /callback com um `code` do ATACANTE — a conta Meta/Google do atacante
# ficava ligada ao usuário (login CSRF). O state é aleatório por sessão e o
# callback só aceita o que bate.

def oauth_state(provedor, extra=''):
    """State para a URL de autorização. Reusa o da sessão (várias abas ok)."""
    chave = f'oauth_state_{provedor}'
    nonce = session.get(chave)
    if not nonce:
        nonce = secrets.token_urlsafe(24)
        session[chave] = nonce
    return f'{nonce}.{extra}' if extra else nonce


def oauth_state_confere(provedor, recebido):
    """Confere e consome. Retorna o `extra` ('' se não houver) ou None."""
    esperado = session.get(f'oauth_state_{provedor}')
    if not esperado or not recebido:
        return None
    nonce, _, extra = recebido.partition('.')
    if not hmac.compare_digest(nonce, esperado):
        return None
    session.pop(f'oauth_state_{provedor}', None)
    return extra


# --- Decorator de autenticação ---

def login_required(f):
    """Decorator que exige login do app (email/senha)."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get('user_id'):
            return redirect(url_for('auth.login_page'))
        return f(*args, **kwargs)
    return decorated


def meta_required(f):
    """Decorator que exige login do app + algum acesso à Meta.

    O Facebook da pessoa é opcional: com o robô da agência configurado, as
    contas dele funcionam sem conectar. Só sem nenhum dos dois manda conectar.
    """
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get('user_id'):
            return redirect(url_for('auth.login_page'))
        from app import obter_token
        if not obter_token():
            return redirect(url_for('auth.connect_meta_page'))
        return f(*args, **kwargs)
    return decorated


# --- Rotas de Login/Registro ---

@auth_bp.route('/login', methods=['GET'])
def login_page():
    if session.get('user_id'):
        return redirect(url_for('index'))
    return render_template('auth/login.html')


@auth_bp.route('/login', methods=['POST'])
def login_submit():
    email = request.form.get('email', '').strip().lower()
    password = request.form.get('password', '')

    if not email or not password:
        return render_template('auth/login.html', error='Preencha todos os campos.')

    # Força bruta: 10 tentativas / 5 min por IP e 20 / hora por e-mail
    # (o segundo pega ataque distribuído contra uma conta só).
    from modules.rate_limiter import _client_ip, is_allowed
    if not (is_allowed(f'login-ip|{_client_ip()}', 10, 300)
            and is_allowed(f'login-email|{email}', 20, 3600)):
        logger.warning(f"Login: limite de tentativas atingido (ip={_client_ip()}).")
        return render_template('auth/login.html',
                               error='Muitas tentativas. Aguarde alguns minutos.'), 429

    user = fetch_one("SELECT id, email, password_hash, totp_segredo IS NOT NULL AS tem_2fa "
                     "FROM app_users WHERE email = %s", (email,))

    if not user:
        verify_password(password, _hash_isca())
        return render_template('auth/login.html', error='Email ou senha incorretos.')
    if not verify_password(password, user['password_hash']):
        return render_template('auth/login.html', error='Email ou senha incorretos.')

    if _hash_legado(user['password_hash']):
        try:
            execute("UPDATE app_users SET password_hash = %s WHERE id = %s",
                    (hash_password(password), user['id']))
        except Exception as e:
            logger.warning(f"Falha ao regravar hash legado: {e}")

    if not _liberado_agora(user['id']):
        logger.warning(f"Login recusado: conta sem acesso liberado ({user['id']}).")
        return render_template('auth/login.html',
                               error='Acesso ainda não liberado. Fale com o administrador.'), 403

    # Senha certa ainda não é login: falta o segundo fator. A sessão guarda
    # só "senha conferida para tal conta", válida por 10 min.
    session.clear()
    session['pre_2fa'] = {'uid': str(user['id']), 'email': user['email'],
                          'em': int(time.time())}
    if user.get('tem_2fa'):
        return redirect(url_for('auth.segundo_fator'))
    return redirect(url_for('auth.configurar_segundo_fator'))


@auth_bp.route('/google', methods=['GET'])
def google_login():
    """Entrar com Google: o Google confirma o e-mail no lugar da senha."""
    from modules import google_login as gl
    if session.get('user_id'):
        return redirect(url_for('index'))
    if not gl.configurado():
        return render_template('auth/login.html', error='Entrar com Google não está configurado.')
    return redirect(gl.url_de_login(oauth_state('login')))


def google_login_callback(code, error):
    """Volta do Google (chamada pelo /callback/google-ads, que é o endereço cadastrado).

    Igual ao login com senha depois de conferir a senha: abre só o pré-login
    e manda para o segundo fator.
    """
    from modules import google_login as gl
    from modules.rate_limiter import _client_ip, is_allowed
    if error or not code:
        return render_template('auth/login.html', error='A entrada com Google foi cancelada.')
    if not is_allowed(f'login-ip|{_client_ip()}', 10, 300):
        return render_template('auth/login.html',
                               error='Muitas tentativas. Aguarde alguns minutos.'), 429
    try:
        email = gl.email_confirmado(code)
    except gl.ErroGoogle as e:
        return render_template('auth/login.html', error=str(e))
    except Exception:
        return render_template('auth/login.html', error='O Google não respondeu. Tente de novo.')
    user = fetch_one("SELECT id, email, totp_segredo IS NOT NULL AS tem_2fa "
                     "FROM app_users WHERE email = %s", (email,))
    if not user:
        logger.warning("Login com Google recusado: e-mail sem usuário.")
        return render_template('auth/login.html',
                               error=f'O e-mail {email} não tem conta no Optimizer.'), 403
    if not _liberado_agora(user['id']):
        return render_template('auth/login.html',
                               error='Acesso ainda não liberado. Fale com o administrador.'), 403
    session.clear()
    session['pre_2fa'] = {'uid': str(user['id']), 'email': user['email'], 'em': int(time.time())}
    if user.get('tem_2fa'):
        return redirect(url_for('auth.segundo_fator'))
    return redirect(url_for('auth.configurar_segundo_fator'))


def _destino_pos_login(user_id):
    """Para onde vai quem acabou de entrar: painel, ou reconectar a Meta.

    Defense in depth: NADA aqui pode derrubar o login — pior caso, o usuário
    é mandado reconectar o Meta.
    """
    if so_whatsapp(user_id):
        return '/whatsapp'
    try:
        token_row = fetch_one(
            "SELECT access_token, expires_at FROM user_meta_tokens WHERE user_id = %s",
            (user_id,)
        )
        if token_row and token_row.get('expires_at') and \
                token_row['expires_at'].replace(tzinfo=None) < datetime.utcnow():
            # Platform Terms 3.d.ii: token expirado não deve ser retido — deleta e
            # manda reconectar (o token não funcionaria de qualquer forma)
            logger.info(f"Token Meta expirado para user {user_id} — removendo do banco.")
            try:
                execute("DELETE FROM user_meta_tokens WHERE user_id = %s", (user_id,))
            except Exception as e:
                logger.error(f"Falha ao remover token expirado: {e}")
            return url_for('index')     # sem Facebook, segue pelo robô (index decide)
        if token_row:
            stored = token_row['access_token']
            # Re-criptografa tokens legados em plaintext encontrados no banco
            if not is_encrypted(stored):
                try:
                    execute(
                        "UPDATE user_meta_tokens SET access_token = %s WHERE user_id = %s",
                        (encrypt_token(stored), user_id)
                    )
                except Exception as e:
                    logger.warning(f"Falha ao re-criptografar token legado: {e}")
            decrypt_token(stored)           # levanta se a chave não bate
            esquecer_token_meta(user_id)
            return url_for('index')
    except Exception as e:
        # Token cifrado com APP_SECRET antigo, corrompido, ou erro inesperado →
        # remove e manda reconectar. Loga o traceback para diagnóstico.
        logger.exception(f"Falha no bloco de token Meta do login para user {user_id}: {e}")
        try:
            execute("DELETE FROM user_meta_tokens WHERE user_id = %s", (user_id,))
        except Exception as ee:
            logger.error(f"Falha ao remover token problemático: {ee}")
        return url_for('index')

    # Sem Facebook conectado: o index usa o robô, ou manda conectar se não houver
    return url_for('index')


# --- Segundo fator (Google Authenticator) ---
#
# Login = senha + código de 6 dígitos do app no celular. Sem o celular, a
# senha sozinha não abre nada. Primeiro login depois da ativação: mostra o QR
# para parear e 8 códigos de recuperação (uso único) para o caso de perder o
# celular. Perdeu os dois: zerar no banco (ver migration 2026-12-05).

_PRE_2FA_VALIDADE = 600         # segundos entre senha conferida e código
_FALHAS_PARA_BLOQUEIO = 5       # códigos errados seguidos → bloqueia 15 min


def _pre_2fa():
    """Dados do login em andamento (senha já conferida), ou None."""
    pre = session.get('pre_2fa')
    if not pre or time.time() - (pre.get('em') or 0) > _PRE_2FA_VALIDADE:
        return None
    if not _liberado_agora(pre.get('uid')):
        return None
    return pre


def _agora_do_banco():
    """Epoch do Postgres. O relógio do container anda ~100 s atrás (CLAUDE.md)."""
    return int(fetch_one("SELECT EXTRACT(EPOCH FROM NOW())::bigint AS agora")['agora'])


def _conferir_codigo_totp(uid, segredo_cifrado, digitado):
    """Código válido e ainda não usado? Grava o passo para impedir reuso."""
    from modules import totp
    passo = totp.passo_do_codigo(decrypt_token(segredo_cifrado), digitado, _agora_do_banco())
    if passo is None:
        return False
    usados = execute(
        "UPDATE app_users SET totp_ultimo_passo = %s WHERE id = %s "
        "AND (totp_ultimo_passo IS NULL OR totp_ultimo_passo < %s)",
        (passo, uid, passo))
    return bool(usados)


def _normalizar_recuperacao(digitado):
    return ''.join(ch for ch in str(digitado or '').lower() if ch.isalnum())


def _conferir_recuperacao(uid, digitado):
    """Código de recuperação válido? Consome (cada um vale uma vez)."""
    alvo = _normalizar_recuperacao(digitado)
    if len(alvo) != 10:
        return False
    row = fetch_one("SELECT totp_recuperacao FROM app_users WHERE id = %s", (uid,))
    hashes = list((row or {}).get('totp_recuperacao') or [])
    for h in hashes:
        if check_password_hash(h, alvo):
            hashes.remove(h)
            execute("UPDATE app_users SET totp_recuperacao = %s::jsonb WHERE id = %s",
                    (json.dumps(hashes), uid))
            logger.warning(f"2FA: código de recuperação usado ({uid}); restam {len(hashes)}.")
            return True
    return False


def _novos_codigos_recuperacao():
    """8 códigos legíveis (sem 0/o/1/l/i) e os hashes que vão para o banco."""
    alfabeto = 'abcdefghjkmnpqrstuvwxyz23456789'
    codigos = [''.join(secrets.choice(alfabeto) for _ in range(10)) for _ in range(8)]
    hashes = [generate_password_hash(c, method='pbkdf2:sha256:100000') for c in codigos]
    return [f'{c[:5]}-{c[5:]}' for c in codigos], hashes


def _bloqueado(uid):
    row = fetch_one("SELECT totp_bloqueado_ate > NOW() AS bloqueado FROM app_users WHERE id = %s",
                    (uid,))
    return bool(row and row.get('bloqueado'))


def _registrar_falha(uid, email):
    """Conta o erro; na 5ª seguida bloqueia 15 min e avisa por push."""
    row = execute_returning(
        """UPDATE app_users SET
              totp_falhas = CASE WHEN totp_falhas + 1 >= %s THEN 0 ELSE totp_falhas + 1 END,
              totp_bloqueado_ate = CASE WHEN totp_falhas + 1 >= %s
                                        THEN NOW() + INTERVAL '15 minutes'
                                        ELSE totp_bloqueado_ate END
            WHERE id = %s
            RETURNING totp_falhas = 0 AS bloqueou""",
        (_FALHAS_PARA_BLOQUEIO, _FALHAS_PARA_BLOQUEIO, uid))
    if row and row.get('bloqueou'):
        from modules.rate_limiter import _client_ip
        logger.warning(f"2FA: {_FALHAS_PARA_BLOQUEIO} códigos errados para {uid} "
                       f"(ip={_client_ip()}) — bloqueado 15 min.")
        try:
            from modules import crm_push
            crm_push.avisar(
                titulo='⚠️ Senha certa, código errado',
                corpo=(f'{_FALHAS_PARA_BLOQUEIO} códigos errados no login de {email}. '
                       'Se não foi você, troque a senha.'),
                url='/auth/account/profile', tag='alerta-2fa')
        except Exception as e:
            logger.error(f"2FA: falha ao mandar alerta push: {e}")


def _zerar_falhas(uid):
    execute("UPDATE app_users SET totp_falhas = 0, totp_bloqueado_ate = NULL WHERE id = %s",
            (uid,))


@auth_bp.route('/2fa', methods=['GET', 'POST'])
def segundo_fator():
    pre = _pre_2fa()
    if not pre:
        return redirect(url_for('auth.login_page'))
    uid = pre['uid']
    row = fetch_one("SELECT totp_segredo FROM app_users WHERE id = %s", (uid,))
    if not (row and row.get('totp_segredo')):
        return redirect(url_for('auth.configurar_segundo_fator'))

    if request.method == 'GET':
        return render_template('auth/segundo_fator.html')

    from modules.rate_limiter import _client_ip, is_allowed
    if not is_allowed(f'2fa-ip|{_client_ip()}', 10, 300) or _bloqueado(uid):
        return render_template('auth/segundo_fator.html',
                               error='Muitas tentativas. Aguarde 15 minutos.'), 429

    digitado = (request.form.get('codigo') or '').strip()
    como = None
    if _conferir_codigo_totp(uid, row['totp_segredo'], digitado):
        como = 'código do app'
    elif _conferir_recuperacao(uid, digitado):
        como = 'CÓDIGO DE RECUPERAÇÃO'
    if not como:
        _registrar_falha(uid, pre['email'])
        return render_template('auth/segundo_fator.html',
                               error='Código inválido ou já usado. Use o código atual do app.'), 400

    _zerar_falhas(uid)
    _abrir_sessao(uid, pre['email'], como)
    return redirect(_destino_pos_login(uid))


@auth_bp.route('/2fa/configurar', methods=['GET', 'POST'])
def configurar_segundo_fator():
    """Pareamento: QR → código do app → ativa e mostra os códigos de recuperação."""
    from modules import totp
    pre = _pre_2fa()
    if not pre:
        return redirect(url_for('auth.login_page'))
    uid, email = pre['uid'], pre['email']
    row = fetch_one("SELECT totp_segredo, totp_pendente FROM app_users WHERE id = %s", (uid,))
    if row and row.get('totp_segredo'):
        return redirect(url_for('auth.segundo_fator'))

    # Segredo pendente fica no banco (cifrado), não no cookie: o cookie é legível.
    pendente = (row or {}).get('totp_pendente')
    if not pendente:
        pendente = encrypt_token(totp.novo_segredo())
        execute("UPDATE app_users SET totp_pendente = %s WHERE id = %s", (pendente, uid))
    segredo = decrypt_token(pendente)

    def _tela(error=None, status=200):
        return render_template(
            'auth/configurar_2fa.html', error=error,
            qr_svg=totp.qr_svg(totp.uri(segredo, email)),
            segredo_legivel=' '.join(segredo[i:i + 4] for i in range(0, len(segredo), 4)),
        ), status

    if request.method == 'GET':
        return _tela()

    from modules.rate_limiter import _client_ip, is_allowed
    if not is_allowed(f'2fa-ip|{_client_ip()}', 10, 300):
        return _tela('Muitas tentativas. Aguarde alguns minutos.', 429)

    passo = totp.passo_do_codigo(segredo, request.form.get('codigo'), _agora_do_banco())
    if passo is None:
        return _tela('Código não confere. Confira se o app mostra a conta OPTIMIZER e '
                     'digite o código atual.', 400)

    codigos, hashes = _novos_codigos_recuperacao()
    ativou = execute(
        """UPDATE app_users SET totp_segredo = totp_pendente, totp_pendente = NULL,
                  totp_ativado_em = NOW(), totp_ultimo_passo = %s,
                  totp_recuperacao = %s::jsonb, totp_falhas = 0,
                  totp_bloqueado_ate = NULL, sessao_versao = sessao_versao + 1
           WHERE id = %s AND totp_segredo IS NULL AND totp_pendente = %s""",
        (passo, json.dumps(hashes), uid, pendente))
    if not ativou:
        return redirect(url_for('auth.login_page'))
    logger.warning(f"2FA ativado para {uid}.")

    _abrir_sessao(uid, email, 'app pareado agora')
    return render_template('auth/codigos_recuperacao.html', codigos=codigos,
                           destino=_destino_pos_login(uid))


@auth_bp.route('/encerrar-sessoes', methods=['POST'])
@login_required
def encerrar_sessoes():
    """Derruba as sessões de todos os aparelhos; esta continua aberta."""
    uid = session['user_id']
    versao = _revogar_sessoes(uid)
    session['sv'] = versao
    logger.warning(f"Sessões encerradas a pedido ({uid}).")
    return {'success': True}


@auth_bp.route('/register', methods=['GET'])
def register_page():
    if session.get('user_id'):
        return redirect(url_for('index'))
    if not REGISTRO_ABERTO:
        return render_template('auth/register.html', error=MSG_REGISTRO_FECHADO), 403
    return render_template('auth/register.html')


@auth_bp.route('/register', methods=['POST'])
def register_submit():
    if not REGISTRO_ABERTO:
        return render_template('auth/register.html', error=MSG_REGISTRO_FECHADO), 403

    email = request.form.get('email', '').strip().lower()
    password = request.form.get('password', '')
    password_confirm = request.form.get('password_confirm', '')

    if not email or not password:
        return render_template('auth/register.html', error='Preencha todos os campos.')

    if password != password_confirm:
        return render_template('auth/register.html', error='As senhas não coincidem.')

    if len(password) < 6:
        return render_template('auth/register.html', error='A senha deve ter pelo menos 6 caracteres.')

    # Verificar se email já existe
    existing = fetch_one("SELECT id FROM app_users WHERE email = %s", (email,))
    if existing:
        return render_template('auth/register.html', error='Este email já está cadastrado.')

    # Criar usuário
    new_user = execute_returning(
        "INSERT INTO app_users (email, password_hash) VALUES (%s, %s) RETURNING id, email",
        (email, hash_password(password))
    )

    # Sem login automático: conta nova nasce com acesso_liberado = false.
    return render_template('auth/login.html',
                           error='Conta criada. O acesso precisa ser liberado pelo administrador.')


# --- Conectar Meta (OAuth) ---

@auth_bp.route('/connect-meta', methods=['GET'])
@login_required
def connect_meta_page():
    scopes = 'public_profile,email,ads_read,ads_management,pages_show_list,instagram_basic,instagram_manage_insights,read_insights,pages_manage_ads,leads_retrieval'
    encoded_uri = quote(REDIRECT_URI)
    auth_url = (
        f"https://www.facebook.com/{GRAPH_API_VERSION}/dialog/oauth?"
        f"client_id={APP_ID}&redirect_uri={encoded_uri}&scope={scopes}"
        f"&state={oauth_state('meta')}"
    )
    return render_template('auth/connect_meta.html', auth_url=auth_url)


@auth_bp.route('/callback', endpoint='meta_callback')
def meta_callback():
    """Callback do OAuth Meta — salva token no banco vinculado ao user."""
    import requests as req

    code = request.args.get('code')
    if not code:
        return "Erro: Código de autorização não recebido.", 400

    user_id = session.get('user_id')
    if not user_id:
        return redirect(url_for('auth.login_page'))

    if oauth_state_confere('meta', request.args.get('state')) is None:
        logger.warning(f"Callback Meta com state inválido (user {user_id}).")
        return "Erro: autorização expirada ou inválida. Tente conectar de novo.", 400

    encoded_uri = quote(REDIRECT_URI)
    token_url = (
        f"{GRAPH_BASE}/oauth/access_token?"
        f"client_id={APP_ID}&redirect_uri={encoded_uri}&"
        f"client_secret={APP_SECRET}&code={code}"
    )

    response = req.get(token_url, timeout=15).json()
    access_token = response.get('access_token')

    if not access_token:
        logger.error(f"Meta OAuth error: {response}")
        return render_template('auth/connect_meta.html',
                               error=f"Erro ao obter token: {response.get('error', {}).get('message', 'Desconhecido')}",
                               auth_url=url_for('auth.connect_meta_page'))

    # ── Trocar short-lived (~1-2h) por long-lived token (~60 dias) ──
    expires_at = None
    try:
        ll_url = (
            f"{GRAPH_BASE}/oauth/access_token?"
            f"grant_type=fb_exchange_token&client_id={APP_ID}&"
            f"client_secret={APP_SECRET}&fb_exchange_token={access_token}"
        )
        ll_resp = req.get(ll_url, timeout=15).json()
        if ll_resp.get('access_token'):
            access_token = ll_resp['access_token']
            expires_in = ll_resp.get('expires_in', 5184000)  # default 60 dias
            from datetime import datetime, timedelta
            expires_at = datetime.utcnow() + timedelta(seconds=expires_in)
            logger.info(f"Token long-lived obtido. Expira em {expires_in // 86400} dias ({expires_at.isoformat()})")
        else:
            logger.warning(f"Falha ao trocar por long-lived token: {ll_resp}. Usando short-lived.")
    except Exception as e:
        from modules.seguranca import sem_segredos
        logger.warning(f"Erro ao trocar token: {sem_segredos(e)}. Usando short-lived.")

    # Buscar meta_user_id
    me = req.get(f"{GRAPH_BASE}/me?access_token={access_token}", timeout=15).json()
    meta_user_id = me.get('id', 'unknown')

    # Buscar escopos efetivamente CONCEDIDOS pelo usuário (prova de consentimento
    # granular — Platform Terms Seção 4: só usar permissões autorizadas)
    token_scope = None
    try:
        perms = req.get(
            f"{GRAPH_BASE}/me/permissions?access_token={access_token}",
            timeout=15
        ).json()
        granted = [p['permission'] for p in perms.get('data', []) if p.get('status') == 'granted']
        if granted:
            token_scope = ','.join(sorted(granted))
    except Exception as e:
        logger.warning(f"Falha ao buscar permissões concedidas: {e}")

    # Upsert token no banco (criptografado em repouso)
    encrypted = encrypt_token(access_token)
    existing = fetch_one("SELECT id FROM user_meta_tokens WHERE user_id = %s", (user_id,))
    if existing:
        execute(
            """UPDATE user_meta_tokens
               SET access_token = %s, meta_user_id = %s, updated_at = NOW(),
                   expires_at = %s, token_scope = %s
               WHERE user_id = %s""",
            (encrypted, meta_user_id, expires_at, token_scope, user_id)
        )
    else:
        execute(
            """INSERT INTO user_meta_tokens (user_id, meta_user_id, access_token, expires_at, token_scope)
               VALUES (%s, %s, %s, %s, %s)""",
            (user_id, meta_user_id, encrypted, expires_at, token_scope)
        )

    # Registra o momento do consentimento (usuário completou o diálogo OAuth da
    # Meta, que exibe exatamente quais dados serão compartilhados)
    try:
        execute("UPDATE app_users SET meta_consent_at = NOW() WHERE id = %s", (user_id,))
    except Exception as e:
        logger.warning(f"Falha ao registrar consent (coluna pode não existir ainda): {e}")

    # O token não vai para a sessão (cookie legível); obter_token lê do banco.
    esquecer_token_meta(user_id)

    # Compatibilidade: salvar token.json para funções legadas
    import json
    try:
        with open('token.json', 'w') as f:
            json.dump({'access_token': access_token}, f)
    except Exception:
        pass

    # Inicializar API Meta
    from facebook_business.api import FacebookAdsApi
    FacebookAdsApi.init(APP_ID, APP_SECRET, access_token)

    return redirect(url_for('index'))


# --- Minha Conta ---

@auth_bp.route('/account/profile', methods=['GET'])
@login_required
def account_profile():
    """Página Minha Conta — perfil, senha, conexão Meta."""
    user_id = session['user_id']

    # Dados do usuário
    user = fetch_one(
        "SELECT email, plan, created_at, totp_ativado_em, "
        "COALESCE(jsonb_array_length(totp_recuperacao), 0) AS codigos_restantes "
        "FROM app_users WHERE id = %s",
        (user_id,)
    )
    if not user:
        return redirect(url_for('auth.login_page'))

    plan_labels = {
        'free': 'Plano Gratuito',
        'pro': 'Plano Profissional',
        'enterprise': 'Plano Enterprise'
    }

    # Dados Meta
    meta_row = fetch_one(
        "SELECT meta_user_id, updated_at, expires_at FROM user_meta_tokens WHERE user_id = %s",
        (user_id,)
    )

    # URL de re-autenticação Meta
    scopes = 'public_profile,email,ads_read,ads_management,pages_show_list,instagram_basic,instagram_manage_insights,read_insights,pages_manage_ads,leads_retrieval'
    encoded_uri = quote(REDIRECT_URI)
    reauth_url = (
        f"https://www.facebook.com/{GRAPH_API_VERSION}/dialog/oauth?"
        f"client_id={APP_ID}&redirect_uri={encoded_uri}&scope={scopes}"
        f"&auth_type=reauthorize&state={oauth_state('meta')}"
    )

    created_str = user['created_at'].strftime('%d/%m/%Y') if user.get('created_at') else '—'

    # Calcular dias restantes do token
    meta_expires_str = None
    meta_expires_days = None
    if meta_row and meta_row.get('expires_at'):
        from datetime import datetime
        meta_expires_str = meta_row['expires_at'].strftime('%d/%m/%Y %H:%M')
        delta = meta_row['expires_at'].replace(tzinfo=None) - datetime.utcnow()
        meta_expires_days = max(0, delta.days)

    # Dados Google Ads
    ga_connected = False
    ga_customer_id = None
    ga_connected_at = None
    ga_configured = False
    try:
        from modules.google_ads import is_google_ads_configured, get_google_ads_config_from_db
        ga_configured = is_google_ads_configured()
        if ga_configured:
            account_id = session.get('account_id', '')
            ga_config = get_google_ads_config_from_db(user_id, account_id)
            if ga_config and ga_config.get('refresh_token'):
                ga_connected = True
                ga_customer_id = ga_config.get('customer_id')
                ga_connected_at = ga_config.get('connected_at')
                if ga_connected_at:
                    try:
                        from datetime import datetime as _dt
                        ga_connected_at = _dt.fromisoformat(ga_connected_at).strftime('%d/%m/%Y %H:%M')
                    except Exception:
                        pass
    except Exception:
        pass

    from modules.robo_meta import situacao as situacao_do_robo
    return render_template('account/profile.html',
        robo=situacao_do_robo(),
        user_email=user['email'],
        plan=user.get('plan', 'free'),
        plan_label=plan_labels.get(user.get('plan', 'free'), 'Plano Gratuito'),
        created_at=created_str,
        meta_connected=bool(meta_row),
        meta_user_id=meta_row['meta_user_id'] if meta_row else None,
        meta_updated_at=meta_row['updated_at'].strftime('%d/%m/%Y %H:%M') if meta_row and meta_row.get('updated_at') else None,
        meta_expires_at=meta_expires_str,
        meta_expires_days=meta_expires_days,
        reauth_url=reauth_url,
        ga_configured=ga_configured,
        ga_connected=ga_connected,
        ga_customer_id=ga_customer_id,
        ga_connected_at=ga_connected_at,
        totp_ativado_em=(user['totp_ativado_em'].astimezone(_BR_TZ).strftime('%d/%m/%Y')
                         if user.get('totp_ativado_em') else None),
        codigos_restantes=user.get('codigos_restantes') or 0,
    )


@auth_bp.route('/change-password', methods=['POST'])
@login_required
def change_password():
    """Altera senha do usuário logado."""
    import json as _json
    data = request.get_json() or {}
    current_pwd = data.get('current_password', '')
    new_pwd = data.get('new_password', '')

    if not current_pwd or not new_pwd:
        return {'error': 'Preencha todos os campos.'}, 400

    if len(new_pwd) < 10:
        return {'error': 'A nova senha deve ter pelo menos 10 caracteres.'}, 400

    user = fetch_one(
        "SELECT password_hash FROM app_users WHERE id = %s",
        (session['user_id'],)
    )
    if not user or not verify_password(current_pwd, user['password_hash']):
        return {'error': 'Senha atual incorreta.'}, 400

    execute(
        "UPDATE app_users SET password_hash = %s, updated_at = NOW() WHERE id = %s",
        (hash_password(new_pwd), session['user_id'])
    )
    # Senha nova derruba as sessões abertas em outros aparelhos (quem trocou
    # porque desconfiou de vazamento não precisa lembrar de fazer mais nada).
    session['sv'] = _revogar_sessoes(session['user_id'])
    return {'success': True}


@auth_bp.route('/disconnect-meta', methods=['POST'])
@login_required
def disconnect_meta():
    """Remove token Meta do banco e da sessão."""
    user_id = session['user_id']
    execute("DELETE FROM user_meta_tokens WHERE user_id = %s", (user_id,))
    esquecer_token_meta(user_id)
    session.pop('access_token', None)
    session.pop('account_id', None)
    session.pop('account_name', None)

    # Limpar token.json legado
    if os.path.exists('token.json'):
        try:
            os.remove('token.json')
        except Exception:
            pass

    return {'success': True}


@auth_bp.route('/robo-meta', methods=['POST'])
@login_required
def robo_meta():
    """Conecta, atualiza ou remove o token do robô da agência."""
    from modules import robo_meta as robo
    corpo = request.get_json(silent=True) or {}
    acao = corpo.get('acao')
    try:
        if acao == 'salvar':
            token = str(corpo.get('token') or '').strip()
            if not token:
                return {'error': 'Cole o token.'}, 400
            robo.salvar(token)
        elif acao == 'atualizar':
            robo.atualizar_contas()
        elif acao == 'remover':
            robo.remover()
        else:
            return {'error': 'Pedido inválido.'}, 400
    except robo.ErroRobo as e:
        return {'error': str(e)}, 400
    except Exception as e:
        from modules.seguranca import sem_segredos
        logger.error(f"[robo] {acao} falhou: {sem_segredos(e)}")
        return {'error': 'A Meta ou o banco não respondeu. Tente de novo.'}, 502
    logger.warning(f"[robo] {acao} por {session['user_id']}.")
    return {'success': True}


# --- Presets da Conta de Anúncios ---

@auth_bp.route('/account/presets', methods=['GET'])
@login_required
def account_presets():
    """Página de gestão de presets por conta de anúncios."""
    from modules.account_settings import list_imported_accounts, get_or_create_imported_account
    user_id = session['user_id']
    accounts = list_imported_accounts(user_id)

    # Tentar preencher nomes faltantes via Meta API
    access_token = token_meta_do_usuario(user_id)
    if access_token:
        from facebook_business.api import FacebookAdsApi
        from facebook_business.adobjects.adaccount import AdAccount
        try:
            FacebookAdsApi.init(APP_ID, APP_SECRET, access_token)
            for acc in accounts:
                if not acc.get('account_name') or acc['account_name'] == acc['meta_account_id']:
                    try:
                        meta_acc = AdAccount(f"act_{acc['meta_account_id']}")
                        info = meta_acc.api_get(fields=['name'])
                        real_name = info.get('name')
                        if real_name:
                            acc['account_name'] = real_name
                            get_or_create_imported_account(user_id, acc['meta_account_id'], real_name)
                    except Exception:
                        pass
        except Exception:
            pass

    return render_template('account/presets.html', accounts=accounts)


# --- Histórico de Uploads ---

@auth_bp.route('/account/history', methods=['GET'])
@login_required
def account_history():
    """Página de histórico de uploads do usuário."""
    from modules.account_settings import get_upload_history
    user_id = session['user_id']
    history = get_upload_history(user_id, limit=100)
    return render_template('account/history.html', history=history)


# --- Logout ---

@auth_bp.route('/logout')
def logout():
    session.clear()
    # Limpar token.json legado
    if os.path.exists('token.json'):
        try:
            os.remove('token.json')
        except Exception:
            pass
    return redirect(url_for('auth.login_page'))
