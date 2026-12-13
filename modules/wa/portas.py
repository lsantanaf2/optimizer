"""
Único ponto em que o módulo de WhatsApp encosta no Optimizer.

Num projeto próprio, este é o arquivo a reescrever: quatro funções de banco,
duas de cifra e as credenciais do app da Meta. O resto do pacote só importa
daqui.
"""

import os

from modules.database import (execute, execute_returning, fetch_all,  # noqa: F401
                              fetch_one, get_cursor)
from modules.token_crypto import decrypt_token as decifrar  # noqa: F401
from modules.token_crypto import encrypt_token as cifrar  # noqa: F401


def app_id():
    return (os.getenv('APP_ID') or '').strip()


def app_secret():
    return (os.getenv('APP_SECRET') or '').strip()


def portfolio_id():
    """Portfólio da Meta em que os links da tela abrem. Sem ele a Meta abre o
    último portfólio usado, que pode ser o de um cliente."""
    return (os.getenv('WA_PORTFOLIO_ID') or '817082402819571').strip()


# ── Usuários ─────────────────────────────────────────────────────────────────
# Login, senha e segundo fator são do Optimizer. O módulo só precisa saber quem
# é da casa, criar o usuário de um convite e desligar quem saiu da equipe.

ESCOPO = 'wa'       # app_users.escopo de quem só enxerga o WhatsApp


def usuario_da_casa(user_id):
    """True para a equipe do Optimizer (quem administra os clientes)."""
    row = fetch_one('SELECT escopo, acesso_liberado FROM app_users WHERE id = %s', (str(user_id),))
    return bool(row and row['acesso_liberado'] and not row['escopo'])


def emails(user_ids):
    ids = [str(i) for i in user_ids if i]
    if not ids:
        return {}
    return {str(r['id']): r['email'] for r in fetch_all(
        'SELECT id, email FROM app_users WHERE id = ANY(%s::uuid[])', (ids,))}


def email_em_uso(email):
    return fetch_one('SELECT 1 AS x FROM app_users WHERE email = %s', (email,)) is not None


def criar_usuario(cur, email, senha):
    """Usuário novo que só enxerga o WhatsApp, já liberado. Devolve o id.
    Roda no cursor de quem chama, para nascer junto com o vínculo ao cliente."""
    from modules.auth import hash_password
    cur.execute(
        """INSERT INTO app_users (email, password_hash, acesso_liberado, escopo)
           VALUES (%s, %s, TRUE, %s) RETURNING id""", (email, hash_password(senha), ESCOPO))
    return str(cur.fetchone()['id'])


def reativar_usuario(cur, email, senha):
    """Quem já foi de uma equipe e saiu volta com senha e segundo fator novos.
    Só vale para usuário do WhatsApp, desligado e sem equipe; senão devolve None."""
    from modules.auth import hash_password
    cur.execute(
        """UPDATE app_users u SET password_hash = %s, acesso_liberado = TRUE,
                  sessao_versao = sessao_versao + 1, totp_segredo = NULL, totp_pendente = NULL,
                  totp_ativado_em = NULL, totp_recuperacao = NULL, totp_falhas = 0,
                  totp_bloqueado_ate = NULL, updated_at = NOW()
           WHERE u.email = %s AND u.escopo = %s AND NOT u.acesso_liberado
             AND NOT EXISTS (SELECT 1 FROM wa_membros m WHERE m.user_id = u.id)
           RETURNING u.id""", (hash_password(senha), email, ESCOPO))
    row = cur.fetchone()
    return str(row['id']) if row else None


def desligar_usuario(cur, user_id):
    """Tira o acesso e derruba as sessões. Só mexe em usuário do WhatsApp:
    nunca desliga alguém da casa por engano."""
    cur.execute(
        """UPDATE app_users SET acesso_liberado = FALSE, sessao_versao = sessao_versao + 1
           WHERE id = %s AND escopo = %s""", (str(user_id), ESCOPO))
    try:
        from modules.auth import _esquecer_conta
        _esquecer_conta(user_id)
    except Exception:
        pass
    return cur.rowcount


def dentro_do_limite(chave, maximo, janela_s):
    from modules.rate_limiter import is_allowed
    return is_allowed(chave, maximo, janela_s)


def ip_do_pedido():
    from modules.rate_limiter import _client_ip
    return _client_ip()
