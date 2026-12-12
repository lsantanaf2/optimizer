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
