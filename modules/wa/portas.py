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
