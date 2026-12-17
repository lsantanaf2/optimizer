"""
Entrar com Google: confirma o e-mail pela conta Google, no lugar da senha.

Só entra quem já tem usuário no Optimizer com aquele e-mail; o Google não cria
conta. Depois do Google vem o mesmo segundo fator do login com senha.

Reaproveita o projeto do Google Ads: mesmo client e mesmo endereço de retorno
(/callback/google-ads, já cadastrado no Google). O callback separa pelo state.
"""

from urllib.parse import urlencode

import requests

from modules.google_ads import (GOOGLE_ADS_CLIENT_ID, GOOGLE_ADS_CLIENT_SECRET,
                                GOOGLE_ADS_REDIRECT_URI)


class ErroGoogle(Exception):
    """Mensagem pronta para a tela de login."""


def configurado():
    return bool(GOOGLE_ADS_CLIENT_ID and GOOGLE_ADS_CLIENT_SECRET)


def url_de_login(state):
    return 'https://accounts.google.com/o/oauth2/v2/auth?' + urlencode({
        'client_id': GOOGLE_ADS_CLIENT_ID,
        'redirect_uri': GOOGLE_ADS_REDIRECT_URI,
        'scope': 'openid email',
        'response_type': 'code',
        'prompt': 'select_account',
        'state': state,
    })


def email_confirmado(code):
    """E-mail da conta Google que acabou de entrar, já confirmado pelo Google."""
    r = requests.post('https://oauth2.googleapis.com/token', data={
        'code': code, 'client_id': GOOGLE_ADS_CLIENT_ID, 'client_secret': GOOGLE_ADS_CLIENT_SECRET,
        'redirect_uri': GOOGLE_ADS_REDIRECT_URI, 'grant_type': 'authorization_code'}, timeout=15)
    if r.status_code != 200:
        raise ErroGoogle('O Google não confirmou a entrada. Tente de novo.')
    info = requests.get('https://openidconnect.googleapis.com/v1/userinfo',
                        headers={'Authorization': f"Bearer {r.json().get('access_token')}"}, timeout=15)
    dados = info.json() if info.ok else {}
    email = (dados.get('email') or '').strip().lower()
    if not email or dados.get('email_verified') is not True:
        raise ErroGoogle('O Google não confirmou o e-mail desta conta.')
    return email
