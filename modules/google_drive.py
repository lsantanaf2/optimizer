"""
Google Drive só para leitura: listar uma pasta e baixar arquivos dela.

Uso: "Subir criativos" puxa vídeos de uma pasta compartilhada com quem está
logado (ex.: o Drive do cliente, onde só temos acesso de leitor) direto para a
VPS, que repassa à Meta e apaga o arquivo no fim. Nada passa pelo nosso Drive.

O login reaproveita o projeto do Google Ads: mesmo client e mesmo endereço de
retorno (/callback/google-ads), que já está cadastrado no console do Google.
O callback separa os dois pelo state. Escopo: drive.readonly.

O refresh token fica cifrado em google_drive_tokens, uma linha por usuário.
"""

import re
import time
from urllib.parse import urlencode

import requests

from modules.google_ads import (GOOGLE_ADS_CLIENT_ID, GOOGLE_ADS_CLIENT_SECRET,
                                GOOGLE_ADS_REDIRECT_URI)

ESCOPO = 'https://www.googleapis.com/auth/drive.readonly'
API = 'https://www.googleapis.com/drive/v3'
PASTA_MIME = 'application/vnd.google-apps.folder'
ATALHO_MIME = 'application/vnd.google-apps.shortcut'
MAX_ARQUIVOS = 2000
MAX_NIVEIS = 6

_ID_RE = re.compile(r'^[A-Za-z0-9_-]{10,100}$')
_acesso = {}                # user_id → (access_token, expira_em), por worker


class DriveDesconectado(Exception):
    """Sem conexão com o Google, ou o Google revogou: precisa conectar de novo."""


class ErroDrive(Exception):
    """O Google recusou o pedido; a mensagem já vem pronta para a tela."""


def configurado():
    return bool(GOOGLE_ADS_CLIENT_ID and GOOGLE_ADS_CLIENT_SECRET)


# ── Login ────────────────────────────────────────────────────────────────────

def url_de_login(state):
    return 'https://accounts.google.com/o/oauth2/v2/auth?' + urlencode({
        'client_id': GOOGLE_ADS_CLIENT_ID,
        'redirect_uri': GOOGLE_ADS_REDIRECT_URI,
        'scope': f'{ESCOPO} openid email',
        'response_type': 'code',
        'access_type': 'offline',
        'prompt': 'consent',            # garante o refresh token mesmo reconectando
        'include_granted_scopes': 'false',
        'state': state,
    })


def concluir_login(user_id, code):
    """Troca o code pelos tokens e guarda. Devolve o e-mail da conta Google."""
    r = requests.post('https://oauth2.googleapis.com/token', data={
        'code': code, 'client_id': GOOGLE_ADS_CLIENT_ID, 'client_secret': GOOGLE_ADS_CLIENT_SECRET,
        'redirect_uri': GOOGLE_ADS_REDIRECT_URI, 'grant_type': 'authorization_code'}, timeout=15)
    dados = r.json() if r.content else {}
    if r.status_code != 200:
        raise ErroDrive(f"O Google recusou a conexão: {dados.get('error_description') or dados.get('error') or r.status_code}")
    if ESCOPO not in (dados.get('scope') or ''):
        raise ErroDrive('A permissão de ler o Drive não foi marcada. Conecte de novo e deixe a caixa do Drive marcada.')
    if not dados.get('refresh_token'):
        raise ErroDrive('O Google não mandou a autorização permanente. Conecte de novo.')
    email = ''
    try:
        info = requests.get('https://openidconnect.googleapis.com/v1/userinfo',
                            headers={'Authorization': f"Bearer {dados['access_token']}"}, timeout=15)
        email = (info.json() or {}).get('email', '') if info.ok else ''
    except Exception:
        pass
    from modules.database import execute
    from modules.token_crypto import encrypt_token
    execute("""
        INSERT INTO google_drive_tokens (user_id, refresh_token, email, conectado_em)
        VALUES (%s, %s, %s, NOW())
        ON CONFLICT (user_id) DO UPDATE
            SET refresh_token = EXCLUDED.refresh_token, email = EXCLUDED.email, conectado_em = NOW()
    """, (str(user_id), encrypt_token(dados['refresh_token']), email))
    _acesso[str(user_id)] = (dados['access_token'], time.time() + int(dados.get('expires_in', 3600)) - 120)
    return email


def situacao(user_id):
    """{'conectado': bool, 'email': str}."""
    from modules.database import fetch_one
    linha = fetch_one("SELECT email FROM google_drive_tokens WHERE user_id = %s", (str(user_id),))
    return {'conectado': bool(linha), 'email': (linha or {}).get('email') or ''}


def desconectar(user_id):
    """Apaga o acesso guardado e avisa o Google para revogar."""
    from modules.database import execute, fetch_one
    from modules.token_crypto import decrypt_token
    linha = fetch_one("SELECT refresh_token FROM google_drive_tokens WHERE user_id = %s", (str(user_id),))
    execute("DELETE FROM google_drive_tokens WHERE user_id = %s", (str(user_id),))
    _acesso.pop(str(user_id), None)
    if linha:
        try:
            requests.post('https://oauth2.googleapis.com/revoke',
                          data={'token': decrypt_token(linha['refresh_token'])}, timeout=10)
        except Exception:
            pass                        # já saiu do banco; o Google expira sozinho


def _token(user_id):
    user_id = str(user_id)
    guardado = _acesso.get(user_id)
    if guardado and guardado[1] > time.time():
        return guardado[0]
    from modules.database import execute, fetch_one
    from modules.token_crypto import decrypt_token
    linha = fetch_one("SELECT refresh_token FROM google_drive_tokens WHERE user_id = %s", (user_id,))
    if not linha:
        raise DriveDesconectado('Conecte o Google Drive.')
    r = requests.post('https://oauth2.googleapis.com/token', data={
        'client_id': GOOGLE_ADS_CLIENT_ID, 'client_secret': GOOGLE_ADS_CLIENT_SECRET,
        'refresh_token': decrypt_token(linha['refresh_token']), 'grant_type': 'refresh_token'}, timeout=15)
    dados = r.json() if r.content else {}
    if r.status_code != 200:
        if dados.get('error') == 'invalid_grant':
            # Revogado, senha trocada ou o projeto do Google está em modo de teste (vence em 7 dias)
            execute("DELETE FROM google_drive_tokens WHERE user_id = %s", (user_id,))
            raise DriveDesconectado('O acesso ao Google Drive venceu. Conecte de novo.')
        raise ErroDrive(f'O Google não renovou o acesso ({r.status_code}).')
    _acesso[user_id] = (dados['access_token'], time.time() + int(dados.get('expires_in', 3600)) - 120)
    return dados['access_token']


def _get(user_id, caminho, params=None, headers=None, timeout=30, **kw):
    for tentativa in range(2):
        r = requests.get(f'{API}/{caminho}', params=params, timeout=timeout,
                         headers={'Authorization': f'Bearer {_token(user_id)}', **(headers or {})}, **kw)
        if r.status_code != 401:
            break
        r.close()
        _acesso.pop(str(user_id), None)     # o guardado venceu antes da hora: renova uma vez
    if r.status_code == 401:
        raise DriveDesconectado('O acesso ao Google Drive venceu. Conecte de novo.')
    if r.status_code >= 400:
        try:
            erro = r.json().get('error', {})
        except ValueError:
            erro = {}
        motivo = (erro.get('errors') or [{}])[0].get('reason', '')
        if motivo == 'accessNotConfigured':
            raise ErroDrive('A API do Google Drive não está ativada no projeto do Google. '
                            + (erro.get('message') or ''))
        if r.status_code == 404:
            raise ErroDrive('Pasta ou arquivo não encontrado, ou a sua conta Google não tem acesso a ele.')
        if motivo in ('cannotDownloadFile', 'cannotCopyFile') or r.status_code == 403:
            raise ErroDrive('O Google não deixou baixar: ' + (erro.get('message') or motivo or '403'))
        raise ErroDrive(f"Google Drive: {erro.get('message') or r.status_code}")
    return r


# ── Leitura ──────────────────────────────────────────────────────────────────

def id_da_pasta(link):
    """ID a partir do link (ou do próprio ID). None se não reconhece."""
    link = (link or '').strip()
    m = re.search(r'/folders/([A-Za-z0-9_-]+)', link) or re.search(r'[?&]id=([A-Za-z0-9_-]+)', link)
    candidato = m.group(1) if m else link
    return candidato if _ID_RE.match(candidato) else None


def metadados(user_id, arquivo_id):
    r = _get(user_id, f'files/{arquivo_id}', {
        'fields': 'id,name,mimeType,size,shortcutDetails', 'supportsAllDrives': 'true'})
    return r.json()


def listar(user_id, pasta_id):
    """Todos os arquivos da pasta e das subpastas.

    Devolve {'nome': nome da pasta, 'arquivos': [{id, nome, tamanho, mime, caminho}]},
    onde caminho é a subpasta relativa ("DEZ/Lote 3/PT"; "" na raiz).
    """
    raiz = metadados(user_id, pasta_id)
    if raiz.get('mimeType') == ATALHO_MIME:
        raiz = metadados(user_id, raiz['shortcutDetails']['targetId'])
    if raiz.get('mimeType') != PASTA_MIME:
        raise ErroDrive('O link não é de uma pasta.')
    arquivos, vistas = [], {raiz['id']}
    fila = [(raiz['id'], '', 0)]
    while fila:
        atual, caminho, nivel = fila.pop(0)
        pagina = None
        while True:
            params = {'q': f"'{atual}' in parents and trashed = false",
                      'fields': 'nextPageToken,files(id,name,mimeType,size,shortcutDetails)',
                      'pageSize': 1000, 'supportsAllDrives': 'true', 'includeItemsFromAllDrives': 'true',
                      'orderBy': 'name'}
            if pagina:
                params['pageToken'] = pagina
            dados = _get(user_id, 'files', params).json()
            for f in dados.get('files', []):
                alvo = f
                if f.get('mimeType') == ATALHO_MIME:
                    det = f.get('shortcutDetails') or {}
                    if det.get('targetMimeType') == PASTA_MIME:
                        alvo = {'id': det.get('targetId'), 'name': f['name'], 'mimeType': PASTA_MIME}
                    else:
                        try:
                            alvo = metadados(user_id, det.get('targetId'))
                            alvo['name'] = f['name']
                        except ErroDrive:
                            continue
                if alvo.get('mimeType') == PASTA_MIME:
                    if nivel + 1 <= MAX_NIVEIS and alvo['id'] not in vistas:
                        vistas.add(alvo['id'])
                        fila.append((alvo['id'], f"{caminho}/{alvo['name']}".strip('/'), nivel + 1))
                    continue
                if not alvo.get('size'):
                    continue            # Docs, Planilhas etc. não têm arquivo para baixar
                arquivos.append({'id': alvo['id'], 'nome': alvo['name'], 'tamanho': int(alvo['size']),
                                 'mime': alvo.get('mimeType', ''), 'caminho': caminho})
                if len(arquivos) >= MAX_ARQUIVOS:
                    raise ErroDrive(f'A pasta tem mais de {MAX_ARQUIVOS} arquivos. Cole o link de uma subpasta.')
            pagina = dados.get('nextPageToken')
            if not pagina:
                break
    return {'nome': raiz.get('name', ''), 'arquivos': arquivos}


def baixar_trecho(user_id, arquivo_id, inicio, fim, destino):
    """Baixa os bytes [inicio, fim] e grava em `destino` (arquivo aberto no fim).

    Devolve quantos bytes gravou. Nunca grava além do pedido.
    """
    r = _get(user_id, f'files/{arquivo_id}', {'alt': 'media', 'supportsAllDrives': 'true',
                                              'acknowledgeAbuse': 'false'},
             headers={'Range': f'bytes={inicio}-{fim}'}, stream=True, timeout=(15, 60))
    with r:
        if r.status_code == 200 and inicio > 0:
            raise ErroDrive('O Google ignorou o pedido de trecho do arquivo.')
        gravado, falta = 0, fim - inicio + 1
        for bloco in r.iter_content(1024 * 1024):
            bloco = bloco[:falta - gravado]
            destino.write(bloco)
            gravado += len(bloco)
            if gravado >= falta:
                break
    return gravado
