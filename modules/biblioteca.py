"""
Página "Subir criativos": vídeos do computador para a biblioteca de mídia.

Só sobe vídeo — não cria campanha, conjunto nem anúncio.

O arquivo passa pela VPS porque o token da Meta não pode ir para o navegador.
Para não esperar o arquivo inteiro chegar, são duas filas ao mesmo tempo:
  - /parte    recebe pedaços do navegador e grava em disco;
  - /avancar  manda para a Meta o que já chegou, um vídeo de cada vez.
O estado fica em disco (os workers não dividem memória) e as duas rotas podem
ser repetidas sem duplicar nada. Um deploy apaga o disco do container: aí a
resposta é 410 e a página recomeça aquele arquivo.
"""

import json
import os
import re
import shutil
import tempfile
import time
import unicodedata
import uuid
from contextlib import contextmanager

from flask import Blueprint, jsonify, render_template, request, session

from modules.auth import meta_required
from modules.meta_client import GRAPH_BASE, meta_get_paginated
from modules.meta_guard import MetaRateLimited
from modules.video_upload import EnvioVideo, ErroUpload

try:
    import fcntl
except ImportError:             # pragma: no cover — Windows, só em teste
    fcntl = None

biblioteca_bp = Blueprint('biblioteca', __name__)

PASTA = os.path.join(tempfile.gettempdir(), 'optimizer_biblioteca')
EXTENSOES = {'.mp4', '.mov', '.m4v', '.avi', '.mkv', '.webm'}
PARTE_MAX = 16 * 1024 * 1024
ARQUIVO_MAX = 4 * 1024 ** 3
ESPACO_LIVRE_MIN = 5 * 1024 ** 3
TEMPO_AVANCAR = 15              # s por request: curto o bastante para a barra andar
ORFAO_APOS = 6 * 3600

_ID_RE = re.compile(r'^[0-9a-f]{32}$')


# ── Disco ────────────────────────────────────────────────────────────────────

def _caminho(envio, ext):
    return os.path.join(PASTA, f'{envio}.{ext}')


def _ler(envio):
    """Estado do envio, só para quem o abriu. None se não existe."""
    if not _ID_RE.match(str(envio or '')):
        return None
    try:
        with open(_caminho(envio, 'json'), encoding='utf-8') as f:
            dados = json.load(f)
    except (OSError, ValueError):
        return None
    if dados.get('user_id') != str(session.get('user_id')):
        return None
    return dados


def _gravar(envio, dados):
    tmp = _caminho(envio, f'{uuid.uuid4().hex}.tmp')
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(dados, f)
    os.replace(tmp, _caminho(envio, 'json'))


def _apagar(envio, *exts):
    for ext in exts:
        try:
            os.remove(_caminho(envio, ext))
        except OSError:
            pass


def _limpar_orfaos():
    agora = time.time()
    for nome in os.listdir(PASTA):
        caminho = os.path.join(PASTA, nome)
        try:
            if agora - os.path.getmtime(caminho) > ORFAO_APOS:
                os.remove(caminho)
        except OSError:
            pass


@contextmanager
def _trava(envio, qual):
    """Trava sem espera, válida entre workers. Entrega False se já está em uso."""
    with open(_caminho(envio, f'{qual}.lock'), 'a') as f:
        if fcntl is not None:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                yield False
                return
        yield True              # fechar o arquivo solta a trava


# ── Nomes ────────────────────────────────────────────────────────────────────

def _chave(nome):
    return unicodedata.normalize('NFC', nome or '').strip().casefold()


def _ja_na_conta(nomes, videos):
    """{nome do arquivo: id} dos que já estão na conta, com ou sem extensão."""
    por_titulo = {}
    for v in videos:
        # Vídeo que a Meta não conseguiu processar não serve: pode subir de novo.
        if (v.get('status') or {}).get('video_status') == 'error':
            continue
        if v.get('title'):
            por_titulo.setdefault(_chave(v['title']), v.get('id'))
    achados = {}
    for nome in nomes:
        vid = por_titulo.get(_chave(nome)) or por_titulo.get(_chave(os.path.splitext(nome)[0]))
        if vid:
            achados[nome] = vid
    return achados


# ── Rotas ────────────────────────────────────────────────────────────────────

def _erro(msg, status, **extra):
    return jsonify({'error': msg, **extra}), status


def _token(conta=None):
    """Token Meta de quem está logado (ou do robô, se a conta é dele), ou None."""
    if not session.get('user_id'):
        return None
    from app import obter_token
    return obter_token(conta)


@biblioteca_bp.route('/subir-criativos')
@meta_required
def pagina():
    return render_template('biblioteca.html')


@biblioteca_bp.route('/api/subir-criativos/contas')
def contas():
    token = _token()
    if not token:
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    try:
        lista = meta_get_paginated(f'{GRAPH_BASE}/me/adaccounts', {
            'fields': 'name,account_id,account_status', 'limit': 200, 'access_token': token})
    except MetaRateLimited as e:
        return _erro(str(e), 429, pausa=e.seconds)
    except Exception as e:
        return _erro(str(e), 502)
    from modules.robo_meta import contas_do_robo
    ids = {c['account_id'] for c in lista}
    lista += [c for c in contas_do_robo() if c['account_id'] not in ids]
    return jsonify({'contas': [{'id': c['account_id'], 'nome': c.get('name') or c['account_id'],
                                'ativa': c.get('account_status') == 1} for c in lista]})


@biblioteca_bp.route('/api/subir-criativos/existentes', methods=['POST'])
def existentes():
    corpo = request.get_json(silent=True) or {}
    conta, nomes = str(corpo.get('conta') or ''), corpo.get('nomes')
    token = _token(conta)
    if not token:
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    if not conta.isdigit() or not isinstance(nomes, list):
        return _erro('Pedido inválido.', 400)
    try:
        videos = meta_get_paginated(f'{GRAPH_BASE}/act_{conta}/advideos', {
            'fields': 'id,title,status', 'limit': 200, 'access_token': token}, timeout=60)
    except MetaRateLimited as e:
        return _erro(str(e), 429, pausa=e.seconds)
    except Exception as e:
        return _erro(str(e), 502)
    return jsonify({'existentes': _ja_na_conta([str(n) for n in nomes], videos)})


@biblioteca_bp.route('/api/subir-criativos/iniciar', methods=['POST'])
def iniciar():
    if not _token():
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    corpo = request.get_json(silent=True) or {}
    conta, nome, tamanho = str(corpo.get('conta') or ''), corpo.get('nome'), corpo.get('tamanho')
    if not conta.isdigit() or not isinstance(nome, str) or not isinstance(tamanho, int):
        return _erro('Pedido inválido.', 400)
    if os.path.splitext(nome)[1].lower() not in EXTENSOES:
        return _erro('Formato de vídeo não aceito.', 400)
    if not 0 < tamanho <= ARQUIVO_MAX:
        return _erro('Arquivo vazio ou maior que 4 GB.', 400)
    os.makedirs(PASTA, exist_ok=True)
    _limpar_orfaos()
    if shutil.disk_usage(PASTA).free < ESPACO_LIVRE_MIN + tamanho:
        return _erro('O servidor está sem espaço em disco.', 507)
    envio = uuid.uuid4().hex
    open(_caminho(envio, 'bin'), 'wb').close()
    _gravar(envio, {'user_id': str(session['user_id']), 'conta': conta, 'nome': nome,
                    'tamanho': tamanho, 'meta': {}})
    return jsonify({'envio': envio})


@biblioteca_bp.route('/api/subir-criativos/<envio>/parte', methods=['POST'])
def parte(envio):
    """Recebe um pedaço e devolve quantos bytes já chegaram.

    Posição diferente da esperada não é erro: a resposta diz de onde continuar.
    """
    if not session.get('user_id'):
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    dados = _ler(envio)
    if not dados:
        return _erro('Envio não encontrado no servidor.', 410)
    if (request.content_length or 0) > PARTE_MAX:
        return _erro('Parte grande demais.', 413)
    pedaco = request.get_data(cache=False)
    inicio = request.args.get('inicio', type=int)
    with _trava(envio, 'bin') as livre:
        if not livre:
            return _erro('Parte anterior ainda sendo gravada.', 503)
        try:
            # r+b: se o arquivo sumiu, erra em vez de criar um vazio
            with open(_caminho(envio, 'bin'), 'r+b') as f:
                recebido = f.seek(0, os.SEEK_END)
                if inicio == recebido:
                    if recebido + len(pedaco) > dados['tamanho']:
                        return _erro('O arquivo mudou de tamanho durante o envio.', 400)
                    f.write(pedaco)
                    recebido += len(pedaco)
        except FileNotFoundError:
            return _erro('Envio não encontrado no servidor.', 410)
    return jsonify({'recebido': recebido})


@biblioteca_bp.route('/api/subir-criativos/<envio>/avancar', methods=['POST'])
def avancar(envio):
    """Manda para a Meta o que já chegou, por até TEMPO_AVANCAR segundos."""
    if not _token():
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    dados = _ler(envio)
    if not dados:
        return _erro('Envio não encontrado no servidor.', 410)
    token = _token(dados['conta'])
    with _trava(envio, 'meta') as livre:
        if not livre:
            return jsonify({'ocupado': True})
        dados = _ler(envio)             # outro request pode ter avançado
        if not dados:
            return _erro('Envio não encontrado no servidor.', 410)
        if dados.get('pronto'):
            return jsonify({'video_id': dados['pronto'], 'enviado': dados['tamanho']})
        video = EnvioVideo(dados['conta'], token, dados['nome'], dados['tamanho'], dados['meta'])
        arquivo = _caminho(envio, 'bin')
        limite = time.monotonic() + TEMPO_AVANCAR
        try:
            while time.monotonic() < limite:
                if video.transferido:
                    dados['pronto'] = video.concluir()
                    _gravar(envio, dados)
                    _apagar(envio, 'bin', 'bin.lock')
                    return jsonify({'video_id': dados['pronto'], 'enviado': dados['tamanho']})
                recebido = os.path.getsize(arquivo)
                if not video.iniciado and recebido:
                    video.iniciar()
                elif video.iniciado and recebido >= video.fim_da_parte:
                    with open(arquivo, 'rb') as f:
                        video.enviar_parte(f)
                else:
                    time.sleep(0.3)     # o navegador ainda está mandando
                    continue
                _gravar(envio, dados)
        except MetaRateLimited as e:
            return jsonify({'enviado': video.enviado, 'pausa': e.seconds})
        except FileNotFoundError:
            return _erro('Envio não encontrado no servidor.', 410)
        except ErroUpload as e:
            print(f"❌ [biblioteca] {dados['nome']} → act_{dados['conta']}: {e}")
            _apagar(envio, 'bin', 'bin.lock', 'json')
            return _erro(str(e), 422)
        return jsonify({'enviado': video.enviado})


@biblioteca_bp.route('/api/subir-criativos/<envio>/cancelar', methods=['POST'])
def cancelar(envio):
    if _ler(envio):
        _apagar(envio, 'bin', 'bin.lock', 'json')
    return jsonify({'ok': True})
