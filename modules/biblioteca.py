"""
Página "Subir criativos": vídeos e imagens do computador para a biblioteca de mídia.

Só sobe mídia — não cria campanha, conjunto nem anúncio. Imagem usa o mesmo
caminho até a VPS; na Meta é uma chamada só (/adimages), que devolve o hash.

O arquivo passa pela VPS porque o token da Meta não pode ir para o navegador.
Para não esperar o arquivo inteiro chegar, são duas filas ao mesmo tempo:
  - /parte    recebe pedaços do navegador e grava em disco;
  - /avancar  manda para a Meta o que já chegou, um vídeo de cada vez.
O estado fica em disco (os workers não dividem memória) e as duas rotas podem
ser repetidas sem duplicar nada.

Do Google Drive (pasta compartilhada com quem está logado): no lugar de
/parte, o navegador chama /drive e a VPS puxa o próximo trecho direto do
Google. O resto é igual, inclusive apagar o arquivo quando a Meta confirma. Um deploy apaga o disco do container: aí a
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
from modules import meta_guard
from modules.meta_client import GRAPH_BASE, meta_get_paginated, meta_request
from modules.meta_guard import MetaRateLimited, is_rate_limit_error
from modules.video_upload import EnvioVideo, ErroUpload
from modules import google_drive
from modules.google_drive import DriveDesconectado, ErroDrive

try:
    import fcntl
except ImportError:             # pragma: no cover — Windows, só em teste
    fcntl = None

biblioteca_bp = Blueprint('biblioteca', __name__)

PASTA = os.path.join(tempfile.gettempdir(), 'optimizer_biblioteca')
EXTENSOES = {'.mp4', '.mov', '.m4v', '.avi', '.mkv', '.webm'}
EXTENSOES_IMAGEM = {'.jpg', '.jpeg', '.png', '.gif', '.bmp', '.tif', '.tiff'}
IMAGEM_MAX = 30 * 1024 ** 2          # limite da Meta para imagem de anúncio
PARTE_MAX = 16 * 1024 * 1024
TRECHO_DRIVE = 32 * 1024 * 1024     # por chamada a /drive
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


def _tipo(nome):
    """'video', 'imagem' ou None, pela extensão."""
    ext = os.path.splitext(nome or '')[1].lower()
    return 'video' if ext in EXTENSOES else 'imagem' if ext in EXTENSOES_IMAGEM else None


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


def _imagens_na_conta(nomes, imagens):
    """{nome do arquivo: hash} das imagens que já estão na conta, pelo nome."""
    return _ja_na_conta(nomes, [{'title': i.get('name'), 'id': i.get('hash')}
                                for i in imagens if i.get('status') != 'DELETED'])


ESPERAS_IMAGEM = (2, 5, 10)


def _enviar_imagem(conta, token, nome, caminho):
    """Manda a imagem para /adimages e devolve o hash.

    Repetir é seguro: a Meta identifica a imagem pelo conteúdo e devolve o
    mesmo hash. Limite da Meta vira MetaRateLimited na hora, sem repetir.
    """
    motivo = ''
    for tentativa in range(len(ESPERAS_IMAGEM) + 1):
        try:
            with open(caminho, 'rb') as f:
                resp = meta_request('POST', f'{GRAPH_BASE}/act_{conta}/adimages', account=conta,
                                    data={'access_token': token}, files={'filename': (nome, f)},
                                    timeout=120)
        except MetaRateLimited:
            raise
        except Exception as e:              # rede: meta_request já tira o token da mensagem
            motivo = str(e)
        else:
            try:
                corpo = resp.json()
            except ValueError:
                corpo = None
            erro = corpo.get('error') if isinstance(corpo, dict) else None
            imagens = (corpo or {}).get('images') if isinstance(corpo, dict) else None
            if resp.ok and not erro and imagens:
                return next(iter(imagens.values())).get('hash')
            if erro:
                if is_rate_limit_error(erro.get('code'), erro.get('message')):
                    raise MetaRateLimited(meta_guard.blocked_for(conta) or meta_guard.STOP_SECONDS, conta)
                motivo = erro.get('error_user_msg') or erro.get('message') or 'erro sem detalhe'
                if not (erro.get('is_transient') or erro.get('code') in (1, 2)):
                    raise ErroUpload(f"Meta: {motivo} (code={erro.get('code')}, "
                                     f"subcode={erro.get('error_subcode')})")
            else:
                motivo = f'HTTP {resp.status_code}'
                if resp.status_code < 500:
                    raise ErroUpload(f'Meta: {motivo}')
        if tentativa < len(ESPERAS_IMAGEM):
            time.sleep(ESPERAS_IMAGEM[tentativa])
    raise ErroUpload(f'Falhou após {len(ESPERAS_IMAGEM) + 1} tentativas: {motivo}')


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
    nomes = [str(n) for n in nomes]
    try:
        achados = {}
        if any(_tipo(n) != 'imagem' for n in nomes):
            videos = meta_get_paginated(f'{GRAPH_BASE}/act_{conta}/advideos', {
                'fields': 'id,title,status', 'limit': 200, 'access_token': token}, timeout=60)
            achados.update(_ja_na_conta([n for n in nomes if _tipo(n) != 'imagem'], videos))
        if any(_tipo(n) == 'imagem' for n in nomes):
            imagens = meta_get_paginated(f'{GRAPH_BASE}/act_{conta}/adimages', {
                'fields': 'hash,name,status', 'limit': 500, 'access_token': token}, timeout=60)
            achados.update(_imagens_na_conta([n for n in nomes if _tipo(n) == 'imagem'], imagens))
    except MetaRateLimited as e:
        return _erro(str(e), 429, pausa=e.seconds)
    except Exception as e:
        return _erro(str(e), 502)
    return jsonify({'existentes': achados})


# ── Google Drive ─────────────────────────────────────────────────────────────

def _erro_drive(e):
    if isinstance(e, DriveDesconectado):
        return _erro(str(e), 409, drive_desconectado=True)
    if isinstance(e, ErroDrive):
        return _erro(str(e), 422)
    return _erro('O Google Drive não respondeu. Tente de novo.', 502)


@biblioteca_bp.route('/api/subir-criativos/drive')
def drive_situacao():
    if not session.get('user_id'):
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    if not google_drive.configurado():
        return jsonify({'configurado': False, 'conectado': False})
    try:
        return jsonify({'configurado': True, **google_drive.situacao(session['user_id'])})
    except Exception:
        return _erro('Não deu para ver a conexão com o Google Drive.', 502)


@biblioteca_bp.route('/api/subir-criativos/drive/pasta')
def drive_pasta():
    if not session.get('user_id'):
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    pasta = google_drive.id_da_pasta(request.args.get('link'))
    if not pasta:
        return _erro('Não reconheci o link. Cole o link de uma pasta do Google Drive.', 400)
    try:
        return jsonify(google_drive.listar(session['user_id'], pasta))
    except Exception as e:
        return _erro_drive(e)


@biblioteca_bp.route('/api/subir-criativos/drive/desconectar', methods=['POST'])
def drive_desconectar():
    if not session.get('user_id'):
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    google_drive.desconectar(session['user_id'])
    return jsonify({'ok': True})


@biblioteca_bp.route('/api/subir-criativos/<envio>/drive', methods=['POST'])
def drive_trecho(envio):
    """Puxa o próximo trecho do Drive e devolve quantos bytes já chegaram.

    Pode ser repetida: grava só a partir do que já está em disco.
    """
    if not session.get('user_id'):
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    dados = _ler(envio)
    if not dados or not dados.get('drive_id'):
        return _erro('Envio não encontrado no servidor.', 410)
    with _trava(envio, 'bin') as livre:
        if not livre:
            return _erro('Trecho anterior ainda sendo baixado.', 503)
        try:
            with open(_caminho(envio, 'bin'), 'r+b') as f:
                recebido = f.seek(0, os.SEEK_END)
                if recebido < dados['tamanho']:
                    fim = min(dados['tamanho'], recebido + TRECHO_DRIVE) - 1
                    recebido += google_drive.baixar_trecho(session['user_id'], dados['drive_id'],
                                                           recebido, fim, f)
        except FileNotFoundError:
            return _erro('Envio não encontrado no servidor.', 410)
        except (DriveDesconectado, ErroDrive) as e:
            return _erro_drive(e)
        except Exception as e:          # rede: o navegador repete e continua do mesmo ponto
            print(f"⚠️ [biblioteca] Drive {dados['nome']}: {type(e).__name__}")
            return _erro('O Google Drive demorou para responder.', 503)
    return jsonify({'recebido': recebido})


@biblioteca_bp.route('/api/subir-criativos/iniciar', methods=['POST'])
def iniciar():
    if not _token():
        return _erro('Sua sessão terminou. Entre de novo.', 401)
    corpo = request.get_json(silent=True) or {}
    conta, nome, tamanho = str(corpo.get('conta') or ''), corpo.get('nome'), corpo.get('tamanho')
    drive_id = corpo.get('drive_id')
    if drive_id is not None:
        # Nome e tamanho vêm do Google, não do navegador
        if not conta.isdigit() or not isinstance(drive_id, str) or not google_drive._ID_RE.match(drive_id):
            return _erro('Pedido inválido.', 400)
        try:
            info = google_drive.metadados(session['user_id'], drive_id)
        except Exception as e:
            return _erro_drive(e)
        nome, tamanho = info.get('name'), int(info.get('size') or 0)
    if not conta.isdigit() or not isinstance(nome, str) or not isinstance(tamanho, int):
        return _erro('Pedido inválido.', 400)
    tipo = _tipo(nome)
    if not tipo:
        return _erro('Formato de arquivo não aceito.', 400)
    if tipo == 'imagem' and not 0 < tamanho <= IMAGEM_MAX:
        return _erro('Imagem vazia ou maior que 30 MB.', 400)
    if not 0 < tamanho <= ARQUIVO_MAX:
        return _erro('Arquivo vazio ou maior que 4 GB.', 400)
    os.makedirs(PASTA, exist_ok=True)
    _limpar_orfaos()
    if shutil.disk_usage(PASTA).free < ESPACO_LIVRE_MIN + tamanho:
        return _erro('O servidor está sem espaço em disco.', 507)
    envio = uuid.uuid4().hex
    open(_caminho(envio, 'bin'), 'wb').close()
    _gravar(envio, {'user_id': str(session['user_id']), 'conta': conta, 'nome': nome,
                    'tamanho': tamanho, 'tipo': tipo, 'meta': {}, 'drive_id': drive_id})
    return jsonify({'envio': envio, 'nome': nome, 'tamanho': tamanho})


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
        if dados.get('tipo') == 'imagem':
            return _avancar_imagem(envio, dados, token)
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


def _avancar_imagem(envio, dados, token):
    """Imagem vai inteira, numa chamada só, quando terminou de chegar."""
    arquivo = _caminho(envio, 'bin')
    limite = time.monotonic() + TEMPO_AVANCAR
    try:
        while os.path.getsize(arquivo) < dados['tamanho']:
            if time.monotonic() > limite:
                return jsonify({'enviado': 0})
            time.sleep(0.3)             # o navegador ainda está mandando
        dados['pronto'] = _enviar_imagem(dados['conta'], token, dados['nome'], arquivo)
    except MetaRateLimited as e:
        return jsonify({'enviado': 0, 'pausa': e.seconds})
    except FileNotFoundError:
        return _erro('Envio não encontrado no servidor.', 410)
    except ErroUpload as e:
        print(f"❌ [biblioteca] {dados['nome']} → act_{dados['conta']}: {e}")
        _apagar(envio, 'bin', 'bin.lock', 'json')
        return _erro(str(e), 422)
    _gravar(envio, dados)
    _apagar(envio, 'bin', 'bin.lock')
    return jsonify({'video_id': dados['pronto'], 'enviado': dados['tamanho']})


@biblioteca_bp.route('/api/subir-criativos/<envio>/cancelar', methods=['POST'])
def cancelar(envio):
    if _ler(envio):
        _apagar(envio, 'bin', 'bin.lock', 'json')
    return jsonify({'ok': True})
