"""
Envio de vídeo em partes para a biblioteca de mídia de uma conta de anúncio.

Motor único do upload por arquivo: usado pela criação de anúncios
(meta_api.upload_video) e pela página "Subir criativos" (modules/biblioteca.py).

Fluxo da Meta em /act_X/advideos: start → transfer (repetido) → finish. Quem
decide o tamanho de cada parte é a Meta, que devolve start_offset/end_offset.

Regras que evitam bloqueio e vídeo repetido:
  - toda chamada passa pelo freio (meta_client.meta_request);
  - limite da Meta vira MetaRateLimited na hora, sem repetir. O estado fica
    guardado: depois da pausa o envio continua da mesma parte;
  - erro passageiro repete só a parte, com espera crescente;
  - subcode 1363037 (posição divergente) continua de onde a Meta disser;
  - resposta perdida no finish: confere se o vídeo já existe antes de dar erro.
"""

import json
import time

from modules import meta_guard
from modules.meta_client import GRAPH_BASE, meta_request
from modules.meta_guard import MetaRateLimited, is_rate_limit_error, normalize_account

ESPERAS = (2, 5, 10)            # s entre tentativas de erro passageiro
CODIGOS_PASSAGEIROS = {1, 2, 6000, 6001}
SUBCODE_POSICAO = 1363037
MAX_REALINHOS = 10              # realinhamentos seguidos sem avançar
TITULO_MAX = 254


class ErroUpload(Exception):
    """A Meta recusou o envio; repetir a mesma chamada não resolve."""


class EnvioVideo:
    """Um vídeo indo para uma conta. `estado` é serializável em JSON."""

    def __init__(self, conta, token, nome, tamanho, estado=None):
        self.conta = normalize_account(conta)
        self.token = token
        self.nome = nome[:TITULO_MAX]
        self.tamanho = int(tamanho)
        self.estado = estado if estado is not None else {}
        self.url = f'{GRAPH_BASE}/act_{self.conta}/advideos'

    @property
    def iniciado(self):
        return bool(self.estado.get('sessao'))

    @property
    def enviado(self):
        """Bytes que a Meta já confirmou."""
        return int(self.estado.get('inicio', 0))

    @property
    def fim_da_parte(self):
        return int(self.estado.get('fim', 0))

    @property
    def transferido(self):
        return self.iniciado and self.enviado >= self.tamanho

    def iniciar(self):
        r = self._chamar({'upload_phase': 'start', 'file_size': self.tamanho}, timeout=30)
        if not r.get('upload_session_id') or not r.get('video_id'):
            raise ErroUpload('A Meta não abriu a sessão de envio.')
        self.estado.update(sessao=r['upload_session_id'], video_id=str(r['video_id']), realinhos=0)
        self._posicionar(r)

    def enviar_parte(self, arquivo):
        """Manda a próxima parte. `arquivo` é um arquivo aberto em binário."""
        inicio, fim = self.enviado, self.fim_da_parte
        arquivo.seek(inicio)
        parte = arquivo.read(fim - inicio)
        if len(parte) != fim - inicio:
            raise ErroUpload('O arquivo no servidor está incompleto.')
        r = self._chamar({'upload_phase': 'transfer', 'upload_session_id': self.estado['sessao'],
                          'start_offset': inicio}, files={'video_file_chunk': parte}, timeout=120)
        self._posicionar(r)
        if self.enviado > inicio:
            self.estado['realinhos'] = 0
        else:
            self.estado['realinhos'] = self.estado.get('realinhos', 0) + 1
            if self.estado['realinhos'] >= MAX_REALINHOS:
                raise ErroUpload('A Meta parou de aceitar as partes deste vídeo.')

    def concluir(self):
        """Fecha o envio e devolve o video_id."""
        try:
            r = self._chamar({'upload_phase': 'finish', 'upload_session_id': self.estado['sessao'],
                              'title': self.nome}, timeout=60)
            if not r.get('success'):
                raise ErroUpload('A Meta não confirmou o fim do envio.')
        except MetaRateLimited:
            raise
        except Exception:
            if not self._ja_publicado():
                raise
        return self.estado['video_id']

    # ── Internos ────────────────────────────────────────────────────────────

    def _posicionar(self, r):
        try:
            inicio, fim = int(r['start_offset']), int(r['end_offset'])
        except (KeyError, TypeError, ValueError):
            raise ErroUpload('A Meta respondeu sem a posição da próxima parte.') from None
        if inicio < self.tamanho and not inicio < fim <= self.tamanho:
            raise ErroUpload('A Meta respondeu uma posição inválida.')
        self.estado.update(inicio=inicio, fim=fim)

    def _ja_publicado(self):
        """O título só entra no finish: se está lá, o finish valeu."""
        try:
            r = meta_request('GET', f"{GRAPH_BASE}/{self.estado['video_id']}", account=self.conta,
                             params={'fields': 'title', 'access_token': self.token}, timeout=30)
            return r.ok and r.json().get('title') == self.nome
        except Exception:
            return False

    def _chamar(self, dados, files=None, timeout=60):
        for tentativa in range(len(ESPERAS) + 1):
            try:
                resp = meta_request('POST', self.url, data={**dados, 'access_token': self.token},
                                    files=files, timeout=timeout, account=self.conta)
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
                if isinstance(corpo, dict) and not erro and resp.ok:
                    return corpo
                if erro:
                    if is_rate_limit_error(erro.get('code'), erro.get('message')):
                        raise MetaRateLimited(
                            meta_guard.blocked_for(self.conta) or meta_guard.STOP_SECONDS, self.conta)
                    posicao = self._posicao_correta(erro)
                    if posicao:
                        return posicao
                    motivo = erro.get('error_user_msg') or erro.get('message') or 'erro sem detalhe'
                    if not (erro.get('is_transient') or erro.get('code') in CODIGOS_PASSAGEIROS):
                        raise ErroUpload(f"Meta: {motivo} (code={erro.get('code')}, "
                                         f"subcode={erro.get('error_subcode')})")
                else:
                    motivo = f'HTTP {resp.status_code}'
                    if resp.status_code < 500:
                        raise ErroUpload(f'Meta: {motivo}')
            if tentativa < len(ESPERAS):
                time.sleep(ESPERAS[tentativa])
        raise ErroUpload(f'Falhou após {len(ESPERAS) + 1} tentativas: {motivo}')

    @staticmethod
    def _posicao_correta(erro):
        if erro.get('error_subcode') != SUBCODE_POSICAO:
            return None
        dados = erro.get('error_data')
        if isinstance(dados, str):
            try:
                dados = json.loads(dados)
            except ValueError:
                return None
        if isinstance(dados, dict) and 'start_offset' in dados and 'end_offset' in dados:
            return dados
        return None
