"""
TOTP (RFC 6238) — o código de 6 dígitos do Google Authenticator.

Implementação própria em vez de pyotp: são vinte linhas de hmac e não vale
uma dependência a mais. Parâmetros padrão do Authenticator: SHA-1, 6 dígitos,
passo de 30 s.

O "agora" vem de fora (do banco, ver auth.py): o relógio do container anda
~100 s atrás do real, e o celular está certo — com o relógio local, o código
do celular cairia fora da janela de tolerância.
"""

import base64
import hashlib
import hmac
import secrets
import struct
from urllib.parse import quote

PASSO = 30
DIGITOS = 6


def novo_segredo():
    """Segredo de 160 bits em base32, sem '=' (formato que o Authenticator lê)."""
    return base64.b32encode(secrets.token_bytes(20)).decode().rstrip('=')


def _chave(segredo):
    s = segredo.strip().replace(' ', '').upper()
    return base64.b32decode(s + '=' * (-len(s) % 8))


def codigo(segredo, passo):
    """Código do passo (contador) informado."""
    h = hmac.new(_chave(segredo), struct.pack('>Q', passo), hashlib.sha1).digest()
    o = h[-1] & 0x0F
    n = (struct.unpack('>I', h[o:o + 4])[0] & 0x7FFFFFFF) % (10 ** DIGITOS)
    return str(n).zfill(DIGITOS)


def passo_do_codigo(segredo, digitado, agora, janela=1):
    """Passo em que `digitado` é válido (±janela em torno de agora), ou None.

    Devolver o passo permite recusar o mesmo código usado duas vezes.
    """
    digitado = ''.join(ch for ch in str(digitado or '') if ch.isdigit())
    if len(digitado) != DIGITOS:
        return None
    atual = int(agora) // PASSO
    for delta in range(-janela, janela + 1):
        p = atual + delta
        if hmac.compare_digest(codigo(segredo, p), digitado):
            return p
    return None


def uri(segredo, conta, emissor='OPTIMIZER'):
    """otpauth:// que vai no QR code."""
    rotulo = quote(f'{emissor}:{conta}')
    return (f'otpauth://totp/{rotulo}?secret={segredo}&issuer={quote(emissor)}'
            f'&algorithm=SHA1&digits={DIGITOS}&period={PASSO}')


def qr_svg(texto):
    """QR code em SVG inline, ou None se o segno não estiver instalado."""
    try:
        import segno
    except ImportError:
        return None
    return segno.make(texto, error='m').svg_inline(scale=5, border=2,
                                                   dark='#000000', light='#ffffff')
