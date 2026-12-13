"""Erros que viram mensagem na tela. Ficam à parte para `core` e `clientes`
poderem usar os mesmos sem um importar o outro."""


class ErroDeUso(ValueError):
    """Pedido que não dá para atender; a mensagem vai para a tela."""


class ErroGeral(ErroDeUso):
    """Não depende do destinatário (número desativado, modelo fora do ar): num
    disparo, pausa tudo em vez de pular um por um."""


class SemPermissao(ErroDeUso):
    """A pessoa está logada, mas isso não é dela (outro cliente, outro papel)."""
