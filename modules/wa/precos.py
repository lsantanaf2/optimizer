"""
Preço por mensagem entregue, por categoria, para destinatário no Brasil.

⚠️ TABELA DE REFERÊNCIA. Os valores vieram de guias de terceiros que
concordam entre si (dez/2026) e batem com o exemplo de 0,68 centavo de dólar
da documentação da Meta para utilidade no Brasil — mas a tabela oficial em
reais não foi lida na fonte. Antes de cobrar cliente com base nisto, conferir
em Cobrança e pagamentos > WhatsApp. Para corrigir sem deploy de código:
variável WA_PRECOS_BRL com um JSON, ex. {"marketing": 0.33}.

Regras que mudam a conta (documentação da Meta, vigentes desde 01/10/2026):
  - cobra-se por mensagem ENTREGUE, não por enviada;
  - mensagem livre dentro da janela de 24h ("service") voltou a ser paga, com
    1.000 gratuitas por mês por número;
  - conversa que começa por anúncio "clique para o WhatsApp" é gratuita.
O que foi de fato cobrado chega no webhook de status (`pricing.billable`) e
fica gravado em cada mensagem; a estimativa daqui serve para ANTES do envio.
"""

import json
import os
from decimal import Decimal

VIGENCIA = '2026-10-01'
SERVICO_GRATIS_POR_MES = 1000

_PADRAO = {'marketing': '0.3217', 'utility': '0.0350',
           'authentication': '0.0350', 'service': '0.0350'}


def tabela():
    valores = dict(_PADRAO)
    try:
        valores.update({k: str(v) for k, v in
                        json.loads(os.environ.get('WA_PRECOS_BRL') or '{}').items()
                        if k in _PADRAO})
    except (ValueError, AttributeError):
        pass
    return {k: Decimal(v) for k, v in valores.items()}


def preco(categoria):
    """Preço da Meta por mensagem entregue. Categoria desconhecida = marketing,
    a mais cara: estimativa que erra, erra para cima."""
    t = tabela()
    return t.get((categoria or '').lower(), t['marketing'])


def estimar(categoria, quantidade, margem_pct=0):
    """Custo previsto de um disparo. `margem_pct` é o pedágio cobrado em cima.

    Devolve {'meta', 'margem', 'total', 'unitario'} em reais (Decimal).
    """
    unitario = preco(categoria)
    meta = unitario * int(quantidade)
    margem = (meta * Decimal(str(margem_pct)) / 100).quantize(Decimal('0.01'))
    return {'unitario': unitario, 'meta': meta.quantize(Decimal('0.01')),
            'margem': margem, 'total': (meta + margem).quantize(Decimal('0.01'))}
