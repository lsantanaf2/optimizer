"""
Único ponto em que o WhatsApp conhece o CRM. Só LÊ `crm_leads`.

Não grava evento, não move etapa: quem mexe no lead é o CRM. Num produto
próprio este arquivo some (ou vira a ponte para o cadastro de contatos de lá)
e nada mais precisa mudar.
"""

import logging

from modules.wa import core, portas

logger = logging.getLogger(__name__)

ETAPAS = ('novo', 'contatado', 'call_agendada', 'proposta', 'fechado')


def disponivel():
    try:
        return portas.fetch_one("SELECT to_regclass('public.crm_leads') AS t")['t'] is not None
    except Exception:
        return False


def _filtro(etapas, incluir_abandono):
    etapas = [e for e in (etapas or ETAPAS) if e in ETAPAS]
    sql = "arquivado_em IS NULL AND status = 'ativo' AND etapa = ANY(%s)"
    if not incluir_abandono:
        sql += ' AND captura_parcial IS NOT TRUE'
    return sql, [etapas]


def contagem(etapas=None, incluir_abandono=False):
    sql, params = _filtro(etapas, incluir_abandono)
    return portas.fetch_one(f'SELECT COUNT(*) AS n FROM crm_leads WHERE {sql}', params)['n']


def destinatarios(etapas=None, incluir_abandono=False):
    """Leads ativos das etapas pedidas, no formato que o disparo recebe."""
    sql, params = _filtro(etapas, incluir_abandono)
    return [{'telefone': r['whatsapp_e164'], 'nome': r['nome'] or ''} for r in portas.fetch_all(
        f'SELECT whatsapp_e164, nome FROM crm_leads WHERE {sql} ORDER BY created_at', params)]


def lead_do_numero(wa_id):
    """O lead do CRM que tem esse WhatsApp, se houver (com ou sem o 9º dígito)."""
    variantes = core.variantes_telefone(wa_id)
    if not variantes:
        return None
    try:
        row = portas.fetch_one(
            """SELECT id, nome, etapa, status FROM crm_leads
               WHERE whatsapp_e164 = ANY(%s) ORDER BY created_at LIMIT 1""", (variantes,))
    except Exception as e:
        logger.info(f'[wa] lead do número não lido: {e}')
        return None
    return {'id': str(row['id']), 'nome': row['nome'], 'etapa': row['etapa'],
            'status': row['status']} if row else None
