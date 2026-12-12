"""
Disparo em massa: a fila fica no banco e sai um envio de cada vez.

Por que assim, e não uma thread com a lista em memória:
- o container morre a cada deploy. O que estava em memória some; a fila no
  banco continua de onde parou;
- são 3 workers. Quem envia segura um "bastão" com prazo (`runner_ate`, pelo
  relógio do banco); se o processo morre, o prazo vence e outro pega;
- mensagem custa dinheiro. O envio que estava no meio quando o processo caiu
  vira 'incerto' e NÃO é repetido sozinho.

Antes do lote, um de teste: a campanha só começa depois de um envio de teste
dar certo, e para sozinha quando a Meta recusa por motivo que vale para todos
(modelo, conta, limite) ou depois de 10 falhas seguidas.

Ninguém fica esperando a fila: a thread é acordada quando a campanha começa e
de novo a cada webhook que chega (durante um disparo chegam o tempo todo).
"""

import json
import logging
import threading
import time
import uuid

from modules.wa import cloud, core, portas, precos

logger = logging.getLogger(__name__)

BASTAO = "INTERVAL '90 seconds'"
PAUSA_ENTRE_ENVIOS = 0.25           # s; ~4 por segundo no máximo, bem abaixo do teto da Meta
FALHAS_SEGUIDAS_MAX = 10
DESTINATARIOS_MAX = 20000

_threads = {}


# ── Montagem ─────────────────────────────────────────────────────────────────

def _resolver(valor, nome, nome_padrao):
    """Troca {nome} e {primeiro_nome}. Devolve '' se faltar nome e não houver padrão."""
    valor = str(valor or '')
    if '{nome}' not in valor and '{primeiro_nome}' not in valor:
        return valor
    nome = (nome or '').strip()
    if not nome and not (nome_padrao or '').strip():
        return ''
    inteiro = nome or nome_padrao.strip()
    primeiro = (nome.split()[0].capitalize() if nome else nome_padrao.strip())
    return valor.replace('{primeiro_nome}', primeiro).replace('{nome}', inteiro)


def ler_lista(texto):
    """Lista colada, uma pessoa por linha: 'telefone' ou 'telefone;nome' (ou vírgula/tab)."""
    pessoas = []
    for linha in (texto or '').splitlines():
        linha = linha.strip()
        if not linha:
            continue
        for sep in (';', '\t', ','):
            if sep in linha:
                telefone, nome = linha.split(sep, 1)
                break
        else:
            telefone, nome = linha, ''
        pessoas.append({'telefone': telefone.strip(), 'nome': nome.strip().strip('"')})
    return pessoas


def criar(conta_id, *, nome, template_id, destinatarios, valores_corpo=None,
          valor_cabecalho=None, nome_padrao=None, autor_id=None):
    """Cria a campanha em rascunho com a fila pronta. Não envia nada."""
    nome = (nome or '').strip()
    if not nome:
        raise core.ErroDeUso('Dê um nome ao disparo.')
    if not destinatarios:
        raise core.ErroDeUso('A lista de destinatários está vazia.')
    if len(destinatarios) > DESTINATARIOS_MAX:
        raise core.ErroDeUso(f'Máximo de {DESTINATARIOS_MAX} destinatários por disparo.')
    modelo = portas.fetch_one(
        'SELECT id, nome, status, categoria, componentes FROM wa_templates '
        'WHERE id = %s AND conta_id = %s', (template_id, conta_id))
    if not modelo:
        raise core.ErroDeUso('Modelo não encontrado neste número.')
    if modelo['status'] != 'APPROVED':
        raise core.ErroDeUso(f'O modelo "{modelo["nome"]}" não está aprovado.')
    valores_corpo = [str(v) for v in (valores_corpo or [])]
    try:      # confere a contagem de variáveis com um nome qualquer
        cloud.componentes_de_envio(
            modelo['componentes'], [_resolver(v, 'Teste', 'x') for v in valores_corpo],
            _resolver(valor_cabecalho, 'Teste', 'x'))
    except ValueError as e:
        raise core.ErroDeUso(str(e)) from None

    invalidos, repetidos, vistos, fila = [], 0, set(), []
    for d in destinatarios:
        try:
            digitos = core.normalizar_telefone(d.get('telefone'))
        except core.ErroDeUso:
            invalidos.append(str(d.get('telefone') or '')[:30])
            continue
        chave = core.chave_telefone(digitos)
        if chave in vistos:
            repetidos += 1
            continue
        vistos.add(chave)
        fila.append((digitos, (d.get('nome') or '').strip()[:120] or None))
    if not fila:
        raise core.ErroDeUso('Nenhum telefone válido na lista.')

    marketing = (modelo['categoria'] or '').upper() == 'MARKETING'
    usa_nome = any('{nome}' in v or '{primeiro_nome}' in v
                   for v in valores_corpo + [valor_cabecalho or ''])
    pulados = 0
    with portas.get_cursor() as cur:
        cur.execute(
            """INSERT INTO wa_campanhas (conta_id, nome, template_id, valores_corpo,
                                         valor_cabecalho, nome_padrao, criado_por)
               VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id""",
            (conta_id, nome, template_id, json.dumps(valores_corpo, ensure_ascii=False),
             valor_cabecalho, (nome_padrao or '').strip() or None, autor_id))
        campanha_id = cur.fetchone()['id']
        for digitos, nome_pessoa in fila:
            contato_id = core._contato(cur, conta_id, wa_id=digitos, nome=nome_pessoa)
            cur.execute('SELECT nome, optout_em FROM wa_contatos WHERE id = %s', (contato_id,))
            contato = cur.fetchone()
            nome_final = nome_pessoa or contato['nome']
            status, erro = 'pendente', None
            if marketing and contato['optout_em']:
                status, erro = 'pulado', 'Pediu para não receber promoções.'
            elif usa_nome and not nome_final and not (nome_padrao or '').strip():
                status, erro = 'pulado', 'Sem nome para preencher a variável.'
            pulados += status == 'pulado'
            cur.execute(
                """INSERT INTO wa_campanha_envios (campanha_id, contato_id, nome, status, erro)
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT (campanha_id, contato_id) DO NOTHING""",
                (campanha_id, contato_id, nome_final, status, erro))
    return {'id': str(campanha_id), 'na_fila': len(fila) - pulados, 'pulados': pulados,
            'repetidos': repetidos, 'invalidos': invalidos[:50],
            'invalidos_total': len(invalidos)}


# ── Leitura ──────────────────────────────────────────────────────────────────

def listar(conta_id):
    return [core._json(r) for r in portas.fetch_all(
        """SELECT c.id, c.nome, c.status, c.pausa_motivo, c.criado_em, c.iniciado_em,
                  c.concluido_em, t.nome AS template_nome, t.categoria,
                  (SELECT COUNT(*) FROM wa_campanha_envios e WHERE e.campanha_id = c.id) AS total,
                  (SELECT COUNT(*) FROM wa_campanha_envios e
                    WHERE e.campanha_id = c.id AND e.status = 'enviado') AS enviados
           FROM wa_campanhas c JOIN wa_templates t ON t.id = c.template_id
           WHERE c.conta_id = %s ORDER BY c.criado_em DESC LIMIT 100""", (conta_id,))]


def resumo(campanha_id):
    """Tudo o que a tela do disparo mostra, numa leitura."""
    camp = portas.fetch_one(
        """SELECT c.*, t.nome AS template_nome, t.categoria, t.componentes, k.margem_pct
           FROM wa_campanhas c JOIN wa_templates t ON t.id = c.template_id
           JOIN wa_contas k ON k.id = c.conta_id WHERE c.id = %s""", (campanha_id,))
    if not camp:
        return None
    fila = {r['status']: r['n'] for r in portas.fetch_all(
        'SELECT status, COUNT(*) AS n FROM wa_campanha_envios WHERE campanha_id = %s GROUP BY 1',
        (campanha_id,))}
    # Só as mensagens que a Meta aceitou (têm linha 'enviado' na fila). A que
    # falha DEPOIS de aceita — número sem WhatsApp, limite por pessoa — só
    # aparece aqui: a fila já tinha dado o envio como feito.
    entrega = portas.fetch_one(
        """SELECT COUNT(*) FILTER (WHERE m.status IN ('entregue', 'lida')) AS entregues,
                  COUNT(*) FILTER (WHERE m.status = 'lida') AS lidas,
                  COUNT(*) FILTER (WHERE m.status = 'falhou') AS falharam_depois,
                  COUNT(*) FILTER (WHERE m.cobravel) AS cobradas
           FROM wa_campanha_envios e JOIN wa_mensagens m ON m.id = e.mensagem_id
           WHERE e.campanha_id = %s""", (campanha_id,))
    respostas = portas.fetch_one(
        """SELECT COUNT(*) AS n FROM wa_campanha_envios e
           JOIN wa_contatos p ON p.id = e.contato_id
           WHERE e.campanha_id = %s AND e.status = 'enviado'
             AND p.ultima_entrada_em > %s""", (campanha_id, camp['iniciado_em']))['n'] \
        if camp['iniciado_em'] else 0
    motivos = portas.fetch_all(
        """SELECT COALESCE(erro_texto, 'sem detalhe') AS motivo, COUNT(*) AS n
           FROM wa_mensagens WHERE campanha_id = %s AND status = 'falhou'
           GROUP BY 1 ORDER BY 2 DESC LIMIT 5""", (campanha_id,))
    pulos = portas.fetch_all(
        """SELECT COALESCE(erro, 'sem detalhe') AS motivo, COUNT(*) AS n
           FROM wa_campanha_envios WHERE campanha_id = %s AND status IN ('pulado', 'incerto')
           GROUP BY 1 ORDER BY 2 DESC LIMIT 5""", (campanha_id,))
    a_enviar = fila.get('pendente', 0)
    previsto = precos.estimar(camp['categoria'], a_enviar, camp['margem_pct'])
    gasto = precos.estimar(camp['categoria'], entrega['cobradas'], camp['margem_pct'])
    return {
        'id': str(camp['id']), 'nome': camp['nome'], 'status': camp['status'],
        'pausa_motivo': camp['pausa_motivo'], 'template_nome': camp['template_nome'],
        'categoria': camp['categoria'], 'testado': camp['teste_em'] is not None,
        'previa': cloud.texto_renderizado(
            camp['componentes'],
            [_resolver(v, 'Maria Silva', camp['nome_padrao']) for v in camp['valores_corpo']],
            _resolver(camp['valor_cabecalho'], 'Maria Silva', camp['nome_padrao'])),
        'fila': {s: fila.get(s, 0) for s in
                 ('pendente', 'enviando', 'enviado', 'falhou', 'pulado', 'incerto')},
        'total': sum(fila.values()),
        'entregues': entrega['entregues'], 'lidas': entrega['lidas'],
        'falharam_depois': entrega['falharam_depois'], 'cobradas': entrega['cobradas'],
        'respostas': respostas,
        'motivos_recusa': [dict(m) for m in motivos], 'motivos_pulo': [dict(m) for m in pulos],
        'preco_unitario': float(previsto['unitario']),
        'custo_previsto': float(previsto['meta']), 'custo_previsto_com_margem': float(previsto['total']),
        'custo_cobrado': float(gasto['meta']),
    }


# ── Comandos ─────────────────────────────────────────────────────────────────

def _campanha(campanha_id):
    camp = portas.fetch_one('SELECT * FROM wa_campanhas WHERE id = %s', (campanha_id,))
    if not camp:
        raise core.ErroDeUso('Disparo não encontrado.')
    return camp


def enviar_teste(campanha_id, telefone, autor_id=None):
    """Manda o modelo, do jeito que a campanha vai mandar, para um número só."""
    camp = _campanha(campanha_id)
    contato_id = core.garantir_contato(camp['conta_id'], telefone)
    valores = [_resolver(v, 'Teste', camp['nome_padrao'] or 'Teste')
               for v in camp['valores_corpo']]
    cabecalho = _resolver(camp['valor_cabecalho'], 'Teste', camp['nome_padrao'] or 'Teste')
    try:
        core.enviar_template(contato_id, camp['template_id'], valores, cabecalho,
                             autor_id=autor_id)
    except cloud.ErroWhatsApp as e:
        raise core.ErroDeUso(f'A Meta recusou o teste: {e}') from None
    portas.execute('UPDATE wa_campanhas SET teste_em = NOW() WHERE id = %s', (campanha_id,))


def iniciar(campanha_id):
    camp = _campanha(campanha_id)
    if camp['status'] not in ('rascunho', 'pausada'):
        raise core.ErroDeUso(f'Este disparo está {camp["status"]}.')
    if not camp['teste_em']:
        raise core.ErroDeUso('Mande um teste para o seu número antes de liberar o lote.')
    portas.execute(
        """UPDATE wa_campanhas SET status = 'enviando', pausa_motivo = NULL,
                  iniciado_em = COALESCE(iniciado_em, NOW())
           WHERE id = %s AND status IN ('rascunho', 'pausada')""", (campanha_id,))
    _lancar(campanha_id)


def pausar(campanha_id, motivo='Pausado à mão.'):
    portas.execute(
        """UPDATE wa_campanhas SET status = 'pausada', pausa_motivo = %s, runner_ate = NULL
           WHERE id = %s AND status = 'enviando'""", (motivo[:300], campanha_id))


def cancelar(campanha_id):
    """Para de vez. O que já saiu, saiu; o que estava na fila fica como estava."""
    portas.execute(
        """UPDATE wa_campanhas SET status = 'cancelada', runner_ate = NULL, concluido_em = NOW()
           WHERE id = %s AND status IN ('rascunho', 'enviando', 'pausada')""", (campanha_id,))


# ── Quem envia ───────────────────────────────────────────────────────────────

def acordar():
    """Retoma campanhas 'enviando' que ficaram sem ninguém (deploy, worker reciclado)."""
    try:
        orfas = portas.fetch_all(
            """SELECT id FROM wa_campanhas
               WHERE status = 'enviando' AND (runner_ate IS NULL OR runner_ate < NOW())""")
    except Exception as e:
        logger.error(f'[wa] acordar: {e}')
        return
    for linha in orfas:
        _lancar(linha['id'])


def _lancar(campanha_id):
    chave = str(campanha_id)
    viva = _threads.get(chave)
    if viva and viva.is_alive():
        return
    t = threading.Thread(target=_thread, args=(chave,), daemon=True, name=f'wa-disparo-{chave[:8]}')
    _threads[chave] = t
    t.start()


def _thread(campanha_id):
    try:
        fim = rodar(campanha_id)
        logger.info(f'[wa] disparo {campanha_id[:8]}: {fim}')
    except Exception:
        logger.exception(f'[wa] disparo {campanha_id[:8]} caiu')


def rodar(campanha_id, *, pausa=PAUSA_ENTRE_ENVIOS, max_envios=None):
    """Envia a fila até acabar, pausar ou perder o bastão. Devolve o motivo do fim."""
    eu = uuid.uuid4().hex
    camp = portas.execute_returning(
        f"""UPDATE wa_campanhas SET runner = %s, runner_ate = NOW() + {BASTAO}
            WHERE id = %s AND status = 'enviando'
              AND (runner_ate IS NULL OR runner_ate < NOW())
            RETURNING template_id, valores_corpo, valor_cabecalho, nome_padrao""",
        (eu, campanha_id))
    if not camp:
        return 'ocupada'
    # O que o dono anterior deixou pela metade: não dá para saber se chegou.
    portas.execute(
        """UPDATE wa_campanha_envios
           SET status = 'incerto', erro = 'Interrompido no meio do envio; pode ter chegado.'
           WHERE campanha_id = %s AND status = 'enviando'""", (campanha_id,))
    feitos = falhas_seguidas = 0
    while True:
        if not portas.execute_returning(
                f"""UPDATE wa_campanhas SET runner_ate = NOW() + {BASTAO}
                    WHERE id = %s AND status = 'enviando' AND runner = %s RETURNING id""",
                (campanha_id, eu)):
            return 'parada'
        if max_envios is not None and feitos >= max_envios:
            portas.execute('UPDATE wa_campanhas SET runner_ate = NULL WHERE id = %s AND runner = %s',
                           (campanha_id, eu))
            return 'limite'
        envio = portas.execute_returning(
            """UPDATE wa_campanha_envios SET status = 'enviando', tentado_em = NOW()
               WHERE id = (SELECT id FROM wa_campanha_envios
                           WHERE campanha_id = %s AND status = 'pendente'
                           ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
               RETURNING id, contato_id, nome""", (campanha_id,))
        if not envio:
            portas.execute(
                """UPDATE wa_campanhas SET status = 'concluida', concluido_em = NOW(),
                          runner_ate = NULL
                   WHERE id = %s AND status = 'enviando' AND runner = %s""", (campanha_id, eu))
            return 'concluida'
        feitos += 1
        valores = [_resolver(v, envio['nome'], camp['nome_padrao']) for v in camp['valores_corpo']]
        cabecalho = _resolver(camp['valor_cabecalho'], envio['nome'], camp['nome_padrao'])
        try:
            mensagem_id = core.enviar_template(envio['contato_id'], camp['template_id'], valores,
                                               cabecalho, campanha_id=campanha_id)
        except core.ErroGeral as e:
            _marcar(envio['id'], 'pendente', None)
            pausar(campanha_id, str(e))
            return 'pausada'
        except core.ErroDeUso as e:
            _marcar(envio['id'], 'pulado', str(e))
            falhas_seguidas += 1
        except cloud.ErroWhatsApp as e:
            if e.para_o_disparo:
                # Recusa que vale para todos: nada saiu, este volta para a fila.
                _marcar(envio['id'], 'pendente', None)
                pausar(campanha_id, f'A Meta recusou: {e}')
                return 'pausada'
            _marcar(envio['id'], 'incerto' if e.incerto else 'falhou', str(e))
            falhas_seguidas += 1
        else:
            falhas_seguidas = 0
            portas.execute(
                "UPDATE wa_campanha_envios SET status = 'enviado', mensagem_id = %s, erro = NULL "
                "WHERE id = %s", (mensagem_id, envio['id']))
        if falhas_seguidas >= FALHAS_SEGUIDAS_MAX:
            pausar(campanha_id, f'{FALHAS_SEGUIDAS_MAX} envios seguidos sem sucesso. '
                                'Veja os motivos antes de retomar.')
            return 'pausada'
        if pausa:
            time.sleep(pausa)


def _marcar(envio_id, status, erro):
    portas.execute('UPDATE wa_campanha_envios SET status = %s, erro = %s WHERE id = %s',
                   (status, (erro or None) and erro[:500], envio_id))
