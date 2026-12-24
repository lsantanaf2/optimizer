"""
Contas, contatos, conversas, mensagens e modelos do WhatsApp.

Três regras que valem para o arquivo inteiro:

1. "Agora" é o do banco. A janela de 24h é `ultima_entrada_em` contra `NOW()`,
   nunca contra o relógio da aplicação (que anda ~100s atrás).
2. O webhook repete. Toda gravação que vem dele aguenta chegar duas vezes
   (`wamid` único; status só anda para a frente).
3. Mensagem que pode ter saído não é reenviada sozinha.
"""

import json
import logging
import re
from decimal import Decimal

from modules.wa import cloud, portas, precos, webhook

logger = logging.getLogger(__name__)

TEXTO_MAX = 4096


from modules.wa import clientes  # noqa: E402
from modules.wa.erros import ErroDeUso, ErroGeral  # noqa: E402,F401


# ── Telefone ─────────────────────────────────────────────────────────────────

try:
    import phonenumbers as _pn
except ImportError:  # pragma: no cover
    _pn = None


def ler_telefone(bruto, ddi=None, pais='BR'):
    """Telefone do Brasil ou de fora, do jeito que vem em planilha.

    Devolve (dígitos com DDI, país em duas letras ou None, corrigido). Levanta
    ErroDeUso com o motivo se não der para aproveitar. A ordem das tentativas:
    1. com '+' ou '00' na frente, vale o DDI escrito;
    2. coluna de DDI à parte, se a planilha tiver;
    3. número brasileiro (com ou sem 55);
    4. celular brasileiro antigo, sem o 9: o 9 entra;
    5. número de fora escrito com DDI mas sem o '+'.
    Sem DDI nenhum, um número que serve para o Brasil é lido como do Brasil.
    """
    texto = str(bruto or '').strip().lstrip("'").strip()
    if re.fullmatch(r'\d+[.,]0+', texto):                      # planilha: 5511987654321.0
        texto = re.split(r'[.,]', texto)[0]
    if re.fullmatch(r'\d(?:[.,]\d+)?[eE]\+?\d+', texto):         # planilha: 5,51199E+12
        raise ErroDeUso('A planilha abreviou o número (5,5E+12). Formate a coluna como texto.')
    digitos = re.sub(r'\D', '', texto)
    if not digitos:
        raise ErroDeUso('Sem telefone.')
    com_ddi = texto.startswith('+')
    if not com_ddi and digitos.startswith('00') and len(digitos) > 10:
        digitos, com_ddi = digitos[2:], True
    if _pn is None:                                           # sem a biblioteca: só o básico
        if not com_ddi and len(digitos) in (10, 11):
            return '55' + digitos, 'BR', False
        if 11 <= len(digitos) <= 15:
            return digitos, ('BR' if digitos.startswith('55') else None), False
        raise ErroDeUso('Telefone inválido.')

    # (número, região para ler sem DDI, é correção?)
    tentativas = []
    if com_ddi:
        tentativas.append(('+' + digitos, None, False))
    else:
        ddi = re.sub(r'\D', '', str(ddi or ''))
        if ddi and not digitos.startswith(ddi):
            tentativas.append(('+' + ddi + digitos, None, False))
        tentativas.append((digitos, pais, False))
        if pais == 'BR':
            if len(digitos) == 10 and digitos[2] in '6789':
                tentativas.append((digitos[:2] + '9' + digitos[2:], 'BR', True))
            if len(digitos) == 12 and digitos.startswith('55') and digitos[4] in '6789':
                tentativas.append(('+' + digitos[:4] + '9' + digitos[4:], None, True))
        tentativas.append(('+' + digitos, None, False))
    if digitos.startswith('521') and len(digitos) == 13:      # México no formato antigo (+52 1 ...)
        tentativas.append(('+52' + digitos[3:], None, True))
    for numero, regiao, corrigido in tentativas:
        try:
            lido = _pn.parse(numero, regiao)
        except _pn.NumberParseException:
            continue
        if _pn.is_valid_number(lido):
            return (_pn.format_number(lido, _pn.PhoneNumberFormat.E164)[1:],
                    _pn.region_code_for_number(lido), corrigido)
    if len(digitos) < 8:
        raise ErroDeUso('Faltam dígitos.')
    if len(digitos) > 15:
        raise ErroDeUso('Dígitos demais para um telefone.')
    raise ErroDeUso('Não é um telefone do Brasil nem de outro país. Se for de fora, ponha o DDI.')


def nome_do_pais(sigla):
    """'PT' → 'Portugal'. Sem a biblioteca (ou sigla estranha), a própria sigla."""
    if not sigla:
        return 'País não identificado'
    try:
        from phonenumbers import geocoder
        return geocoder._region_display_name(sigla, 'pt') or sigla
    except Exception:
        return sigla


def normalizar_telefone(bruto, pais='BR'):
    """Dígitos com DDI ('5511987654321'). Levanta ErroDeUso se não é telefone."""
    try:
        return ler_telefone(bruto, pais=pais)[0]
    except ErroDeUso as e:
        raise ErroDeUso(f'Telefone inválido ({str(bruto or "").strip()[:30]}): {e}') from None


def chave_telefone(numero):
    """Identidade do telefone. Celular brasileiro perde o 9º dígito: a Meta
    devolve a mesma pessoa como 5513974135602 e como 551374135602. O mesmo
    acontece com o 1 do México (521...) e o 9 da Argentina (549...)."""
    d = re.sub(r'\D', '', str(numero or ''))
    if d.startswith('55') and len(d) == 13 and d[4] == '9':
        d = d[:4] + d[5:]
    elif d.startswith('521') and len(d) == 13:
        d = '52' + d[3:]
    elif d.startswith('549') and len(d) == 13:
        d = '54' + d[3:]
    return d


def variantes_telefone(numero):
    """As duas grafias (com e sem o 9) de um celular brasileiro, em E.164."""
    chave = chave_telefone(numero)
    if chave.startswith('55') and len(chave) == 12:
        return ['+' + chave, '+' + chave[:4] + '9' + chave[4:]]
    return ['+' + chave] if chave else []


# ── Serialização ─────────────────────────────────────────────────────────────

def _json(row):
    if row is None:
        return None
    saida = {}
    for k, v in dict(row).items():
        if hasattr(v, 'isoformat'):
            v = v.isoformat()
        elif v.__class__.__name__ in ('UUID', 'Decimal'):
            v = str(v) if v.__class__.__name__ == 'UUID' else float(v)
        saida[k] = v
    return saida


# ── Contas ───────────────────────────────────────────────────────────────────

_CONTA_PUBLICA = """id, nome, waba_id, phone_number_id, numero, nome_verificado, qualidade,
    escopos, token_expira_em, webhook_assinado_em, webhook_visto_em, margem_pct, ativo,
    (token_expira_em IS NOT NULL AND token_expira_em < NOW()) AS token_vencido"""


def listar_contas(org_id):
    """Os números de um cliente. Nunca inclui o token."""
    return [_json(r) for r in portas.fetch_all(
        f'SELECT {_CONTA_PUBLICA} FROM wa_contas WHERE org_id = %s ORDER BY criado_em',
        (org_id,))]


def obter_conta(conta_id):
    return _json(portas.fetch_one(
        f'SELECT {_CONTA_PUBLICA} FROM wa_contas WHERE id = %s', (conta_id,)))


def _conta_com_token(conta_id):
    row = portas.fetch_one('SELECT * FROM wa_contas WHERE id = %s', (conta_id,))
    if not row:
        raise ErroGeral('Número não encontrado.')
    if not row['ativo']:
        raise ErroGeral('Este número está desativado.')
    conta = dict(row)
    conta['token'] = portas.decifrar(conta.pop('access_token'))
    return conta


def links_da_meta(da_casa=True):
    """Páginas da Meta usadas no passo a passo. Para a casa, já no portfólio
    certo; para cliente, sem portfólio (o nosso não é o dele)."""
    base = 'https://business.facebook.com/latest'
    negocio = f'business_id={portas.portfolio_id()}' if da_casa else ''
    return {
        'numero': f'{base}/settings/whatsapp_accounts?{negocio}',
        'mensagens': f'{base}/settings/messaging_accounts?{negocio}',
        'sistema': f'{base}/settings/system_users?{negocio}',
        'gerenciador': f'{base}/whatsapp_manager/phone_numbers?{negocio}',
        'app': f'https://developers.facebook.com/apps/{portas.app_id()}/dashboard/',
    }


# O que um token de WhatsApp pode ter sem virar risco: as duas permissões dele
# e o que a Meta inclui sozinha.
_ESCOPOS_ESPERADOS = frozenset(cloud.ESCOPOS) | {'public_profile'}


def _avisos_do_token(info):
    """Riscos de um token que funciona. Não impedem de conectar."""
    avisos = []
    if info.get('type') != 'SYSTEM_USER':
        avisos.append('É o token de uma pessoa, não do usuário do sistema: vence e para de '
                      'funcionar se ela sair ou trocar a senha. Serve só para testar.')
    sobra = sorted(set(info.get('scopes') or []) - _ESCOPOS_ESPERADOS)
    if sobra:
        avisos.append('Tem permissão além do WhatsApp (' + ', '.join(sobra) + '). Se vazar, o '
                      'estrago é maior: gere outro marcando só as duas do WhatsApp.')
    return avisos


def token_salvo(conta_id):
    """Token de um número já conectado, para ligar outro sem colar de novo."""
    return _conta_com_token(conta_id)['token']


def conferir_token(token):
    """O que o token alcança: contas WhatsApp e os números de cada uma."""
    token = (token or '').strip()
    if not token:
        raise ErroDeUso('Cole o token.')
    try:
        info = cloud.info_token(token, portas.app_id(), portas.app_secret())
    except cloud.ErroWhatsApp as e:
        raise ErroDeUso(f'A Meta não conferiu o token: {e}') from None
    if not info.get('is_valid'):
        raise ErroDeUso('A Meta não reconhece esse token. Gere outro e cole inteiro.')
    if str(info.get('app_id')) != portas.app_id():
        raise ErroDeUso('Esse token é de outro app. Gere de novo escolhendo o app do Optimizer.')
    escopos = info.get('scopes') or []
    faltam = [e for e in cloud.ESCOPOS if e not in escopos]
    if faltam:
        raise ErroDeUso('Faltou marcar a permissão ' + ' e '.join(faltam) + ' ao gerar o token.')
    opcoes = []
    for waba_id in cloud.wabas_do_token(info):
        try:
            dados = cloud.waba(token, waba_id)
            nums = cloud.numeros(token, waba_id)
        except cloud.ErroWhatsApp as e:
            logger.warning(f'[wa] conta {waba_id} não lida: {e}')
            continue
        opcoes.append({'waba_id': waba_id, 'nome': dados.get('name') or waba_id, 'numeros': [
            {'phone_number_id': n.get('id'), 'numero': n.get('display_phone_number'),
             'nome_verificado': n.get('verified_name'), 'qualidade': n.get('quality_rating'),
             'plataforma': n.get('platform_type'),
             'confirmado': n.get('code_verification_status') != 'NOT_VERIFIED'
             or n.get('platform_type') == 'CLOUD_API'} for n in nums]})
    if not opcoes:
        raise ErroDeUso('O token é válido mas não alcança nenhuma conta do WhatsApp. '
                        'Atribua a conta WhatsApp ao usuário do sistema e gere de novo.')
    return {'opcoes': opcoes, 'escopos': sorted(escopos), 'expira': info.get('expires_at') or None,
            'avisos': _avisos_do_token(info)}


def conectar(token, waba_id, phone_number_id, owner_id=None, *, org_id):
    ja = portas.fetch_one('SELECT org_id, ativo FROM wa_contas WHERE phone_number_id = %s',
                          (str(phone_number_id),))
    if ja and str(ja['org_id']) != str(org_id):
        raise ErroDeUso('Esse número já está conectado em outra conta. Fale com o suporte.')
    if not (ja and ja['ativo']):
        clientes.exigir_vaga_de_numero(org_id)
    conferido = conferir_token(token)
    escolha = next((dict(n, waba=o) for o in conferido['opcoes'] for n in o['numeros']
                    if o['waba_id'] == str(waba_id)
                    and n['phone_number_id'] == str(phone_number_id)), None)
    if not escolha:
        raise ErroDeUso('Esse número não está entre os que o token alcança.')
    row = portas.execute_returning(
        """INSERT INTO wa_contas (nome, waba_id, phone_number_id, numero, nome_verificado,
                                  qualidade, access_token, escopos, token_expira_em, owner_id,
                                  org_id)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, to_timestamp(%s), %s, %s)
           ON CONFLICT (phone_number_id) DO UPDATE SET
               nome = EXCLUDED.nome, waba_id = EXCLUDED.waba_id, numero = EXCLUDED.numero,
               nome_verificado = EXCLUDED.nome_verificado, qualidade = EXCLUDED.qualidade,
               access_token = EXCLUDED.access_token, escopos = EXCLUDED.escopos,
               token_expira_em = EXCLUDED.token_expira_em, ativo = TRUE, atualizado_em = NOW()
           RETURNING id""",
        (escolha['nome_verificado'] or escolha['numero'] or escolha['waba']['nome'],
         str(waba_id), str(phone_number_id), escolha['numero'], escolha['nome_verificado'],
         escolha['qualidade'], portas.cifrar(token.strip()), ','.join(conferido['escopos']),
         conferido['expira'], owner_id, org_id))
    return obter_conta(row['id'])


_NOME_NA_META = {
    'APPROVED': ('ok', 'Aprovado.'),
    'AVAILABLE_WITHOUT_REVIEW': ('ok', 'Em uso, sem precisar de análise.'),
    'PENDING_REVIEW': ('alerta', 'Em análise na Meta.'),
    'DECLINED': ('ruim', 'Reprovado. Troque o nome no Gerenciador do WhatsApp.'),
    'EXPIRED': ('ruim', 'A aprovação venceu. Peça de novo no Gerenciador do WhatsApp.'),
}
_FORA_DA_API = frozenset({'DISCONNECTED', 'PENDING', 'UNVERIFIED', 'MIGRATED', 'DELETED'})


def situacao(conta_id):
    """Pergunta à Meta, agora, o que falta para o número funcionar.

    Cada passo: {chave, titulo, estado: ok|alerta|ruim|manual, detalhe, acao, link}.
    Falha de leitura vira 'alerta' no passo, nunca erro da tela inteira.
    """
    conta = _conta_com_token(conta_id)
    passos = []

    def passo(chave, titulo, estado, detalhe, acao=None, link=None):
        passos.append({'chave': chave, 'titulo': titulo, 'estado': estado,
                       'detalhe': detalhe, 'acao': acao, 'link': link})

    try:
        info = cloud.info_token(conta['token'], portas.app_id(), portas.app_secret())
    except cloud.ErroWhatsApp as e:
        passo('token', 'Token', 'alerta', f'Não deu para conferir agora: {e}')
    else:
        faltam = [e for e in cloud.ESCOPOS if e not in (info.get('scopes') or [])]
        if not info.get('is_valid') or faltam:
            passo('token', 'Token', 'ruim',
                  'Perdeu a permissão ' + ' e '.join(faltam) + '. Gere outro e conecte de novo.'
                  if info.get('is_valid') else
                  'A Meta não aceita mais este token. Gere outro e conecte de novo.',
                  link='sistema')
            return passos
        avisos = _avisos_do_token(info)
        passo('token', 'Token', 'alerta' if avisos else 'ok',
              ' '.join(avisos) or 'Válido, do usuário do sistema e só com as permissões do WhatsApp.',
              link='sistema' if avisos else None)

    try:
        n = cloud.numero(conta['token'], conta['phone_number_id'])
    except cloud.ErroWhatsApp as e:
        passo('numero', 'Número', 'alerta', f'Não deu para conferir agora: {e}')
    else:
        portas.execute(
            """UPDATE wa_contas SET qualidade = COALESCE(%s, qualidade),
                      nome_verificado = COALESCE(%s, nome_verificado) WHERE id = %s""",
            (n.get('quality_rating'), n.get('verified_name'), conta_id))
        na_api = n.get('platform_type') == 'CLOUD_API' and n.get('status') not in _FORA_DA_API
        confirmado = na_api or n.get('code_verification_status') == 'VERIFIED'
        passo('confirmado', 'Número confirmado por código', 'ok' if confirmado else 'ruim',
              'A Meta já confirmou que o número é seu.' if confirmado else
              'Falta confirmar o código de SMS ou ligação, na tela da Meta.',
              link=None if confirmado else 'gerenciador')
        if not na_api:
            passo('api', 'Ligado na API oficial', 'ruim',
                  'Crie o PIN de 6 dígitos para ligar.' if confirmado else
                  'Só dá para ligar depois de confirmar o código.',
                  acao='registrar-numero' if confirmado else None)
        elif n.get('status') in (None, 'CONNECTED'):
            passo('api', 'Ligado na API oficial', 'ok', 'Pronto para enviar e receber.')
        else:
            passo('api', 'Ligado na API oficial', 'alerta',
                  f'Ligado, mas a Meta marcou o número como {n["status"]}.', link='gerenciador')
        estado, detalhe = _NOME_NA_META.get(
            n.get('name_status'), ('alerta', 'A Meta não informou a situação do nome.'))
        passo('nome', f'Nome de exibição: {n.get("verified_name") or "sem nome"}', estado, detalhe,
              link='gerenciador' if estado == 'ruim' else None)

    try:
        assinado = portas.app_id() in cloud.apps_assinados(conta['token'], conta['waba_id'])
    except cloud.ErroWhatsApp as e:
        passo('recebimento', 'Recebimento de mensagens', 'alerta',
              f'Não deu para conferir agora: {e}', acao='ligar-webhook')
    else:
        if not assinado or not conta['webhook_assinado_em']:
            passo('recebimento', 'Recebimento de mensagens', 'ruim',
                  'Desligado: o que as pessoas mandarem não chega aqui.', acao='ligar-webhook')
        elif not conta['webhook_visto_em']:
            passo('recebimento', 'Recebimento de mensagens', 'alerta',
                  'Ligado, mas nada chegou ainda. Mande uma mensagem para o número para testar.',
                  acao='ligar-webhook')
        else:
            passo('recebimento', 'Recebimento de mensagens', 'ok', 'Ligado e recebendo.')

    passo('pagamento', 'Forma de pagamento', 'manual',
          'A Meta não informa isso por aqui. Sem cartão, os modelos não são entregues.',
          link='mensagens')
    return passos


_PINS_FRACOS = frozenset({'123456', '654321', '012345', '123123', '121212', '112233'})


def ligar_webhook(conta_id, url):
    """Aponta o webhook do app para nós e liga a conta WhatsApp ao app."""
    conta = _conta_com_token(conta_id)
    segredo = portas.app_secret()
    try:
        cloud.configurar_webhook(portas.app_id(), segredo, url,
                                 webhook.token_de_verificacao(segredo))
        cloud.assinar_app(conta['token'], conta['waba_id'])
    except cloud.ErroWhatsApp as e:
        raise ErroDeUso(f'A Meta recusou: {e}') from None
    portas.execute('UPDATE wa_contas SET webhook_assinado_em = NOW() WHERE id = %s', (conta_id,))
    return obter_conta(conta_id)


def registrar_numero(conta_id, pin):
    if not re.fullmatch(r'\d{6}', str(pin or '')):
        raise ErroDeUso('O PIN tem 6 dígitos.')
    if len(set(str(pin))) == 1 or str(pin) in _PINS_FRACOS:
        raise ErroDeUso('Esse PIN é fácil de adivinhar. Escolha outro.')
    conta = _conta_com_token(conta_id)
    try:
        cloud.registrar_numero(conta['token'], conta['phone_number_id'], pin)
    except cloud.ErroWhatsApp as e:
        raise ErroDeUso(f'A Meta recusou: {e}') from None


def definir_ativo(conta_id, ativo):
    if ativo:
        atual = portas.fetch_one('SELECT org_id, ativo FROM wa_contas WHERE id = %s', (conta_id,))
        if atual and not atual['ativo']:
            clientes.exigir_vaga_de_numero(atual['org_id'])
    portas.execute('UPDATE wa_contas SET ativo = %s, atualizado_em = NOW() WHERE id = %s',
                   (bool(ativo), conta_id))


# ── Contatos e conversas ─────────────────────────────────────────────────────

def _contato(cur, conta_id, *, wa_id=None, bsuid=None, nome=None, nome_perfil=None,
             username=None):
    """Acha ou cria a pessoa. Devolve o id."""
    wa_id = re.sub(r'\D', '', str(wa_id or '')) or None
    chave = chave_telefone(wa_id) if wa_id else None
    achado = None
    if chave:
        cur.execute('SELECT id FROM wa_contatos WHERE conta_id = %s AND chave = %s',
                    (conta_id, chave))
        achado = cur.fetchone()
    if not achado and bsuid:
        cur.execute('SELECT id FROM wa_contatos WHERE conta_id = %s AND bsuid = %s LIMIT 1',
                    (conta_id, bsuid))
        achado = cur.fetchone()
    if achado:
        # Quem era só nome de usuário e agora veio com telefone passa a ser
        # identificado pelo telefone (não havia linha com essa chave: foi a
        # primeira coisa procurada).
        cur.execute(
            """UPDATE wa_contatos SET
                   wa_id = COALESCE(%s, wa_id), bsuid = COALESCE(%s, bsuid),
                   username = COALESCE(%s, username), nome = COALESCE(nome, %s),
                   nome_perfil = COALESCE(%s, nome_perfil),
                   chave = CASE WHEN chave LIKE 'u:%%' AND %s::text IS NOT NULL
                                THEN %s ELSE chave END
               WHERE id = %s""",
            (wa_id, bsuid, username, nome, nome_perfil, chave, chave, achado['id']))
        return achado['id']
    if not chave and not bsuid:
        raise ErroDeUso('Contato sem telefone e sem identificador.')
    cur.execute(
        """INSERT INTO wa_contatos (conta_id, chave, wa_id, bsuid, username, nome, nome_perfil)
           VALUES (%s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (conta_id, chave) DO UPDATE SET
               nome_perfil = COALESCE(EXCLUDED.nome_perfil, wa_contatos.nome_perfil)
           RETURNING id""",
        (conta_id, chave or f'u:{bsuid}', wa_id, bsuid, username, nome, nome_perfil))
    return cur.fetchone()['id']


def garantir_contato(conta_id, telefone, nome=None):
    """Contato a partir de um telefone digitado ou vindo de uma lista."""
    digitos = normalizar_telefone(telefone)
    nome = (nome or '').strip()[:120] or None
    with portas.get_cursor() as cur:
        return str(_contato(cur, conta_id, wa_id=digitos, nome=nome))


_JANELA = """(c.ultima_entrada_em > NOW() - INTERVAL '24 hours') AS janela_aberta,
    GREATEST(0, EXTRACT(EPOCH FROM (c.ultima_entrada_em + INTERVAL '24 hours' - NOW())))::int
        AS janela_segundos"""

_CONTATO = f"""c.id, c.conta_id, c.wa_id, c.username, c.nome, c.nome_perfil, c.optout_em,
    c.ultima_entrada_em, c.ultima_msg_em, c.ultima_msg_previa, c.ultima_msg_direcao,
    c.nao_lidas, {_JANELA}"""


def listar_conversas(conta_id, busca=None, limite=200):
    """Quem está em conversa: recebeu resposta nossa à mão ou escreveu. Quem só
    recebeu disparo não entra — senão 5 mil envios enterram o atendimento."""
    filtro, params = '', [conta_id]
    busca = (busca or '').strip()
    if busca:
        filtro = "AND (c.nome ILIKE %s OR c.nome_perfil ILIKE %s OR c.wa_id LIKE %s)"
        params += [f'%{busca}%', f'%{busca}%', f'%{re.sub(r"[^0-9]", "", busca) or "#"}%']
    params.append(limite)
    return [_json(r) for r in portas.fetch_all(
        f"""SELECT {_CONTATO}, v.estado AS ia_estado, v.rascunho IS NOT NULL AS ia_rascunho
            FROM wa_contatos c LEFT JOIN wa_ia_conversas v ON v.contato_id = c.id
            WHERE c.conta_id = %s AND c.ultima_msg_em IS NOT NULL {filtro}
            ORDER BY c.ultima_msg_em DESC LIMIT %s""", params)]


def obter_contato(contato_id):
    return _json(portas.fetch_one(
        f'SELECT {_CONTATO} FROM wa_contatos c WHERE c.id = %s', (contato_id,)))


_MENSAGEM = """id, direcao, tipo, corpo, por_ia, midia_id IS NOT NULL AS tem_midia, midia_mime,
    template_nome, campanha_id, status, erro_codigo, erro_texto, categoria, cobravel,
    criado_em, entregue_em, lida_em"""


def listar_mensagens(contato_id, limite=200):
    linhas = portas.fetch_all(
        f"""SELECT {_MENSAGEM} FROM wa_mensagens WHERE contato_id = %s
            ORDER BY criado_em DESC, seq DESC LIMIT %s""", (contato_id, limite))
    return [_json(r) for r in reversed(linhas)]


def marcar_lidas(contato_id):
    """Zera o contador e avisa a Meta (os dois tiques azuis do contato)."""
    portas.execute('UPDATE wa_contatos SET nao_lidas = 0 WHERE id = %s', (contato_id,))
    ultima = portas.fetch_one(
        """SELECT m.wamid, m.conta_id FROM wa_mensagens m
           WHERE m.contato_id = %s AND m.direcao = 'entrada' AND m.wamid IS NOT NULL
           ORDER BY m.criado_em DESC, m.seq DESC LIMIT 1""", (contato_id,))
    if not ultima:
        return
    try:
        conta = _conta_com_token(ultima['conta_id'])
        cloud.marcar_lida(conta['token'], conta['phone_number_id'], ultima['wamid'])
    except (cloud.ErroWhatsApp, ErroDeUso) as e:
        logger.info(f'[wa] marcar lida: {e}')      # cosmético; não falha a tela


def definir_optout(contato_id, saiu, motivo=None):
    portas.execute(
        """UPDATE wa_contatos SET optout_em = CASE WHEN %s THEN COALESCE(optout_em, NOW()) END,
                                  optout_motivo = CASE WHEN %s THEN %s END
           WHERE id = %s""", (bool(saiu), bool(saiu), motivo, contato_id))


# ── Envio ────────────────────────────────────────────────────────────────────

def _contexto_de_envio(contato_id):
    row = portas.fetch_one(
        f"""SELECT c.id, c.conta_id, c.wa_id, c.bsuid, c.optout_em, {_JANELA}
            FROM wa_contatos c WHERE c.id = %s""", (contato_id,))
    if not row:
        raise ErroDeUso('Contato não encontrado.')
    destino = row['wa_id'] or row['bsuid']
    if not destino:
        raise ErroDeUso('Contato sem telefone.')
    conta = _conta_com_token(row['conta_id'])
    clientes.exigir_envio(conta['org_id'])      # assinatura vencida pausa o disparo inteiro
    return row, conta, destino


def _abrir_envio(contexto, conta, *, tipo, corpo, autor_id, template_nome=None,
                 campanha_id=None, categoria=None, por_ia=False):
    return portas.execute_returning(
        """INSERT INTO wa_mensagens (conta_id, contato_id, direcao, tipo, corpo, status,
                                     template_nome, campanha_id, categoria, autor_id, por_ia)
           VALUES (%s, %s, 'saida', %s, %s, 'enviando', %s, %s, %s, %s, %s) RETURNING id""",
        (conta['id'], contexto['id'], tipo, corpo, template_nome, campanha_id, categoria,
         autor_id, bool(por_ia)))['id']


def _fechar_envio(mensagem_id, contexto, resultado, *, corpo, aparece_na_conversa):
    with portas.get_cursor() as cur:
        cur.execute("""UPDATE wa_mensagens SET wamid = %s,
                              status = CASE WHEN status = 'enviando' THEN 'enviada' ELSE status END
                       WHERE id = %s""", (resultado['wamid'], mensagem_id))
        # A Meta diz qual é o wa_id de verdade (com ou sem o 9): passa a valer.
        cur.execute(
            """UPDATE wa_contatos SET
                   wa_id = COALESCE(%s, wa_id), bsuid = COALESCE(%s, bsuid),
                   ultima_msg_em      = CASE WHEN %s THEN NOW() ELSE ultima_msg_em END,
                   ultima_msg_previa  = CASE WHEN %s THEN %s ELSE ultima_msg_previa END,
                   ultima_msg_direcao = CASE WHEN %s THEN 'saida' ELSE ultima_msg_direcao END
               WHERE id = %s""",
            (resultado.get('wa_id'), resultado.get('bsuid'), aparece_na_conversa,
             aparece_na_conversa, (corpo or '')[:160], aparece_na_conversa, contexto['id']))


def _falhar_envio(mensagem_id, erro):
    texto = str(erro)
    if erro.incerto:
        texto += ' Pode ter chegado mesmo assim: confira antes de mandar de novo.'
    portas.execute(
        "UPDATE wa_mensagens SET status = 'falhou', erro_codigo = %s, erro_texto = %s WHERE id = %s",
        (erro.codigo, texto[:500], mensagem_id))


def enviar_texto(contato_id, texto, autor_id=None, por_ia=False):
    """Texto livre. Só com a janela de 24h aberta; fora dela, só modelo."""
    texto = (texto or '').strip()
    if not texto:
        raise ErroDeUso('Escreva a mensagem.')
    if len(texto) > TEXTO_MAX:
        raise ErroDeUso(f'A mensagem passa de {TEXTO_MAX} caracteres.')
    contexto, conta, destino = _contexto_de_envio(contato_id)
    if not contexto['janela_aberta']:
        raise ErroDeUso('A janela de 24h fechou: este contato não escreve há mais de um dia. '
                        'Use um modelo aprovado para reabrir a conversa.')
    mensagem_id = _abrir_envio(contexto, conta, tipo='text', corpo=texto, autor_id=autor_id,
                               categoria='service', por_ia=por_ia)
    try:
        resultado = cloud.enviar_texto(conta['token'], conta['phone_number_id'], destino, texto)
    except cloud.ErroWhatsApp as e:
        _falhar_envio(mensagem_id, e)
        raise
    _fechar_envio(mensagem_id, contexto, resultado, corpo=texto, aparece_na_conversa=True)
    return str(mensagem_id)


def enviar_template(contato_id, template_id, valores_corpo=None, valor_cabecalho=None, *,
                    autor_id=None, campanha_id=None):
    """Modelo aprovado. Levanta ErroDeUso (nada saiu) ou ErroWhatsApp (a Meta recusou)."""
    contexto, conta, destino = _contexto_de_envio(contato_id)
    modelo = portas.fetch_one(
        'SELECT * FROM wa_templates WHERE id = %s AND conta_id = %s',
        (template_id, conta['id']))
    if not modelo:
        raise ErroGeral('Modelo não encontrado neste número.')
    if modelo['status'] != 'APPROVED':
        raise ErroGeral(f'O modelo "{modelo["nome"]}" não está aprovado ({modelo["status"]}).')
    categoria = (modelo['categoria'] or '').lower() or None
    if categoria == 'marketing' and contexto['optout_em']:
        raise ErroDeUso('Este contato pediu para não receber promoções.')
    try:
        componentes = cloud.componentes_de_envio(modelo['componentes'], valores_corpo,
                                                 valor_cabecalho)
    except ValueError as e:
        raise ErroDeUso(str(e)) from None
    corpo = cloud.texto_renderizado(modelo['componentes'], valores_corpo, valor_cabecalho)
    mensagem_id = _abrir_envio(contexto, conta, tipo='template', corpo=corpo, autor_id=autor_id,
                               template_nome=modelo['nome'], campanha_id=campanha_id,
                               categoria=categoria)
    try:
        resultado = cloud.enviar_template(conta['token'], conta['phone_number_id'], destino,
                                          modelo['nome'], modelo['idioma'], componentes)
    except cloud.ErroWhatsApp as e:
        _falhar_envio(mensagem_id, e)
        raise
    _fechar_envio(mensagem_id, contexto, resultado, corpo=corpo,
                  aparece_na_conversa=campanha_id is None)
    return str(mensagem_id)


def midia_da_mensagem(mensagem_id):
    """(token, id da mídia, mime) para a rota que entrega o arquivo ao operador."""
    row = portas.fetch_one(
        'SELECT conta_id, midia_id, midia_mime FROM wa_mensagens WHERE id = %s', (mensagem_id,))
    if not row or not row['midia_id']:
        return None
    return _conta_com_token(row['conta_id'])['token'], row['midia_id'], row['midia_mime']


# ── Webhook ──────────────────────────────────────────────────────────────────

_STATUS = {'sent': 'enviada', 'delivered': 'entregue', 'read': 'lida', 'failed': 'falhou'}
_ORDEM = {'enviada': 1, 'entregue': 2, 'lida': 3}


def processar_webhook(payload):
    """Grava tudo o que veio. Devolve quantos eventos foram aplicados.

    Erro de banco sobe: a rota responde 500 e a Meta repete depois.
    """
    aplicados, contas = 0, {}
    for ev in webhook.interpretar(payload):
        if ev['tipo'] in ('mensagem', 'status'):
            pid = ev['phone_number_id']
            if pid not in contas:
                contas[pid] = portas.fetch_one(
                    'SELECT id FROM wa_contas WHERE phone_number_id = %s', (pid,))
            if not contas[pid]:
                continue                    # número que não é nosso (ou já removido)
            conta_id = contas[pid]['id']
            if ev['tipo'] == 'mensagem':
                aplicados += _receber_mensagem(conta_id, ev)
            else:
                aplicados += _aplicar_status(ev)
        else:
            aplicados += _atualizar_modelo(ev)
    for linha in contas.values():
        if linha:
            portas.execute('UPDATE wa_contas SET webhook_visto_em = NOW() WHERE id = %s',
                           (linha['id'],))
    return aplicados


def _receber_mensagem(conta_id, ev):
    if not ev.get('wamid') or not (ev.get('wa_id') or ev.get('bsuid')):
        return 0
    with portas.get_cursor() as cur:
        contato_id = _contato(cur, conta_id, wa_id=ev.get('wa_id'), bsuid=ev.get('bsuid'),
                              nome_perfil=ev.get('nome'), username=ev.get('username'))
        extra = {'anuncio': ev['anuncio']} if ev.get('anuncio') else {}
        cur.execute(
            """INSERT INTO wa_mensagens (conta_id, contato_id, direcao, wamid, tipo, corpo,
                                         midia_id, midia_mime, responde_a, status, extra,
                                         criado_em)
               VALUES (%s, %s, 'entrada', %s, %s, %s, %s, %s, %s, 'recebida', %s,
                       COALESCE(to_timestamp(%s), NOW()))
               ON CONFLICT (wamid) DO NOTHING RETURNING id""",
            (conta_id, contato_id, ev['wamid'], ev['tipo_msg'], ev.get('corpo'),
             ev.get('midia_id'), ev.get('midia_mime'), ev.get('responde_a'),
             json.dumps(extra, ensure_ascii=False), ev.get('momento')))
        if not cur.fetchone():
            return 0                        # repetição da Meta
        cur.execute(
            """UPDATE wa_contatos SET
                   ultima_entrada_em = GREATEST(COALESCE(ultima_entrada_em, '-infinity'),
                                                COALESCE(to_timestamp(%s), NOW())),
                   ultima_msg_em = NOW(), ultima_msg_previa = %s,
                   ultima_msg_direcao = 'entrada', nao_lidas = nao_lidas + 1
               WHERE id = %s""",
            (ev.get('momento'), (ev.get('corpo') or '')[:160], contato_id))
        if ev['tipo_msg'] in ('text', 'button', 'interactive') and webhook.pede_saida(
                ev.get('corpo')):
            cur.execute(
                """UPDATE wa_contatos SET optout_em = COALESCE(optout_em, NOW()),
                                          optout_motivo = COALESCE(optout_motivo, %s)
                   WHERE id = %s""", (f'respondeu "{(ev.get("corpo") or "")[:40]}"', contato_id))
        elif ev['tipo_msg'] != 'reaction':
            from modules.wa import ia
            ia.marcar_pendente(cur, conta_id, contato_id)   # a IA responde depois, fora daqui
    return 1


def _aplicar_status(ev):
    novo = _STATUS.get(ev.get('status'))
    if not novo or not ev.get('wamid'):
        return 0
    return portas.execute(
        """UPDATE wa_mensagens SET
               status = CASE
                   WHEN %(novo)s = 'falhou' AND status IN ('enviando', 'enviada') THEN 'falhou'
                   WHEN %(novo)s <> 'falhou' AND %(ordem)s >
                        (CASE status WHEN 'enviando' THEN 0 WHEN 'enviada' THEN 1
                                     WHEN 'entregue' THEN 2 WHEN 'lida' THEN 3 ELSE 9 END)
                       THEN %(novo)s
                   ELSE status END,
               entregue_em = CASE WHEN %(novo)s IN ('entregue', 'lida')
                                  THEN COALESCE(entregue_em, to_timestamp(%(momento)s), NOW())
                                  ELSE entregue_em END,
               lida_em = CASE WHEN %(novo)s = 'lida'
                              THEN COALESCE(lida_em, to_timestamp(%(momento)s), NOW())
                              ELSE lida_em END,
               categoria  = COALESCE(%(categoria)s, categoria),
               cobravel   = COALESCE(%(cobravel)s, cobravel),
               tipo_preco = COALESCE(%(tipo_preco)s, tipo_preco),
               erro_codigo = COALESCE(%(erro_codigo)s, erro_codigo),
               erro_texto  = COALESCE(%(erro_texto)s, erro_texto)
           WHERE wamid = %(wamid)s AND direcao = 'saida'""",
        {'novo': novo, 'ordem': _ORDEM.get(novo, 0), 'momento': ev.get('momento'),
         'categoria': ev.get('categoria'), 'cobravel': ev.get('cobravel'),
         'tipo_preco': ev.get('tipo_preco'), 'erro_codigo': ev.get('erro_codigo'),
         'erro_texto': (ev.get('erro_texto') or None) and ev['erro_texto'][:500],
         'wamid': ev['wamid']})


_EVENTO_VIRA = {'REINSTATED': 'APPROVED', 'UNARCHIVED': 'APPROVED'}


def _atualizar_modelo(ev):
    if not ev.get('nome'):
        return 0
    if ev['tipo'] == 'modelo_categoria':
        if not ev.get('categoria'):
            return 0
        return portas.execute(
            """UPDATE wa_templates t SET categoria = %s, sincronizado_em = NOW()
               FROM wa_contas k WHERE k.id = t.conta_id AND k.waba_id = %s
                 AND t.nome = %s AND t.idioma = COALESCE(%s, t.idioma)""",
            (ev['categoria'], ev['waba_id'], ev['nome'], ev.get('idioma')))
    status = _EVENTO_VIRA.get(ev['evento'], ev['evento'])
    if not status:
        return 0
    return portas.execute(
        """UPDATE wa_templates t SET status = %s, motivo = %s,
                  categoria = COALESCE(%s, t.categoria), sincronizado_em = NOW()
           FROM wa_contas k WHERE k.id = t.conta_id AND k.waba_id = %s
             AND t.nome = %s AND t.idioma = COALESCE(%s, t.idioma)""",
        (status, None if status == 'APPROVED' else ev.get('motivo'), ev.get('categoria'),
         ev['waba_id'], ev['nome'], ev.get('idioma')))


# ── Modelos ──────────────────────────────────────────────────────────────────

def listar_templates(conta_id):
    return [_json(r) for r in portas.fetch_all(
        """SELECT id, meta_id, nome, idioma, categoria, status, motivo, componentes,
                  sincronizado_em
           FROM wa_templates WHERE conta_id = %s AND status <> 'DELETED'
           ORDER BY (status = 'APPROVED') DESC, nome""", (conta_id,))]


def _gravar_template(cur, conta_id, t):
    cur.execute(
        """INSERT INTO wa_templates (conta_id, meta_id, nome, idioma, categoria, status,
                                     motivo, componentes)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (conta_id, nome, idioma) DO UPDATE SET
               meta_id = EXCLUDED.meta_id, categoria = EXCLUDED.categoria,
               status = EXCLUDED.status, motivo = EXCLUDED.motivo,
               componentes = EXCLUDED.componentes, sincronizado_em = NOW()
           RETURNING id""",
        (conta_id, str(t.get('id') or '') or None, t['name'], t['language'],
         t.get('category'), t.get('status') or 'PENDING',
         None if (t.get('rejected_reason') or 'NONE') == 'NONE' else t['rejected_reason'],
         json.dumps(t.get('components') or [], ensure_ascii=False)))
    return cur.fetchone()['id']


def sincronizar_templates(conta_id):
    """Relê os modelos da Meta. O que sumiu de lá fica marcado, não apagado."""
    conta = _conta_com_token(conta_id)
    try:
        lista = cloud.listar_templates(conta['token'], conta['waba_id'])
    except cloud.ErroWhatsApp as e:
        raise ErroDeUso(f'A Meta não devolveu os modelos: {e}') from None
    with portas.get_cursor() as cur:
        vivos = [_gravar_template(cur, conta_id, t) for t in lista
                 if t.get('name') and t.get('language')]
        cur.execute(
            """UPDATE wa_templates SET status = 'DELETED', sincronizado_em = NOW()
               WHERE conta_id = %s AND NOT (id = ANY(%s::uuid[]))""",
            (conta_id, [str(v) for v in vivos]))
    return len(vivos)


def criar_template(conta_id, dados):
    """Confere, manda para a análise da Meta e guarda como pendente."""
    try:
        pedido = cloud.montar_novo_template(
            nome=dados.get('nome'), categoria=dados.get('categoria'),
            idioma=dados.get('idioma') or 'pt_BR', corpo=dados.get('corpo'),
            exemplos_corpo=dados.get('exemplos_corpo'), cabecalho=dados.get('cabecalho'),
            exemplo_cabecalho=dados.get('exemplo_cabecalho'), rodape=dados.get('rodape'),
            botoes=dados.get('botoes'))
    except ValueError as e:
        raise ErroDeUso(str(e)) from None
    conta = _conta_com_token(conta_id)
    try:
        resposta = cloud.criar_template(conta['token'], conta['waba_id'], pedido)
    except cloud.ErroWhatsApp as e:
        raise ErroDeUso(f'A Meta recusou o modelo: {e}') from None
    with portas.get_cursor() as cur:
        _gravar_template(cur, conta_id, {
            'id': resposta.get('id'), 'name': pedido['name'], 'language': pedido['language'],
            # A Meta pode trocar a categoria na análise; vale a que ela devolver.
            'category': resposta.get('category') or pedido['category'],
            'status': resposta.get('status') or 'PENDING', 'components': pedido['components']})
    return {'status': resposta.get('status') or 'PENDING',
            'categoria': resposta.get('category') or pedido['category']}


# ── Custo ────────────────────────────────────────────────────────────────────

def custos(conta_id, dias=30):
    """Mensagens saídas e o que a Meta marcou como cobrado, por categoria."""
    conta = portas.fetch_one('SELECT margem_pct FROM wa_contas WHERE id = %s', (conta_id,))
    linhas = portas.fetch_all(
        """SELECT COALESCE(categoria, 'sem categoria') AS categoria,
                  COUNT(*) AS enviadas,
                  COUNT(*) FILTER (WHERE status IN ('entregue', 'lida')) AS entregues,
                  COUNT(*) FILTER (WHERE cobravel) AS cobradas
           FROM wa_mensagens
           WHERE conta_id = %s AND direcao = 'saida' AND status <> 'falhou'
             AND criado_em > NOW() - make_interval(days => %s)
           GROUP BY 1 ORDER BY 1""", (conta_id, int(dias)))
    margem = Decimal(conta['margem_pct']) if conta else Decimal(0)
    centavo, saida, total = Decimal('0.01'), [], Decimal(0)
    for r in linhas:
        valor = precos.preco(r['categoria']) * r['cobradas']
        total += valor
        saida.append({**dict(r), 'custo_meta': float(valor.quantize(centavo))})
    return {'dias': int(dias), 'categorias': saida, 'custo_meta': float(total.quantize(centavo)),
            'margem_pct': float(margem),
            'com_margem': float((total * (1 + margem / 100)).quantize(centavo))}
