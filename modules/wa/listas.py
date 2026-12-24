"""
Listas de pessoas para disparo: o cliente sobe um arquivo (ou cola) e a tela
mostra, antes de qualquer envio, quem entra e quem fica de fora.

Uma lista só serve para números do Brasil e de outros países ao mesmo tempo:
cada telefone é lido por `core.ler_telefone`, que reconhece o país. A subida
nunca para por causa de uma linha ruim; a linha ruim é contada e mostrada com
o motivo.

A lista é uma cópia conferida. O disparo copia as pessoas para a própria fila
na hora em que é montado, então apagar a lista depois não mexe em disparo.
"""

import csv
import io
import json
import re
import zipfile
from xml.etree import ElementTree

from modules.wa import core, portas

BYTES_MAX = 5 * 1024 * 1024
LINHAS_MAX = 60000
PESSOAS_MAX = 20000             # o mesmo teto de um disparo
AMOSTRA_INVALIDOS = 60
_XLSX_ABERTO_MAX = 60 * 1024 * 1024

_E_NOME = re.compile(r'nome|name|cliente|contato|lead', re.I)
_E_SOBRENOME = re.compile(r'sobrenome|last', re.I)
_E_TELEFONE = re.compile(r'whats|telefone|celular|fone|phone|mobile|n[uú]mero|numero|tel\b', re.I)
_E_DDI = re.compile(r'ddi|c[oó]d.*pa[ií]s|country.?code|dial', re.I)


# ── Do arquivo para linhas ───────────────────────────────────────────────────

def linhas_do_arquivo(nome, dados):
    nome = (nome or '').lower()
    if not dados:
        raise core.ErroDeUso('O arquivo está vazio.')
    if len(dados) > BYTES_MAX:
        raise core.ErroDeUso('Arquivo grande demais (máximo de 5 MB). Divida em dois.')
    if nome.endswith('.xlsx') or dados[:4] == b'PK\x03\x04':
        return _linhas_xlsx(dados)
    if nome.endswith('.xls') or dados[:4] == b'\xd0\xcf\x11\xe0':
        raise core.ErroDeUso('Planilha no formato antigo (.xls). Salve como .xlsx ou .csv e suba de novo.')
    for codificacao in ('utf-8-sig', 'utf-16', 'cp1252'):
        try:
            texto = dados.decode(codificacao)
            break
        except UnicodeError:
            continue
    else:
        texto = dados.decode('latin-1')
    return linhas_do_texto(texto)


def linhas_do_texto(texto):
    """Texto colado ou CSV. O separador é o que mais aparece nas primeiras linhas."""
    texto = (texto or '').replace('\x00', '').strip()
    if not texto:
        raise core.ErroDeUso('A lista está vazia.')
    amostra = [l for l in texto.splitlines()[:30] if l.strip()]
    separador = max((';', '\t', ',', '|'), key=lambda s: sum(s in l for l in amostra))
    if not any(separador in l for l in amostra):
        return [[l.strip()] for l in texto.splitlines() if l.strip()][:LINHAS_MAX + 1]
    leitor = csv.reader(io.StringIO(texto), delimiter=separador)
    linhas = []
    try:
        for linha in leitor:
            if any(c.strip() for c in linha):
                linhas.append([c.strip() for c in linha])
            if len(linhas) > LINHAS_MAX:
                break
    except csv.Error:
        raise core.ErroDeUso('Não consegui ler o arquivo. Salve como CSV e suba de novo.') from None
    return linhas


def _coluna(ref):
    """'BC12' → 54 (índice da coluna, a partir de 0)."""
    n = 0
    for ch in ref:
        if not ch.isalpha():
            break
        n = n * 26 + (ord(ch.upper()) - 64)
    return n - 1


def _linhas_xlsx(dados):
    """Primeira aba de um .xlsx, só com a biblioteca padrão (é um zip de XML)."""
    try:
        with zipfile.ZipFile(io.BytesIO(dados)) as z:
            if sum(i.file_size for i in z.infolist()) > _XLSX_ABERTO_MAX:
                raise core.ErroDeUso('Planilha grande demais. Deixe só as colunas de nome e telefone.')
            nomes = z.namelist()
            abas = sorted((n for n in nomes if re.fullmatch(r'xl/worksheets/sheet\d+\.xml', n)),
                          key=lambda n: int(re.search(r'\d+', n.rsplit('/', 1)[1]).group()))
            if not abas:
                raise core.ErroDeUso('Não achei nenhuma aba nessa planilha.')
            textos = []
            if 'xl/sharedStrings.xml' in nomes:
                for si in ElementTree.fromstring(z.read('xl/sharedStrings.xml')):
                    textos.append(''.join(t.text or '' for t in si.iter() if t.tag.endswith('}t')))
            raiz = ElementTree.fromstring(z.read(abas[0]))
    except (zipfile.BadZipFile, ElementTree.ParseError, KeyError):
        raise core.ErroDeUso('Não consegui abrir a planilha. Salve como .xlsx ou .csv e suba de novo.') from None
    linhas = []
    for row in raiz.iter():
        if not row.tag.endswith('}row'):
            continue
        celulas = {}
        for c in row:
            if not c.tag.endswith('}c'):
                continue
            tipo, valor = c.get('t'), ''
            if tipo == 'inlineStr':
                valor = ''.join(t.text or '' for t in c.iter() if t.tag.endswith('}t'))
            else:
                v = next((x for x in c if x.tag.endswith('}v')), None)
                valor = (v.text or '') if v is not None else ''
                if tipo == 's' and valor.isdigit() and int(valor) < len(textos):
                    valor = textos[int(valor)]
            celulas[_coluna(c.get('r') or '')] = valor.strip()
        if any(celulas.values()):
            largura = max(celulas) + 1
            linhas.append([celulas.get(i, '') for i in range(largura)])
        if len(linhas) > LINHAS_MAX:
            break
    return linhas


# ── Das linhas para pessoas ──────────────────────────────────────────────────

def _vale(celula, ddi=None):
    try:
        core.ler_telefone(celula, ddi)
        return True
    except core.ErroDeUso:
        return False


def _colunas(linhas):
    """Onde estão telefone, nome e DDI, e se a primeira linha é cabeçalho."""
    largura = max(len(l) for l in linhas)
    cabeca = [c.strip() for c in linhas[0]] + [''] * (largura - len(linhas[0]))
    corpo = linhas[:200]        # a linha de título, se houver, não muda a conta

    def acertos(i):
        return sum(1 for l in corpo if i < len(l) and l[i] and _vale(l[i]))

    por_coluna = [acertos(i) for i in range(largura)]
    # Empate vai para a coluna cujo título fala de telefone.
    telefone = max(range(largura), key=lambda i: (por_coluna[i], bool(_E_TELEFONE.search(cabeca[i])), -i))
    tem_cabeca = len(linhas) > 1 and not _vale(cabeca[telefone]) and not any(ch.isdigit() for ch in cabeca[telefone][:3])
    ddi = next((i for i in range(largura) if tem_cabeca and i != telefone and _E_DDI.search(cabeca[i])), None)
    nome = None
    if tem_cabeca:
        nome = next((i for i in range(largura) if i not in (telefone, ddi) and _E_NOME.search(cabeca[i])
                     and not _E_SOBRENOME.search(cabeca[i])), None)
    if nome is None:        # sem título: a coluna que mais parece nome de gente
        def parece_nome(i):
            return sum(1 for l in corpo if i < len(l) and l[i] and '@' not in l[i]
                       and sum(ch.isalpha() for ch in l[i]) > sum(ch.isdigit() for ch in l[i]))
        candidatas = [i for i in range(largura) if i not in (telefone, ddi)]
        melhor = max(candidatas, key=lambda i: (parece_nome(i), -i), default=None)
        nome = melhor if melhor is not None and parece_nome(melhor) > len(corpo) / 3 else None
    return telefone, nome, ddi, tem_cabeca


def analisar(linhas):
    """Confere a lista inteira. Não levanta por linha ruim: conta e guarda o motivo."""
    linhas = [l for l in (linhas or []) if any(c for c in l)]
    if not linhas:
        raise core.ErroDeUso('A lista está vazia.')
    if len(linhas) > LINHAS_MAX:
        raise core.ErroDeUso(f'Lista grande demais (máximo de {LINHAS_MAX} linhas). Divida em duas.')
    col_tel, col_nome, col_ddi, tem_cabeca = _colunas(linhas)
    pessoas, vistos, invalidos, paises = [], set(), [], {}
    repetidos = corrigidos = sem_nome = total_invalidos = 0
    for n, linha in enumerate(linhas[1:] if tem_cabeca else linhas, start=2 if tem_cabeca else 1):
        bruto = linha[col_tel] if col_tel < len(linha) else ''
        nome = (linha[col_nome] if col_nome is not None and col_nome < len(linha) else '').strip()[:120]
        ddi = linha[col_ddi] if col_ddi is not None and col_ddi < len(linha) else None
        try:
            digitos, pais, corrigido = core.ler_telefone(bruto, ddi)
        except core.ErroDeUso as e:
            total_invalidos += 1
            if len(invalidos) < AMOSTRA_INVALIDOS:
                invalidos.append({'linha': n, 'telefone': str(bruto)[:40], 'nome': nome[:60], 'motivo': str(e)})
            continue
        chave = core.chave_telefone(digitos)
        if chave in vistos:
            repetidos += 1
            continue
        vistos.add(chave)
        corrigidos += bool(corrigido)
        sem_nome += not nome
        paises[pais or '??'] = paises.get(pais or '??', 0) + 1
        pessoas.append((chave, digitos, nome or None, pais))
    if not pessoas:
        raise core.ErroDeUso('Não achei nenhum telefone válido nessa lista. Confira se há uma coluna de telefone com DDD.')
    if len(pessoas) > PESSOAS_MAX:
        raise core.ErroDeUso(f'A lista tem {len(pessoas)} telefones válidos; o máximo por lista é {PESSOAS_MAX}. Divida em duas.')
    brasil = paises.get('BR', 0)
    return {
        'pessoas': pessoas,
        'linhas': len(linhas) - (1 if tem_cabeca else 0),
        'validos': len(pessoas), 'brasil': brasil, 'fora': len(pessoas) - brasil,
        'invalidos': total_invalidos, 'repetidos': repetidos, 'corrigidos': corrigidos,
        'sem_nome': sem_nome, 'invalidos_amostra': invalidos,
        'paises': sorted(({'pais': p, 'nome': core.nome_do_pais(None if p == '??' else p), 'n': q}
                          for p, q in paises.items()), key=lambda x: -x['n']),
    }


# ── Banco ────────────────────────────────────────────────────────────────────

def criar(org_id, *, nome, linhas, arquivo=None, autor_id=None):
    """Confere e guarda. Devolve o id da lista."""
    a = analisar(linhas)
    nome = (nome or '').strip()[:80] or re.sub(r'\.[A-Za-z0-9]+$', '', (arquivo or '').strip())[:80] or 'Lista sem nome'
    with portas.get_cursor() as cur:
        cur.execute(
            """INSERT INTO wa_listas (org_id, nome, arquivo, linhas, validos, brasil, fora, invalidos,
                                      repetidos, corrigidos, sem_nome, paises, invalidos_amostra, criado_por)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
            (str(org_id), nome, (arquivo or '')[:160] or None, a['linhas'], a['validos'], a['brasil'],
             a['fora'], a['invalidos'], a['repetidos'], a['corrigidos'], a['sem_nome'],
             json.dumps(a['paises'], ensure_ascii=False),
             json.dumps(a['invalidos_amostra'], ensure_ascii=False), autor_id))
        lista_id = cur.fetchone()['id']
        for i in range(0, len(a['pessoas']), 1000):          # mil por comando, não um por pessoa
            lote = a['pessoas'][i:i + 1000]
            cur.execute(
                'INSERT INTO wa_lista_pessoas (lista_id, chave, wa_id, nome, pais) VALUES '
                + ','.join(['(%s, %s, %s, %s, %s)'] * len(lote)),
                [v for p in lote for v in (str(lista_id), *p)])
    return str(lista_id)


_CAMPOS = """l.id, l.nome, l.arquivo, l.linhas, l.validos, l.brasil, l.fora, l.invalidos, l.repetidos,
             l.corrigidos, l.sem_nome, l.paises, l.criado_em"""
# Quem pediu para não receber promoção neste número fica fora do disparo de marketing.
_SAIRAM = """(SELECT COUNT(*) FROM wa_lista_pessoas p
              JOIN wa_contatos c ON c.conta_id = %s AND c.chave = p.chave
              WHERE p.lista_id = l.id AND c.optout_em IS NOT NULL)"""


def _para_tela(row):
    d = core._json(row)
    d['sairam'] = int(d.get('sairam') or 0)
    d['aptos'] = d['validos'] - d['sairam']
    return d


def listar(org_id, conta_id=None):
    if conta_id:
        linhas = portas.fetch_all(
            f'SELECT {_CAMPOS}, {_SAIRAM} AS sairam FROM wa_listas l WHERE l.org_id = %s ORDER BY l.criado_em DESC',
            (conta_id, str(org_id)))
    else:
        linhas = portas.fetch_all(
            f'SELECT {_CAMPOS}, 0 AS sairam FROM wa_listas l WHERE l.org_id = %s ORDER BY l.criado_em DESC',
            (str(org_id),))
    return [_para_tela(l) for l in linhas or []]


def obter(lista_id, conta_id=None):
    if conta_id:
        row = portas.fetch_one(
            f'SELECT {_CAMPOS}, l.invalidos_amostra, {_SAIRAM} AS sairam FROM wa_listas l WHERE l.id = %s',
            (conta_id, str(lista_id)))
    else:
        row = portas.fetch_one(
            f'SELECT {_CAMPOS}, l.invalidos_amostra, 0 AS sairam FROM wa_listas l WHERE l.id = %s', (str(lista_id),))
    if not row:
        raise core.ErroDeUso('Lista não encontrada.')
    d = _para_tela(row)
    d['amostra'] = [core._json(p) for p in portas.fetch_all(
        'SELECT wa_id, nome, pais FROM wa_lista_pessoas WHERE lista_id = %s ORDER BY (pais = %s), chave LIMIT 12',
        (str(lista_id), 'BR')) or []]
    return d


def destinatarios(lista_id):
    """No formato que `disparo.criar` recebe. O '+' garante a leitura pelo DDI guardado."""
    return [{'telefone': '+' + p['wa_id'], 'nome': p['nome'] or ''} for p in portas.fetch_all(
        'SELECT wa_id, nome FROM wa_lista_pessoas WHERE lista_id = %s ORDER BY chave', (str(lista_id),)) or []]


def remover(lista_id):
    portas.execute('DELETE FROM wa_listas WHERE id = %s', (str(lista_id),))
