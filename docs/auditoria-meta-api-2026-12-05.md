# Auditoria de uso da API da Meta — 05/12/2026

Objetivo: não perder o app novo (rodando na conta pessoal de outra pessoa) pelo
mesmo motivo do bloqueio anterior (Platform Terms 7.e.i.2 — "prejudicando a
Plataforma", consultas longas e pesadas).

Só leitura e diagnóstico. Nenhum código foi alterado.

## 1. O que a Meta diz (fontes oficiais lidas hoje)

| Regra | Fonte |
|---|---|
| 7.e.i.2: a Meta age se o app "esteja prejudicando a Plataforma", a critério dela, com ou sem aviso | [Platform Terms](https://developers.facebook.com/terms) |
| 7.e.i.3: a Meta age se "você criou ou manteve Apps para burlar" restrições aplicadas a "seus outros Apps ou conta" | [Platform Terms](https://developers.facebook.com/terms) |
| Política 1.1: desenvolver e gerenciar o app "usando uma conta autêntica" | [Developer Policies](https://developers.facebook.com/devpolicy/) |
| Limite por conta de anúncio (1 h), tier Limited: ads_insights = 600 + 400 × anúncios ativos; ads_management = 300 + 40 × anúncios ativos | [Rate limiting](https://developers.facebook.com/docs/marketing-api/overview/rate-limiting) |
| Tier Limited: score máx. 60, leitura = 1 ponto, escrita = 3; estourou, bloqueia 300 s | idem |
| Bateu o limite: parar. Continuar chamando aumenta a contagem e alonga a recuperação. Usar `estimated_time_to_regain_access` | idem + [Graph rate limiting](https://developers.facebook.com/docs/graph-api/overview/rate-limiting) |
| Insights: quebrar consultas grandes por período; evitar nível conta com breakdown de alta cardinalidade e períodos "lifetime"; usar filtros; espalhar as chamadas | [Insights best practices](https://developers.facebook.com/docs/marketing-api/insights/best-practices) |
| Muito dado por chamada → erro 100 / subcode 1487534 | idem |
| Batch API: cada item do lote conta separadamente no limite | [Batch requests](https://developers.facebook.com/docs/graph-api/batch-requests) |
| Marketing API v22.0 expirou em 19/02/2026 (a Meta faz auto-upgrade) | [Versões](https://developers.facebook.com/documentation/ads-commerce/marketing-api/marketing-api-changelog/versions) |

## 2. O que os dados reais mostram (api_call_logs, 06/09 → 05/12)

- 2.140 chamadas em 90 dias. Nenhum erro de limite. Volume total baixo.
- **Uso máximo: 59%, sempre na conta da BANDOG** (`act_166548510400882`).
  Em 30/11, das 12:27 às 12:29, **29 chamadas de insights em ~96 s levaram o
  uso de 0% a 59%**. Em 22/09 foi igual (58%). Uma única abertura da dash
  consome mais da metade da cota da hora. Duas aberturas com o cache vazio na
  mesma hora passam de 100% e a conta é bloqueada.
- As páginas seguintes (`paging.next`) voltam como `/v25.0/`: a Meta já está
  atendendo as chamadas v22.0 em v25.

## 3. O que o código faz hoje

### Proteções que existem e funcionam
- `modules/meta_client.py`: toda leitura de insights passa por um ponto só,
  com intervalo mínimo, leitura dos headers de uso e backoff.
- `modules/meta_cache.py`: cache de 10 min (período com hoje) / 6 h (fechado).
- Rate limit de 30 req/min por (slug, IP) nas dashs públicas.
- `api_call_logs` registra cada chamada com o % de uso.

### Problemas, por gravidade

**A. A dash pública da BANDOG é pesada demais** — risco real e medido.
- `modules/dash.py:353-356` (série diária) e `modules/cruzamento.py:283-286`
  usam `level='ad'` + `time_increment=1`: uma linha por **anúncio × dia**.
  Para mostrar total por dia, isso é dezenas de vezes mais dado que o
  necessário.
- Cada abertura busca período atual + período anterior + por anúncio + alcance
  (`dash.py:1209-1242`), e `/comparativo` busca mês passado + mês atual de novo
  (`dash.py:1133-1136`).
- O cache é por processo (3 workers gunicorn = até 3 buscas completas) e some a
  cada deploy (vários por dia).
- Período com "hoje" (TTL 10 min) busca de novo **o período inteiro**, mesmo
  que só o dia de hoje mude.

**B. Quando bate o limite, o sistema insiste em vez de parar.**
- `meta_client.py:221-226`: em erro de limite tenta de novo após 15 s, 30 s e
  60 s. O bloqueio do tier Limited é de 300 s: as 3 tentativas caem dentro do
  bloqueio, que é exatamente o que a Meta pede para não fazer.
- `meta_client.py:151-159`: com uso ≥ 75% só acrescenta 2 s entre chamadas; a
  busca continua até o fim. Com ≥ 90% pausa 60 s, abaixo dos 300 s do bloqueio.
- Não lê `estimated_time_to_regain_access`.
- O estado (pausa/uso) é por processo: os 3 workers não sabem um do outro.

**C. Período longo não é fatiado por semana.**
- `meta_get_insights_rows` (`meta_client.py:253`) só fatia acima de **90 dias**.
  Um mês, ou 3 meses, vai numa consulta só (com várias páginas).
- Não fatiam nem têm teto de período: Turbinada com período personalizado
  (`meta_api.py:300-313`, usa `meta_get_paginated`), Anúncios
  (`modules/anuncios.py:157,175`), `debug-actions` (`dash.py:1341-1344`).
  Nenhum deles tem cache.

**D. Turbinada carrega tudo de uma vez.**
- O front manda todos os períodos numa requisição só
  (`templates/turbinada.html:1094`) e só desenha quando todos voltam.
- A ordem padrão é do mais longo para o mais curto: 7d, 3d, ontem, hoje
  (`turbinada.html:714`, `meta_api.py:232-237`).
- No backend as chamadas são **sequenciais** (não paralelas), então não é
  rajada. O problema é de experiência e de custo repetido: sem cache, cada
  troca de aba, drill-down, checkbox ou "só ativas" busca todos os períodos de
  novo.

**E. `?refresh=1` público apaga o cache.**
- Lançamento (`lancamento_dash.py:1324,1467,1634,1733,1803`), Perpétuo
  (`perpetuo_dash.py:427`) e Faturamento (`hotmart_dash.py:599`). Quem tem o
  link força a busca completa de novo, até 30 vezes por minuto por IP.
- Lançamento usa TTL fixo de 10 min mesmo para dias fechados
  (`lancamento_dash.py:35`) e busca o lançamento inteiro em nível anúncio ×
  dia (`lancamento_dash.py:221-226`).

**F. Menores.**
- `modules/instagram_check.py:69,83,151` chama a Graph direto, sem o throttle
  nem o backoff do client.
- `GRAPH_API_VERSION = 'v22.0'` (`meta_client.py:35`) expirou para a Marketing
  API; a Meta já serve v25. Trocar para v25.0 não muda o comportamento atual.

## 4. Risco que o código não resolve

O app novo roda na conta pessoal de outra pessoa depois que a conta de
desenvolvedor do dono foi desativada. Pelas cláusulas 7.e.i.3 (app criado para
burlar restrição de outra conta) e 1.1 (conta autêntica), a Meta pode tratar
isso como contorno do bloqueio e desativar também essa conta, mesmo com tráfego
limpo. As correções abaixo reduzem o risco de 7.e.i.2; não eliminam este.
Caminho oficial: apelação em developers.facebook.com/appeal (resposta só pelo
e-mail de contato do app).

## 5. Correções propostas

1. **Freio de verdade (meta_client).** Parar ao bater o limite e respeitar
   `estimated_time_to_regain_access`; pausa compartilhada entre os workers;
   acima de ~60% de uso na conta, não começar busca nova e servir o último
   snapshot; tirar `?refresh=1` das rotas públicas; instagram_check pelo
   client; versão v25.0.
2. **Dash mais leve.** Série diária em nível de conta (uma linha por dia, a
   validar contra os números atuais antes de trocar); fatiar por semana com
   cache **persistente no banco** das semanas fechadas, para que só a semana
   atual vá à Meta; teto de período nas telas públicas e na Turbinada.
3. **Turbinada progressiva.** Hoje → ontem → 3d → 7d → personalizados, uma
   coluna por vez, desenhando a cada uma; estrutura (nomes, orçamento) buscada
   uma vez só; cache por período.
