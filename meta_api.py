"""
MetaUploader — Classe utilitária para upload seguro de anúncios na Meta API.

Features:
  - Delay inteligente (1.5-3s) entre uploads
  - Rate limit monitor via header x-business-use-case-usage
  - Retry automático (até 3x) com backoff
  - Status PAUSED por padrão em todos os Ads criados
  - Asset Customization Rules para Feed vs Stories
"""

import time
import json
import random
import os
import tempfile
import requests
import re
import shutil
import logging
from facebook_business.api import FacebookAdsApi
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.adimage import AdImage
from facebook_business.adobjects.advideo import AdVideo
from facebook_business.adobjects.adcreative import AdCreative
from facebook_business.adobjects.ad import Ad
from facebook_business.adobjects.adset import AdSet
from facebook_business.adobjects.campaign import Campaign
from facebook_business.adobjects.user import User
from facebook_business.adobjects.adspixel import AdsPixel
from modules.meta_client import GRAPH_BASE, apply_meta_tax


# ── Geo Compliance ────────────────────────────────────────────────────────────
class GeoComplianceError(Exception):
    """Erro de conformidade geográfica da Meta (ex: Taiwan, Índia).
    Indica que o Ad Set precisa de informações de anunciante verificado
    para veicular anúncios naquele país.
    """
    def __init__(self, country_code, country_name, original_message=''):
        self.country_code = country_code
        self.country_name = country_name
        self.original_message = original_message
        super().__init__(
            f"Conformidade geográfica requerida para {country_name} ({country_code}): {original_message}"
        )

# Mapeamento de error_subcode → (código ISO, nome do país)
# Adicione novos países aqui quando necessário.
GEO_COMPLIANCE_SUBCODES = {
    3858495: ('TW', 'Taiwan'),
    # 3858496: ('IN', 'Índia'),  # exemplo — adicionar quando identificado
}

# Strings presentes no error_user_msg que indicam qual país está em questão
GEO_COMPLIANCE_MSG_PATTERNS = [
    ('taiwan',    'TW', 'Taiwan'),
    ('india',     'IN', 'Índia'),
    ('índia',     'IN', 'Índia'),
    ('japão',     'JP', 'Japão'),
    ('japan',     'JP', 'Japão'),
    ('coreia',    'KR', 'Coreia do Sul'),
    ('korea',     'KR', 'Coreia do Sul'),
    ('singapura', 'SG', 'Singapura'),
    ('singapore', 'SG', 'Singapura'),
]

def _parse_start_time(start_time_str):
    """Converte 'YYYY-MM-DDTHH:MM' (BRT, UTC-3) para ISO 8601 com offset.

    Retorna formato canônico aceito pela Meta API: '2026-04-29T00:01:00-0300'.
    Retorna None se o input for inválido (caller deve tratar).
    """
    from datetime import datetime, timezone, timedelta
    try:
        brt = timezone(timedelta(hours=-3))
        dt = datetime.strptime(start_time_str[:16], '%Y-%m-%dT%H:%M').replace(tzinfo=brt)
        return dt.strftime('%Y-%m-%dT%H:%M:%S%z')
    except Exception:
        return None


def _detect_geo_compliance_error(err_str, error_data=None):
    """
    Analisa string de erro e retorna (country_code, country_name) se for
    um erro de conformidade geográfica, ou (None, None) se não for.
    """
    # 1. Verifica subcode específico
    if error_data:
        subcode = error_data.get('error_subcode') or error_data.get('code')
        if subcode in GEO_COMPLIANCE_SUBCODES:
            return GEO_COMPLIANCE_SUBCODES[subcode]

    # 2. Verifica blame_field_specs
    blame = []
    if error_data:
        blame = [b for spec in (error_data.get('error_data', {}) or {}).get('blame_field_specs', []) for b in spec]
    if 'compliance_section' in blame or 'compliance_section' in err_str.lower():
        # Tenta identificar o país pelo texto da mensagem
        err_lower = err_str.lower()
        for keyword, code, name in GEO_COMPLIANCE_MSG_PATTERNS:
            if keyword in err_lower:
                return code, name
        return 'XX', 'País desconhecido'

    # 3. Busca por subcode no texto
    import re as _re
    m = _re.search(r'"error_subcode"\s*:\s*(\d+)', err_str)
    if m:
        subcode = int(m.group(1))
        if subcode in GEO_COMPLIANCE_SUBCODES:
            return GEO_COMPLIANCE_SUBCODES[subcode]

    return None, None


def list_drive_folder(folder_url):
    """
    Tenta listar arquivos de uma pasta pública do Google Drive sem usar API Key.
    Retorna uma lista de dicionários {'id': ..., 'name': ...}
    """
    try:
        # Extrair Folder ID
        folder_id = None
        if '/folders/' in folder_url:
            folder_id = folder_url.split('/folders/')[1].split('?')[0].split('/')[0]
        elif 'id=' in folder_url:
            folder_id = folder_url.split('id=')[1].split('&')[0]
        
        # O servidor só busca no Drive, numa URL montada aqui a partir do ID.
        # Antes buscava a URL do usuário como veio: dava para apontar para
        # http://127.0.0.1/... ou rede interna (SSRF), e sem timeout.
        if not folder_id or not re.fullmatch(r'[A-Za-z0-9_-]{10,100}', folder_id):
            return {'error': 'ID da pasta não encontrado na URL.'}
        url_segura = f'https://drive.google.com/drive/folders/{folder_id}'

        # URL para pegar o JSON da pasta (hack público)
        # Nota: Este método pode ser instável se o Google mudar a estrutura.
        resp = requests.get(url_segura, headers={'User-Agent': 'Mozilla/5.0'},
                            timeout=15).text
        
        # Regex para encontrar o JSON que contém os nomes e IDs dos arquivos
        # O Google Drive injeta os dados na variável 'AF_initDataCallback' ou similar
        pattern = r'\["(?P<id>[a-zA-Z0-9_-]{20,})",\["(?P<name>[^"]+)"'
        matches = re.finditer(pattern, resp)
        
        files = []
        seen_ids = set()
        for m in matches:
            v_id = m.group('id')
            v_name = m.group('name')
            if v_id not in seen_ids and '.' in v_name: # Filtra para buscar arquivos com extensão
                files.append({'id': v_id, 'name': v_name})
                seen_ids.add(v_id)
        
        return {'files': files}
    except Exception as e:
        logging.getLogger(__name__).warning(f'[drive] listagem falhou: {e}')
        return {'error': 'Não foi possível ler a pasta do Drive.'}


class MetaUploader:
    """Gerencia uploads para a Meta Ads API com rate limiting, retry e delay."""

    RATE_LIMIT_THRESHOLD = 80        # Pausa se uso >= 80%
    RATE_LIMIT_PAUSE_SECONDS = 300   # 5 minutos
    DELAY_MIN = 1.5
    DELAY_MAX = 3.0
    MAX_RETRIES = 3
    RETRY_BACKOFF = 5                # Segundos entre retries

    def __init__(self, account_id, access_token, app_id, app_secret):
        self.account_id = account_id
        self.access_token = access_token
        self.app_id = app_id
        self.app_secret = app_secret
        self.logs = []
        self._callback = None

        FacebookAdsApi.init(app_id, app_secret, access_token)
        self.account = AdAccount(account_id)

    # Escritas e leituras cruas passam pelo freio compartilhado (meta_guard):
    # conta em descanso → MetaRateLimited sem tocar na Meta; uso e erro de
    # limite de cada resposta ficam registrados para os outros workers.
    def _post(self, url, **kwargs):
        from modules.meta_client import meta_request
        return meta_request('POST', url, account=self.account_id, **kwargs)

    def _get(self, url, **kwargs):
        from modules.meta_client import meta_request
        return meta_request('GET', url, account=self.account_id, **kwargs)

    @staticmethod
    def _extract_conversions(actions):
        """Extrai compras e checkouts de actions sem duplicar.
        Prioridade: action_type específico > genérico (que é agregado)."""
        compras_specific = checkouts_specific = 0
        compras_generic = checkouts_generic = 0
        for action in (actions or []):
            a_type = action.get('action_type', '')
            val = int(action.get('value', 0))
            # Compras
            if a_type == 'offsite_conversion.fb_pixel_purchase':
                compras_specific += val
            elif a_type == 'purchase' and compras_specific == 0:
                compras_generic = val  # fallback, não soma
            # Checkouts
            if a_type == 'offsite_conversion.fb_pixel_initiate_checkout':
                checkouts_specific += val
            elif a_type == 'initiate_checkout' and checkouts_specific == 0:
                checkouts_generic = val
        return (compras_specific or compras_generic, checkouts_specific or checkouts_generic)

    # ======================== TURBINADA — MULTI-PERIOD INSIGHTS ========================

    # Campos de estrutura por nível da Turbinada (nome, status, verba, pai)
    TURBINADA_STRUCT_FIELDS = {
        'campaign': 'id,name,status,effective_status,daily_budget,lifetime_budget,objective',
        'adset': 'id,name,status,effective_status,daily_budget,lifetime_budget,campaign_id',
        'ad': 'id,name,status,effective_status,adset_id',
    }

    @staticmethod
    def _turbinada_item(level, entity_id, struct, fallback_name='?', parent_id=''):
        """Linha da Turbinada a partir da estrutura (sem os períodos)."""
        daily_raw = struct.get('daily_budget')
        lifetime_raw = struct.get('lifetime_budget')
        item = {
            'id': entity_id,
            'name': struct.get('name', fallback_name),
            'status': struct.get('effective_status', struct.get('status', '?')),
            'daily_budget': round(float(daily_raw) / 100, 2) if daily_raw else None,
            'lifetime_budget': round(float(lifetime_raw) / 100, 2) if lifetime_raw else None,
        }
        if level == 'campaign':
            item['objective'] = struct.get('objective', '')
        elif level == 'adset':
            item['campaign_id'] = struct.get('campaign_id', parent_id)
        elif level == 'ad':
            item['adset_id'] = struct.get('adset_id', parent_id)
        return item

    def get_turbinada_struct(self, level, ids):
        """Estrutura de até 50 IDs (carga progressiva: só os que faltam)."""
        from modules.meta_client import meta_get
        ids = [i for i in dict.fromkeys(ids or []) if i][:50]
        if not ids:
            return []
        resp = meta_get(f"{GRAPH_BASE}/", {
            'access_token': self.access_token,
            'ids': ','.join(ids),
            'fields': self.TURBINADA_STRUCT_FIELDS[level],
        }, timeout=60, account=self.account_id)
        out = []
        for item in (resp or {}).values():
            if isinstance(item, dict) and item.get('id'):
                out.append(self._turbinada_item(level, item['id'], item))
        return out

    def get_turbinada_data(self, level='campaign', parent_ids=None, parent_type=None, status_filter=None, periods=None,
                           insights_only=False):
        """
        Busca dados multi-período para a tela Turbinada.
        level: 'campaign', 'adset' ou 'ad'
        parent_ids: lista de IDs pai. None para campaigns.
        parent_type: 'campaign' ou 'adset' — indica o tipo dos parent_ids (útil quando level='ad' com campaign IDs).
        status_filter: 'ACTIVE' para trazer só ativas, None para ACTIVE+PAUSED.
        periods: dict {key: {'since': 'YYYY-MM-DD', 'until': 'YYYY-MM-DD'}} — períodos dinâmicos.
                 Se None, usa 4 períodos padrão (7d, 3d, ontem, hoje).
        """
        import json
        from datetime import date, timedelta, datetime, timezone
        try:
            from zoneinfo import ZoneInfo
        except ImportError:
            from backports.zoneinfo import ZoneInfo

        # Usar timezone de São Paulo para evitar que UTC adiante o dia
        br_tz = ZoneInfo('America/Sao_Paulo')
        today = datetime.now(br_tz).date()
        yesterday = today - timedelta(days=1)

        # Períodos: aceitar dinâmicos do frontend ou usar padrão
        # 'hoje' e 'ontem' são SEMPRE recalculados no servidor (timezone correto)
        # independente do que o frontend enviou — evita stale dates se página ficar aberta overnight
        if not periods:
            periods = {
                'p7d':   {'since': (today - timedelta(days=7)).isoformat(), 'until': yesterday.isoformat()},
                'p3d':   {'since': (today - timedelta(days=3)).isoformat(), 'until': yesterday.isoformat()},
                'ontem': {'since': yesterday.isoformat(), 'until': yesterday.isoformat()},
                'hoje':  {'since': today.isoformat(), 'until': today.isoformat()},
            }
        else:
            # Sempre sobrescreve hoje/ontem com datas corretas do servidor
            if 'hoje' in periods:
                periods['hoje'] = {'since': today.isoformat(), 'until': today.isoformat()}
            if 'ontem' in periods:
                periods['ontem'] = {'since': yesterday.isoformat(), 'until': yesterday.isoformat()}

        # Determinar quais statuses incluir
        if status_filter and status_filter.upper() == 'ACTIVE':
            status_values = ["ACTIVE"]
        else:
            status_values = ["ACTIVE", "PAUSED"]

        status_filter_json = json.dumps([{"field": "effective_status", "operator": "IN", "value": status_values}])

        # Mapear level para campos da API
        level_config = {
            'campaign': {
                'id_field': 'campaign_id',
                'name_field': 'campaign_name',
                'struct_endpoint': f'{self.account_id}/campaigns',
                'struct_fields': 'id,name,status,effective_status,daily_budget,lifetime_budget,objective',
                'filtering': status_filter_json,
            },
            'adset': {
                'id_field': 'adset_id',
                'name_field': 'adset_name',
                'struct_endpoint': f'{self.account_id}/adsets',
                'struct_fields': 'id,name,status,effective_status,daily_budget,lifetime_budget,campaign_id',
                'filtering': None,  # filtrado por parent_ids; status aplicado abaixo
            },
            'ad': {
                'id_field': 'ad_id',
                'name_field': 'ad_name',
                'struct_endpoint': f'{self.account_id}/ads',
                'struct_fields': 'id,name,status,effective_status,adset_id',
                'filtering': None,
            },
        }

        cfg = level_config[level]

        # ── PASSO 1: Buscar insights PRIMEIRO (já filtra por spend > 0) ──
        # Isso nos dá apenas os IDs com gasto real, evitando buscar estrutura de tudo
        insights_filter = [{"field": "spend", "operator": "GREATER_THAN", "value": "0"}]
        if parent_ids and level == 'adset':
            insights_filter.append({"field": "campaign.id", "operator": "IN", "value": parent_ids})
        elif parent_ids and level == 'ad':
            parent_field = "campaign.id" if parent_type == 'campaign' else "adset.id"
            insights_filter.append({"field": parent_field, "operator": "IN", "value": parent_ids})
        # Aplicar filtro de status: para campaigns filtra campaign.effective_status,
        # para adsets/ads filtra adset/ad.effective_status + campaign pai deve ser ACTIVE
        if level == 'campaign':
            insights_filter.append({"field": "campaign.effective_status", "operator": "IN", "value": status_values})
        elif level == 'adset':
            insights_filter.append({"field": "adset.effective_status", "operator": "IN", "value": status_values})
            insights_filter.append({"field": "campaign.effective_status", "operator": "IN", "value": ["ACTIVE"]})
        elif level == 'ad':
            insights_filter.append({"field": "ad.effective_status", "operator": "IN", "value": status_values})

        insights_by_id = {}  # {entity_id: {p7d: {...}, p3d: {...}, ...}}
        names_by_id = {}     # nome/pai vindos do próprio insights (carga progressiva)
        parent_field = {'adset': 'campaign_id', 'ad': 'adset_id'}.get(level)
        from modules.meta_client import meta_get_paginated, MetaRateLimited
        from modules.meta_cache import get_or_fetch

        for period_key, time_range in periods.items():
            url = f"{GRAPH_BASE}/{self.account_id}/insights"
            fields = f'{cfg["id_field"]},{cfg["name_field"]},spend,actions'
            if parent_field:
                fields += f',{parent_field}'
            params = {
                'access_token': self.access_token,
                'level': level,
                'fields': fields,
                'time_range': json.dumps(time_range, separators=(',', ':')),
                'filtering': json.dumps(insights_filter),
                'limit': 500,
            }

            try:
                def _buscar(u=url, p=params):
                    return meta_get_paginated(u, p, timeout=60, account=self.account_id)
                # Período encerrado: 3 min de cache — trocar de aba, marcar
                # "só ativas" e voltar não refaz a consulta. Período com hoje: sempre ao vivo.
                if str(time_range.get('until', '')) < today.isoformat():
                    chave = ('turbinada', self.account_id, level, params['fields'],
                             params['filtering'], params['time_range'])
                    data = get_or_fetch(chave, 180, _buscar)
                else:
                    data = _buscar()

                for ins in data:
                    entity_id = ins.get(cfg['id_field'])
                    if not entity_id:
                        continue
                    names_by_id.setdefault(entity_id, (ins.get(cfg['name_field']) or '?',
                                                       ins.get(parent_field, '') if parent_field else ''))
                    if entity_id not in insights_by_id:
                        insights_by_id[entity_id] = {}

                    spend = apply_meta_tax(ins.get('spend', 0))
                    compras, _ = self._extract_conversions(ins.get('actions', []))
                    cac = round(spend / compras, 2) if compras > 0 else None

                    insights_by_id[entity_id][period_key] = {
                        'spend': round(spend, 2),
                        'purchases': compras,
                        'cac': cac,
                    }

                print(f"   → {period_key}: {len(data)} linhas de insight")
            except MetaRateLimited:
                raise  # a tela mostra "Meta pediu pausa" em vez de tabela vazia
            except Exception as e:
                print(f"   ⚠️ {period_key} falhou: {e}")

        # IDs com gasto real em pelo menos um período
        ids_with_spend = list(insights_by_id.keys())
        print(f"📊 [turbinada] {len(ids_with_spend)} {level}s com gasto encontrados")

        # ── PASSO 2: Buscar estrutura APENAS dos IDs com gasto ──
        # GET /?ids=id1,id2&fields=... (50 por chamada). Na carga progressiva
        # (insights_only) pula: o front pede só a estrutura dos IDs que faltam.
        struct_map = {}
        if ids_with_spend and not insights_only:
            for i in range(0, len(ids_with_spend), 50):
                try:
                    for item in self.get_turbinada_struct(level, ids_with_spend[i:i + 50]):
                        struct_map[item['id']] = item
                except MetaRateLimited:
                    raise
                except Exception as e:
                    print(f"   ⚠️ Batch struct lookup falhou: {e}")
            print(f"📊 [turbinada] {len(struct_map)} {level}s carregados (estrutura)")

        # ── PASSO 3: Merge insights + struct ──
        empty_period = {'spend': 0, 'purchases': 0, 'cac': None}
        results = []

        for entity_id in insights_by_id:
            periods_data = insights_by_id[entity_id]
            nome, pai = names_by_id.get(entity_id, ('?', ''))
            if entity_id in struct_map:
                item = dict(struct_map[entity_id])
            else:
                item = self._turbinada_item(level, entity_id, {}, nome, pai)
                if insights_only:
                    item['status'] = None  # o front completa com a estrutura depois
                    item['pending_struct'] = True

            # Adicionar dados de cada período dinamicamente
            for period_key in periods.keys():
                item[period_key] = periods_data.get(period_key, empty_period)

            results.append(item)

        # Ordenar por gasto do primeiro período (decrescente)
        first_period_key = list(periods.keys())[0] if periods else 'p7d'
        results.sort(key=lambda x: x.get(first_period_key, {}).get('spend', 0), reverse=True)

        print(f"📊 [turbinada] {len(results)} {level}s com dados retornados")
        return results

    # ======================== PERFORMANCE & INSIGHTS ========================

    def get_campaign_insights(self, date_preset='today', since=None, until=None):
        """
        Busca métricas de performance das campanhas (Gasto, CAC, etc).
        Filtra por campanhas ACTIVE ou PAUSED.
        Aceita date_preset OU since/until para datas customizadas.
        """
        try:
            url = f"{GRAPH_BASE}/{self.account_id}/insights"
            params = {
                'access_token': self.access_token,
                'level': 'campaign',
                'fields': 'campaign_id,campaign_name,spend,actions,cost_per_action_type,objective,account_currency',
                'filtering': '[{"field":"campaign.effective_status","operator":"IN","value":["ACTIVE","PAUSED"]}]',
                'limit': 100
            }
            if since and until:
                params['time_range'] = json.dumps({'since': since, 'until': until}, separators=(',', ':'))
            else:
                params['date_preset'] = date_preset

            from modules.meta_client import meta_get_insights_rows
            data = meta_get_insights_rows(url, params, timeout=30)

            results = []
            for ins in data:
                actions = ins.get('actions', [])
                spend = apply_meta_tax(ins.get('spend', 0))

                compras, checkouts = self._extract_conversions(actions)

                results.append({
                    'id': ins.get('campaign_id'),
                    'name': ins.get('campaign_name'),
                    'spend': spend,
                    'compras': compras,
                    'checkouts': checkouts,
                    'cpa_compra': spend / compras if compras > 0 else 0,
                    'cpa_checkout': spend / checkouts if checkouts > 0 else 0,
                    'currency': ins.get('account_currency', 'BRL')
                })

            print(f"📈 [get_campaign_insights] {len(results)} campanhas auditadas.")
            return results
        except Exception as e:
            print(f"❌ [get_campaign_insights] Erro: {e}")
            return []

    # ======================== OPTIMIZATION COMMANDS ========================

    def update_entity_status(self, entity_id, entity_type, new_status):
        """
        Altera o status de uma entidade (campaign, adset ou ad).
        new_status: 'PAUSED' ou 'ACTIVE'
        """
        valid_statuses = ['PAUSED', 'ACTIVE']
        if new_status.upper() not in valid_statuses:
            raise ValueError(f"Status inválido: {new_status}. Use: {valid_statuses}")

        url = f"{GRAPH_BASE}/{entity_id}"
        payload = {
            'status': new_status.upper(),
            'access_token': self.access_token
        }

        def _do():
            resp = self._post(url, data=payload, timeout=30)
            self.check_rate_limit(resp.headers)
            result = resp.json()
            if 'error' in result:
                error_msg = result['error'].get('message', 'Erro desconhecido')
                print(f"❌ [update_status] Falha ao alterar {entity_type} {entity_id}: {error_msg}")
                raise Exception(error_msg)
            return result

        self._with_retry(f"Alterar status {entity_type} {entity_id}", _do)
        print(f"✅ [update_status] {entity_type} {entity_id} → {new_status.upper()}")
        return {'success': True, 'entity_id': entity_id, 'new_status': new_status.upper()}

    def update_budget(self, entity_id, entity_type, daily_budget):
        """
        Altera o orçamento diário de uma campanha ou adset.
        daily_budget: valor em reais (ex: 50.00). A Meta API espera centavos.
        """
        budget_cents = int(float(daily_budget) * 100)

        url = f"{GRAPH_BASE}/{entity_id}"
        payload = {
            'daily_budget': budget_cents,
            'access_token': self.access_token
        }

        def _do():
            resp = self._post(url, data=payload, timeout=30)
            self.check_rate_limit(resp.headers)
            result = resp.json()
            if 'error' in result:
                error_msg = result['error'].get('message', 'Erro desconhecido')
                print(f"❌ [update_budget] Falha ao alterar verba {entity_type} {entity_id}: {error_msg}")
                raise Exception(error_msg)
            return result

        self._with_retry(f"Alterar verba {entity_type} {entity_id}", _do)
        print(f"✅ [update_budget] {entity_type} {entity_id} → R$ {daily_budget}/dia ({budget_cents} centavos)")
        return {'success': True, 'entity_id': entity_id, 'new_budget': float(daily_budget)}

    def update_budgets_batch(self, changes):
        """
        Altera o orçamento diário de VÁRIAS entidades numa única chamada HTTP,
        usando o Batch API oficial da Graph API (recomendação do manual da
        Marketing API para múltiplas escritas: até 50 operações por request).

        changes: lista de dicts {entity_id, entity_type, daily_budget (reais)}
        Retorna: {'success': bool, 'results': [{entity_id, success, error?, new_budget?}]}

        Conformidade:
          - Chunks de 15 (o Batch API aceita 50, mas no DEV TIER cada escrita
            custa 3 pontos num orçamento de 60 pontos/5min — 50 escritas = 150
            pontos = bloqueio imediato. 15×3 = 45 pontos deixa margem. Quando o
            app ganhar Standard Access, pode voltar para 50.)
          - smart_delay() entre chunks (nunca rajada)
          - check_rate_limit() lê os headers de uso após cada chunk
        """
        BATCH_LIMIT = 15
        results = []

        for i in range(0, len(changes), BATCH_LIMIT):
            chunk = changes[i:i + BATCH_LIMIT]
            if i > 0:
                self.smart_delay()

            batch_payload = []
            for ch in chunk:
                budget_cents = int(float(ch['daily_budget']) * 100)
                batch_payload.append({
                    'method': 'POST',
                    'relative_url': str(ch['entity_id']),
                    'body': f'daily_budget={budget_cents}',
                })

            resp = self._post(
                f'{GRAPH_BASE}/',
                data={
                    'access_token': self.access_token,
                    'batch': json.dumps(batch_payload, separators=(',', ':')),
                },
                timeout=60,
            )
            self.check_rate_limit(resp.headers)

            body = resp.json()
            if isinstance(body, dict) and 'error' in body:
                # Falha do request batch inteiro (ex: token inválido)
                err = body['error'].get('message', 'Erro desconhecido')
                for ch in chunk:
                    results.append({'entity_id': ch['entity_id'], 'success': False, 'error': err})
                continue

            # Resposta é uma lista alinhada com o batch enviado; itens podem ser null
            for ch, item in zip(chunk, body if isinstance(body, list) else []):
                if item is None:
                    results.append({'entity_id': ch['entity_id'], 'success': False,
                                    'error': 'Sem resposta da Meta (timeout interno do batch)'})
                    continue
                try:
                    item_body = json.loads(item.get('body') or '{}')
                except (ValueError, TypeError):
                    item_body = {}
                if item.get('code') == 200 and not item_body.get('error'):
                    results.append({'entity_id': ch['entity_id'], 'success': True,
                                    'new_budget': float(ch['daily_budget'])})
                    print(f"✅ [batch_budget] {ch.get('entity_type', '?')} {ch['entity_id']} → R$ {ch['daily_budget']}/dia")
                else:
                    err = (item_body.get('error') or {}).get('error_user_msg') or \
                          (item_body.get('error') or {}).get('message') or f"HTTP {item.get('code')}"
                    results.append({'entity_id': ch['entity_id'], 'success': False, 'error': err})
                    print(f"❌ [batch_budget] {ch['entity_id']}: {err}")

        ok = sum(1 for r in results if r['success'])
        return {'success': ok == len(results), 'updated': ok,
                'failed': len(results) - ok, 'results': results}

    def get_campaigns_list(self, date_preset='today', since=None, until=None):
        """
        Lista campanhas que tiveram GASTO no período, com status, budget e métricas.
        Usa insights como fonte primária (quem gastou) → enriquece com dados de estrutura.
        """
        try:
            # 1. Insights = fonte primária (só retorna quem gastou)
            insights = self.get_campaign_insights(date_preset, since, until)
            if not insights:
                return []

            # 2. Buscar dados estruturais (status, budget) — paginado + throttle central
            from modules.meta_client import meta_get_paginated
            url = f"{GRAPH_BASE}/{self.account_id}/campaigns"
            params = {
                'access_token': self.access_token,
                'fields': 'id,name,status,effective_status,daily_budget,lifetime_budget,objective',
                'filtering': '[{"field":"effective_status","operator":"IN","value":["ACTIVE","PAUSED"]}]',
                'limit': 100
            }
            camp_map = {c['id']: c for c in meta_get_paginated(url, params, timeout=30)}

            results = []
            for ins in insights:
                camp_id = ins['id']
                camp = camp_map.get(camp_id, {})
                daily_raw = camp.get('daily_budget')
                results.append({
                    'id': camp_id,
                    'name': ins.get('name', camp.get('name', '?')),
                    'status': camp.get('effective_status', camp.get('status', '?')),
                    'daily_budget': float(daily_raw) / 100 if daily_raw else None,
                    'lifetime_budget': float(camp.get('lifetime_budget', 0)) / 100 if camp.get('lifetime_budget') else None,
                    'objective': camp.get('objective', ins.get('objective', '')),
                    'spend': ins.get('spend', 0),
                    'compras': ins.get('compras', 0),
                    'checkouts': ins.get('checkouts', 0),
                    'cpa_compra': ins.get('cpa_compra', 0),
                    'cpa_checkout': ins.get('cpa_checkout', 0),
                    'currency': ins.get('currency', 'BRL'),
                })

            print(f"📊 [get_campaigns_list] {len(results)} campanhas com gasto.")
            return results
        except Exception as e:
            print(f"❌ [get_campaigns_list] Erro: {e}")
            import traceback; traceback.print_exc()
            return []

    def _struct_por_ids(self, ids, fields):
        """Estrutura (nome, status, verba) de vários objetos via GET /?ids=,
        50 por chamada. Mantém o recorte antigo: só ACTIVE/PAUSED entram —
        os demais ficam sem estrutura, como antes (status '?')."""
        from modules.meta_client import meta_get
        out = {}
        ids = [i for i in dict.fromkeys(ids) if i]
        for i in range(0, len(ids), 50):
            resp = meta_get(f"{GRAPH_BASE}/", {
                'access_token': self.access_token,
                'ids': ','.join(ids[i:i + 50]),
                'fields': fields,
            }, timeout=30, account=self.account_id)
            for item in (resp or {}).values():
                if isinstance(item, dict) and item.get('id') and \
                        item.get('effective_status') in ('ACTIVE', 'PAUSED'):
                    out[item['id']] = item
        return out

    def _insights_por_pais(self, level, parent_field, parent_ids, fields,
                           date_preset, since, until):
        """Insights de vários pais numa consulta (filtro IN, 50 pais por vez).

        Antes era uma consulta de insights + uma de estrutura POR campanha ou
        POR conjunto — a aba Anúncios sem seleção chegava a centenas de
        chamadas num clique.
        """
        from modules.meta_client import meta_get_paginated
        linhas = []
        parent_ids = [p for p in dict.fromkeys(parent_ids) if p]
        for i in range(0, len(parent_ids), 50):
            params = {
                'access_token': self.access_token,
                'level': level,
                'fields': fields,
                'filtering': json.dumps([{"field": parent_field, "operator": "IN",
                                          "value": parent_ids[i:i + 50]}],
                                        separators=(',', ':')),
                'limit': 500,
            }
            if since and until:
                params['time_range'] = json.dumps({'since': since, 'until': until}, separators=(',', ':'))
            else:
                params['date_preset'] = date_preset
            linhas.extend(meta_get_paginated(f"{GRAPH_BASE}/{self.account_id}/insights",
                                             params, timeout=30, account=self.account_id))
        return linhas

    def get_adsets_list(self, campaign_ids, date_preset='today', since=None, until=None):
        """
        Lista ad sets de campanhas que tiveram GASTO no período.
        Insights como fonte primária → enriquece com dados estruturais.
        """
        try:
            insights_data = self._insights_por_pais(
                'adset', 'campaign.id', campaign_ids,
                'adset_id,adset_name,campaign_id,spend,actions,cost_per_action_type,account_currency',
                date_preset, since, until)
            struct_map = self._struct_por_ids(
                [i.get('adset_id') for i in insights_data],
                'id,name,status,effective_status,daily_budget,lifetime_budget,campaign_id')

            ordem = {str(c): n for n, c in enumerate(campaign_ids)}
            insights_data.sort(key=lambda i: ordem.get(str(i.get('campaign_id')), len(ordem)))

            all_adsets = []
            for ins in insights_data:
                adset_id = ins.get('adset_id')
                struct = struct_map.get(adset_id, {})
                spend = apply_meta_tax(ins.get('spend', 0))
                daily_raw = struct.get('daily_budget')

                compras, checkouts = self._extract_conversions(ins.get('actions', []))

                all_adsets.append({
                    'id': adset_id,
                    'name': ins.get('adset_name', struct.get('name', '?')),
                    'campaign_id': ins.get('campaign_id') or struct.get('campaign_id'),
                    'status': struct.get('effective_status', struct.get('status', '?')),
                    'daily_budget': float(daily_raw) / 100 if daily_raw else None,
                    'lifetime_budget': float(struct.get('lifetime_budget', 0)) / 100 if struct.get('lifetime_budget') else None,
                    'spend': spend,
                    'compras': compras,
                    'checkouts': checkouts,
                    'cpa_compra': spend / compras if compras > 0 else 0,
                    'cpa_checkout': spend / checkouts if checkouts > 0 else 0,
                    'currency': ins.get('account_currency', 'BRL'),
                })

            print(f"📦 [get_adsets_list] {len(all_adsets)} conjuntos com gasto de {len(campaign_ids)} campanha(s).")
            return all_adsets
        except Exception as e:
            print(f"❌ [get_adsets_list] Erro: {e}")
            import traceback; traceback.print_exc()
            return []

    def get_ads_list(self, adset_ids, date_preset='today', since=None, until=None):
        """
        Lista ads de ad sets que tiveram GASTO no período.
        Insights como fonte primária → enriquece com dados estruturais.
        """
        try:
            insights_data = self._insights_por_pais(
                'ad', 'adset.id', adset_ids,
                'ad_id,ad_name,adset_id,spend,actions,cost_per_action_type,account_currency',
                date_preset, since, until)
            struct_map = self._struct_por_ids(
                [i.get('ad_id') for i in insights_data],
                'id,name,status,effective_status,adset_id')

            ordem = {str(a): n for n, a in enumerate(adset_ids)}
            insights_data.sort(key=lambda i: ordem.get(str(i.get('adset_id')), len(ordem)))

            all_ads = []
            for ins in insights_data:
                ad_id = ins.get('ad_id')
                struct = struct_map.get(ad_id, {})
                spend = apply_meta_tax(ins.get('spend', 0))

                compras, checkouts = self._extract_conversions(ins.get('actions', []))

                all_ads.append({
                    'id': ad_id,
                    'name': ins.get('ad_name', struct.get('name', '?')),
                    'adset_id': ins.get('adset_id') or struct.get('adset_id'),
                    'status': struct.get('effective_status', struct.get('status', '?')),
                    'spend': spend,
                    'compras': compras,
                    'checkouts': checkouts,
                    'cpa_compra': spend / compras if compras > 0 else 0,
                    'cpa_checkout': spend / checkouts if checkouts > 0 else 0,
                    'currency': ins.get('account_currency', 'BRL'),
                })

            print(f"🎨 [get_ads_list] {len(all_ads)} anúncios com gasto de {len(adset_ids)} conjunto(s).")
            return all_ads
        except Exception as e:
            print(f"❌ [get_ads_list] Erro: {e}")
            import traceback; traceback.print_exc()
            return []

    # ======================== IDENTITY & TRACKING FETCHERS ========================

    def get_pages(self):
        """Busca páginas vinculadas à conta de anúncios e ao perfil do usuário.
        Usa apenas permissões declaradas no escopo OAuth (ads_read + pages_show_list).
        Fonte 3 (Business Manager via /me/businesses) removida — requereria
        business_management que não está no escopo aprovado.
        """
        seen_ids = set()
        result = []

        def _parse_page(p):
            ig_id = None
            if 'instagram_business_account' in p:
                ig_id = p['instagram_business_account'].get('id')
            return {
                'id': p.get('id'),
                'name': p.get('name', '???'),
                'instagram_id': ig_id
            }

        # ── Fonte 1: Ad Account promote_pages (TOPO — páginas da conta de anúncios) ──
        try:
            from modules.meta_client import meta_get
            fields = 'id,name,instagram_business_account'
            resp = meta_get(
                f"{GRAPH_BASE}/{self.account_id}/promote_pages",
                {'fields': fields, 'access_token': self.access_token, 'limit': 200},
                timeout=30
            )
            for p in resp.get('data', []):
                pid = p.get('id')
                if pid and pid not in seen_ids:
                    seen_ids.add(pid)
                    result.append(_parse_page(p))
            print(f"📄 [get_pages] Fonte 1 (promote_pages): {len(result)} páginas")
        except Exception as e:
            print(f"⚠️ [get_pages] Fonte 1 (promote_pages) falhou: {e}")

        # ── Fonte 2: /me/accounts (páginas diretas — requer pages_show_list) ──
        try:
            me = User(fbid='me')
            pages = me.get_accounts(fields=['name', 'access_token', 'instagram_business_account'])
            before = len(result)
            for p in pages:
                pid = p.get('id')
                if pid and pid not in seen_ids:
                    seen_ids.add(pid)
                    result.append(_parse_page(p))
            print(f"📄 [get_pages] Fonte 2 (/me/accounts): +{len(result) - before} páginas novas")
        except Exception as e:
            print(f"⚠️ [get_pages] Fonte 2 falhou: {e}")

        print(f"📄 [get_pages] Total: {len(result)} páginas únicas")
        return result


    def get_pixels(self):
        """Busca pixels da Ad Account."""
        try:
            pixels = self.account.get_ads_pixels(fields=['name', 'id'])
            return [{'id': p['id'], 'name': p['name']} for p in pixels]
        except Exception as e:
            self._log(f"⚠️ Erro ao buscar pixels: {e}")
            return []

    def get_leadgen_forms(self, page_id, page_access_token=None):
        """Busca formulários de lead de uma página do Facebook."""
        try:
            token = page_access_token or self.access_token

            from modules.meta_client import meta_get

            # Camada de Segurança: Tentar obter o Page Access Token se não foi fornecido
            if not page_access_token:
                try:
                    p_resp = meta_get(
                        f"{GRAPH_BASE}/{page_id}",
                        {'fields': 'access_token', 'access_token': self.access_token},
                        timeout=20
                    )
                    if 'access_token' in p_resp:
                        token = p_resp['access_token']
                        print(f"🔑 [get_leadgen_forms] Usando Page Access Token para a página {page_id}")
                except Exception as e:
                    print(f"⚠️ [get_leadgen_forms] Falha ao obter Page Access Token (usando User Token): {e}")

            try:
                resp = meta_get(
                    f"{GRAPH_BASE}/{page_id}/leadgen_forms",
                    {'fields': 'id,name,status', 'access_token': token, 'limit': 100},
                    timeout=30
                )
            except Exception as e:
                print(f"⚠️ [get_leadgen_forms] API error: {e}")
                self._log(f"⚠️ Erro ao buscar formulários: {e}")
                return []

            forms = []
            for f in resp.get('data', []):
                forms.append({
                    'id': f.get('id'),
                    'name': f.get('name', f"Form {f.get('id')}"),
                    'status': f.get('status', 'ACTIVE')
                })
            print(f"📋 [get_leadgen_forms] {len(forms)} formulários encontrados para página {page_id}")
            return forms
        except Exception as e:
            print(f"❌ [get_leadgen_forms] Exception: {e}")
            return []

    def get_instagram_accounts(self, pages_data=None):
        """
        Busca IGs acessíveis para anúncios.
        Camada 1: act_{id}/instagram_accounts
        Camada 2: act_{id}/connected_instagram_accounts
        Camada 3: IGs já retornados pelas páginas (sem chamadas extras)
        """
        seen_ids = set()
        result = []

        def add_ig(ig_id, username, source):
            if ig_id and ig_id not in seen_ids:
                seen_ids.add(ig_id)
                result.append({'id': ig_id, 'username': username, 'source': source})

        # ---- Camada 1 + 2: batch via requests ----
        endpoints = [
            ('instagram_accounts', 'ad_account'),
            ('connected_instagram_accounts', 'connected')
        ]
        from modules.meta_client import meta_get
        for edge, source in endpoints:
            try:
                resp = meta_get(
                    f"{GRAPH_BASE}/{self.account_id}/{edge}",
                    {'fields': 'id,username', 'access_token': self.access_token, 'limit': 100},
                    timeout=30
                )
                count = 0
                for ig in resp.get('data', []):
                    add_ig(ig.get('id'), ig.get('username', f"IG {ig.get('id')}"), source)
                    count += 1
                print(f"✅ [get_ig/{edge}] {count} IGs encontrados")
            except Exception as e:
                print(f"❌ [get_ig/{edge}] Exception: {e}")

        # ---- Camada 3: IGs das páginas (sem chamadas extras) ----
        if not result and pages_data:
            for page in pages_data:
                ig_id = page.get('instagram_id')
                if ig_id:
                    # Tentar buscar o username real do IG
                    ig_username = None
                    try:
                        resp = meta_get(
                            f"{GRAPH_BASE}/{ig_id}",
                            {'fields': 'username', 'access_token': self.access_token},
                            timeout=20
                        )
                        ig_username = resp.get('username')
                    except Exception:
                        pass
                    add_ig(ig_id, ig_username or page.get('name', f'IG {ig_id}'), 'page_linked')

        print(f"📸 [get_instagram_accounts] {len(result)} IGs ({len(seen_ids)} únicos)")
        if result:
            for ig in result:
                print(f"   → {ig['username']} (ID: {ig['id']}, fonte: {ig['source']})")
        return result

    def get_identity_data(self):
        """
        Busca páginas, instagrams e pixels em paralelo.
        Retorna dict com {pages, instagrams, pixels}.
        """
        from concurrent.futures import ThreadPoolExecutor
        import time

        start = time.time()
        pages_result = []
        pixels_result = []

        def fetch_pages():
            nonlocal pages_result
            pages_result = self.get_pages()

        def fetch_pixels():
            nonlocal pixels_result
            pixels_result = self.get_pixels()

        # Pages e Pixels em paralelo
        with ThreadPoolExecutor(max_workers=2) as executor:
            executor.submit(fetch_pages)
            executor.submit(fetch_pixels)

        # IGs dependem dos dados das páginas (para fallback), então roda depois
        instagrams_result = self.get_instagram_accounts(pages_data=pages_result)

        elapsed = time.time() - start
        print(f"⚡ [get_identity_data] Completo em {elapsed:.1f}s — {len(pages_result)} páginas, {len(instagrams_result)} IGs, {len(pixels_result)} pixels")

        return {
            'pages': pages_result,
            'instagrams': instagrams_result,
            'pixels': pixels_result
        }

    def set_callback(self, callback):
        """Define uma função callback para logs em tempo real: callback(msg)"""
        self._callback = callback

    def _log(self, msg):
        """Registra log e chama callback se existir."""
        self.logs.append(msg)
        if self._callback:
            self._callback(msg)

    # ======================== RATE LIMITING ========================

    def check_rate_limit(self, response_headers=None):
        """
        Verifica o header x-business-use-case-usage.
        Se uso >= 80%, pausa por 5 minutos.
        """
        if not response_headers:
            return False

        usage_header = response_headers.get('x-business-use-case-usage')
        if not usage_header:
            return False

        try:
            usage_data = json.loads(usage_header)
            for account_id, usages in usage_data.items():
                for usage in usages:
                    call_count = usage.get('call_count', 0)
                    total_cputime = usage.get('total_cputime', 0)
                    total_time = usage.get('total_time', 0)

                    max_usage = max(call_count, total_cputime, total_time)

                    if max_usage >= self.RATE_LIMIT_THRESHOLD:
                        # v2.9.14: emite progresso periódico durante a pausa para evitar
                        # travamento aparente no cliente (SSE keepalive sozinho não basta).
                        total_pause = self.RATE_LIMIT_PAUSE_SECONDS
                        tick = 20  # log a cada 20s — abaixo do watchdog do cliente (180s)
                        self._log(
                            f"⏸️ Rate limit alto ({max_usage}%). "
                            f"Pausando {total_pause // 60} min (com ticks a cada {tick}s)..."
                        )
                        remaining = total_pause
                        while remaining > 0:
                            step = min(tick, remaining)
                            time.sleep(step)
                            remaining -= step
                            if remaining > 0:
                                self._log(f"   ⏳ Aguardando rate limit liberar — {remaining}s restantes...")
                        self._log("▶️ Retomando uploads após pausa de rate limit.")
                        return True
        except (json.JSONDecodeError, TypeError):
            pass

        return False

    # ======================== DELAY ========================

    def smart_delay(self):
        """Aplica delay aleatório entre uploads (1.5-3s)."""
        delay = random.uniform(self.DELAY_MIN, self.DELAY_MAX)
        self._log(f"⏳ Aguardando delay de segurança ({delay:.1f}s)...")
        time.sleep(delay)

    # ======================== RETRY ========================

    def _with_retry(self, operation_name, func):
        """Executa uma função com até MAX_RETRIES tentativas."""
        last_error = None
        for attempt in range(1, self.MAX_RETRIES + 1):
            try:
                result = func()
                return result
            except Exception as e:
                last_error = e
                from modules.meta_guard import MetaRateLimited, is_rate_limit_error
                if isinstance(e, MetaRateLimited) or is_rate_limit_error(None, str(e)):
                    # Limite da Meta: parar, não repetir (repetir alonga o bloqueio)
                    self._log(f"🛑 {operation_name}: {e}")
                    raise
                if attempt < self.MAX_RETRIES:
                    self._log(
                        f"⚠️ {operation_name} falhou (tentativa {attempt}/{self.MAX_RETRIES}): "
                        f"{str(e)[:100]}. Retentando em {self.RETRY_BACKOFF}s..."
                    )
                    time.sleep(self.RETRY_BACKOFF)
                else:
                    self._log(
                        f"❌ {operation_name} falhou após {self.MAX_RETRIES} tentativas: "
                        f"{str(e)[:150]}"
                    )
        raise last_error

    # ======================== UPLOAD DE MÍDIA ========================

    def _normalize_drive_link(self, link):
        """
        Converte links do Google Drive (visualização, compartilhamento, abreviações)
        em links de download direto robustos.
        """
        if not link or 'drive.google.com' not in link:
            return link
        
        file_id = None
        # Padrão 1: /file/d/ID/view
        if '/file/d/' in link:
            file_id = link.split('/file/d/')[1].split('/')[0]
        # Padrão 2: ?id=ID
        elif 'id=' in link:
            parsed = urllib.parse.urlparse(link)
            file_id = urllib.parse.parse_qs(parsed.query).get('id', [None])[0]
            
        if file_id:
            return f"https://drive.google.com/uc?export=download&id={file_id}"
        
        return link

    def _download_file(self, url, dest_path):
        """Baixa um arquivo de uma URL, tratando confirmação de vírus do Google Drive (5 estratégias)."""
        try:
            session = requests.Session()
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36'
            }

            # Extrair file_id do Google Drive (usado nas estratégias 3-5)
            file_id = None
            if 'drive.google.com' in url or 'docs.google.com' in url:
                id_match = re.search(r'(?:id=|/d/)([a-zA-Z0-9_-]+)', url)
                if id_match:
                    file_id = id_match.group(1)
                    self._log(f"🔑 File ID do Drive extraído: {file_id[:6]}...")

            def _save_stream(response):
                with open(dest_path, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=32768):
                        if chunk:
                            f.write(chunk)

            def _is_html():
                try:
                    sz = os.path.getsize(dest_path)
                    if sz == 0:
                        self._log("⚠️ Arquivo baixado tem 0 bytes — tratando como falha.")
                        return True  # Tratar 0KB como "não é o arquivo real"
                    with open(dest_path, 'rb') as f:
                        head = f.read(500)
                    if b'<html' in head.lower() or b'<!doctype' in head.lower():
                        return True
                except Exception:
                    pass
                return False

            # ─── ESTRATÉGIA 1: Download direto com cookie ───
            self._log("📥 [E1] Download direto...")
            response = session.get(url, stream=True, timeout=60, headers=headers)
            token = None
            for key, value in response.cookies.items():
                if key.startswith('download_warning'):
                    token = value
                    break
            if token:
                self._log(f"🛡️ Token via cookie detectado: {token[:8]}...")
                response = session.get(url, params={'confirm': token}, stream=True, timeout=120, headers=headers)
            _save_stream(response)

            if not _is_html():
                file_size = os.path.getsize(dest_path)
                self._log(f"✅ Download concluído (E1): {os.path.basename(dest_path)} ({file_size / 1024:.0f} KB)")
                return True

            self._log("⚠️ [E1] Drive retornou HTML.")

            # ─── ESTRATÉGIA 2: GET confirm=t (legacy) ───
            if file_id:
                self._log("📥 [E2] Tentando confirm=t...")
                dl_url = f"https://drive.google.com/uc?export=download&id={file_id}&confirm=t"
                response = session.get(dl_url, stream=True, timeout=120, headers=headers)
                _save_stream(response)
                if not _is_html():
                    file_size = os.path.getsize(dest_path)
                    self._log(f"✅ Download concluído (E2): ({file_size / 1024:.0f} KB)")
                    return True
                self._log("⚠️ [E2] Falhou.")

            # ─── ESTRATÉGIA 3: POST do formulário de confirmação ───
            self._log("📥 [E3] Extraindo formulário POST do HTML...")
            try:
                with open(dest_path, 'rb') as f:
                    html_content = f.read().decode('utf-8', errors='replace')

                # Extrair action URL e campos hidden
                action_match = re.search(r'action="([^"]+)"', html_content)
                id_match_form = re.search(r'name="id"\s+value="([^"]+)"', html_content)
                uuid_match = re.search(r'name="uuid"\s+value="([^"]+)"', html_content)

                if action_match:
                    action_url = action_match.group(1).replace('&amp;', '&')
                    post_data = {}
                    if id_match_form:
                        post_data['id'] = id_match_form.group(1)
                    if uuid_match:
                        post_data['uuid'] = uuid_match.group(1)
                    post_data['confirm'] = 't'

                    self._log(f"🔑 [E3] POST para: {action_url[:50]}...")
                    response = session.post(action_url, data=post_data, stream=True, timeout=120, headers=headers)
                    _save_stream(response)
                    if not _is_html():
                        file_size = os.path.getsize(dest_path)
                        self._log(f"✅ Download concluído (E3): ({file_size / 1024:.0f} KB)")
                        return True
                    self._log("⚠️ [E3] POST retornou HTML.")
                else:
                    self._log("⚠️ [E3] action URL não encontrada no HTML.")
            except Exception as e3:
                self._log(f"⚠️ [E3] Erro: {e3}")

            # ─── ESTRATÉGIA 4: gdown (biblioteca especializada) ───
            if file_id:
                try:
                    import gdown
                    self._log("📥 [E4] Usando gdown...")
                    gdown_url = f"https://drive.google.com/uc?id={file_id}"
                    output = gdown.download(gdown_url, dest_path, quiet=True, fuzzy=True)
                    if output and os.path.exists(dest_path) and not _is_html():
                        file_size = os.path.getsize(dest_path)
                        self._log(f"✅ Download concluído (E4/gdown): ({file_size / 1024:.0f} KB)")
                        return True
                    self._log("⚠️ [E4] gdown falhou ou retornou HTML.")
                except ImportError:
                    self._log("⚠️ [E4] gdown não instalado. Pulando...")
                except Exception as e4:
                    self._log(f"⚠️ [E4] gdown erro: {e4}")

            # ─── ESTRATÉGIA 5: Novo domínio drive.usercontent.google.com ───
            if file_id:
                self._log("📥 [E5] Tentando novo domínio (drive.usercontent.google.com)...")
                new_url = f"https://drive.usercontent.google.com/download?id={file_id}&export=download&confirm=t"
                response = session.get(new_url, stream=True, timeout=120, headers=headers)
                _save_stream(response)
                if not _is_html():
                    file_size = os.path.getsize(dest_path)
                    self._log(f"✅ Download concluído (E5): ({file_size / 1024:.0f} KB)")
                    return True
                self._log("⚠️ [E5] Novo domínio também retornou HTML.")

            # ─── FALHA TOTAL: salvar HTML para debug ───
            self._log(f"❌ Download falhou em TODAS as 5 estratégias.")
            self._log(f"   → Verifique se o arquivo tem permissão 'Qualquer pessoa com o link pode visualizar'.")
            try:
                debug_path = os.path.join(tempfile.gettempdir(), f"drive_debug_{int(time.time())}.html")
                if os.path.exists(dest_path):
                    shutil.copy2(dest_path, debug_path)
                    self._log(f"   → HTML de debug salvo em: {debug_path}")
            except Exception:
                pass

            if os.path.exists(dest_path):
                os.unlink(dest_path)
            return False

        except Exception as e:
            self._log(f"❌ Erro crítico no download: {str(e)}")
            if os.path.exists(dest_path):
                os.unlink(dest_path)
            return False


    def upload_image_url(self, url):
        """Upload de imagem via URL (parâmetro url da Meta) com fallback em memória (BytesIO)."""
        url = self._normalize_drive_link(url)
        self._log(f"🔗 Enviando URL de imagem para a Meta: {url[:60]}...")
        
        api_url = f"{GRAPH_BASE}/{self.account_id}/adimages"
        
        def _do():
            resp = self._post(api_url, data={'url': url, 'access_token': self.access_token}, timeout=60)
            result = resp.json()
            if 'error' in result:
                msg = result['error'].get('message', '')
                # Fallback via bytes em memória (BytesIO) se a Meta falhar no download direto
                # Inclusão de 'capability' pois alguns Apps não podem enviar via URL direta
                if any(k in msg.lower() for k in ['problem', 'download', 'failed', 'could not', 'capability']):
                    self._log("⚠️ Meta falhou ao baixar URL. Tentando fallback via download local (5 estratégias)...")
                    tmp_path = os.path.join(tempfile.gettempdir(), f"img_fallback_{int(time.time())}.jpg")
                    try:
                        if self._download_file(url, tmp_path):
                            self._log(f"📤 Fazendo upload de imagem: {os.path.basename(tmp_path)}...")
                            try:
                                image_hash = self.upload_image(tmp_path)
                                return image_hash
                            finally:
                                if os.path.exists(tmp_path):
                                    os.unlink(tmp_path)
                        else:
                            raise Exception("Download da imagem falhou em todas as 5 estratégias do Drive")
                    except Exception as ex:
                        self._log(f"❌ Falha no fallback de download local: {str(ex)}")
                        if os.path.exists(tmp_path):
                            os.unlink(tmp_path)
                        raise ex
                raise Exception(msg)
            
            images = result.get('images', {})
            if not images: raise Exception("Meta não retornou hash da imagem")
            return list(images.values())[0].get('hash')

        image_hash = self._with_retry(f"Upload imagem via URL", _do)
        self._log(f"✅ Imagem via URL vinculada (hash: {image_hash[:12]}...)")
        return image_hash

    def upload_video_url(self, url):
        """Upload de vídeo via URL (parâmetro file_url da Meta) com fallback local robusto."""
        url = self._normalize_drive_link(url)
        self._log(f"🔗 Enviando URL de vídeo para a Meta: {url[:60]}...")
        
        api_url = f"{GRAPH_BASE}/{self.account_id}/advideos"
        
        def _do():
            resp = self._post(api_url, data={'file_url': url, 'access_token': self.access_token}, timeout=60)
            result = resp.json()
            if 'error' in result:
                msg = result['error'].get('message', '')
                # Fallback se a Meta não conseguir baixar o arquivo
                if any(k in msg.lower() for k in ['problem', 'download', 'failed', 'could not', 'capability']):
                    self._log("⚠️ Meta falhou ao baixar vídeo. Baixando localmente para fallback...")
                    tmp_path = os.path.join(tempfile.gettempdir(), f"vid_{int(time.time())}.mp4")
                    if self._download_file(url, tmp_path):
                        # Validar que o arquivo tem conteúdo real (evita crash do SDK com 0KB)
                        file_size = os.path.getsize(tmp_path)
                        if file_size < 1024:  # < 1KB = arquivo inválido
                            self._log(f"❌ Arquivo de vídeo baixado tem apenas {file_size} bytes — inválido.")
                            if os.path.exists(tmp_path):
                                os.unlink(tmp_path)
                            raise Exception(f"Download do vídeo retornou arquivo inválido ({file_size} bytes)")
                        try:
                            # Extrair thumbnail AGORA, enquanto temos o arquivo local
                            thumb_hash = self.extract_video_thumbnail(tmp_path)
                            if thumb_hash:
                                self._log("✅ Thumbnail extraída do arquivo local do vídeo.")
                                self._pending_thumb_hash = thumb_hash
                            
                            res = self.upload_video(tmp_path)
                            return res
                        finally:
                            # Deletar arquivo temporário do vídeo após upload
                            if os.path.exists(tmp_path):
                                os.unlink(tmp_path)
                                self._log(f"🗑️ Arquivo temporário de vídeo deletado.")
                raise Exception(msg)
            return result.get('id')

        self._pending_thumb_hash = None  # Resetar antes de cada upload
        video_id = self._with_retry(f"Upload vídeo via URL", _do)
        self._log(f"✅ Vídeo via URL vinculado (ID: {video_id})")
        return video_id

    def extract_video_thumbnail(self, video_path):
        """
        Extrai um frame do vídeo como thumbnail usando ffmpeg.
        Retorna o image_hash da thumbnail ou None se falhar.
        """
        try:
            import subprocess
            thumb_path = os.path.join(tempfile.gettempdir(), f"thumb_{int(time.time())}.jpg")
            
            # Extrair frame no segundo 1 do vídeo
            # -ss APÓS -i para garantir compatibilidade com todos os formatos
            cmd = [
                'ffmpeg', '-y',
                '-i', video_path,
                '-ss', '00:00:01',
                '-vframes', '1',
                '-q:v', '2',
                '-f', 'image2',
                thumb_path
            ]
            result = subprocess.run(cmd, capture_output=True, timeout=60)
            
            if result.returncode == 0 and os.path.exists(thumb_path) and os.path.getsize(thumb_path) > 0:
                self._log("🖼️ Thumbnail extraída do vídeo via ffmpeg.")
                try:
                    image_hash = self.upload_image(thumb_path)
                    return image_hash
                finally:
                    if os.path.exists(thumb_path):
                        os.unlink(thumb_path)
            else:
                stderr = result.stderr.decode('utf-8', errors='replace') if result.stderr else 'sem output'
                # Mostrar as últimas linhas relevantes do stderr para debug
                error_lines = [l for l in stderr.split('\n') if l.strip() and not l.strip().startswith('ffmpeg version')]
                error_msg = '\n'.join(error_lines[-3:]) if error_lines else stderr[:200]
                self._log(f"⚠️ ffmpeg falhou ao extrair thumbnail: {error_msg[:200]}")
                return None
        except FileNotFoundError:
            self._log("⚠️ ffmpeg não encontrado no sistema. Thumbnail automática não disponível.")
            return None
        except subprocess.TimeoutExpired:
            self._log("⚠️ ffmpeg timeout ao extrair thumbnail (>60s).")
            return None
        except Exception as e:
            self._log(f"⚠️ Erro ao extrair thumbnail: {e}")
            return None

    def extract_video_thumbnail_from_id(self, video_id):
        """
        Consulta a Meta API para obter a URL de download do vídeo,
        baixa localmente e extrai um frame como thumbnail.
        Retorna image_hash ou None se falhar.
        """
        try:
            self._log(f"🎬 Buscando URL do vídeo {video_id} para extrair thumbnail...")
            
            # Consultar a Meta API para obter a URL de download do vídeo
            from modules.meta_client import meta_get
            url = f"{GRAPH_BASE}/{video_id}"
            params = {
                'fields': 'source',
                'access_token': self.access_token
            }
            resp = meta_get(url, params, timeout=30)

            if 'source' not in resp:
                self._log(f"⚠️ Não foi possível obter URL do vídeo: sem source")
                return None
            
            video_url = resp['source']
            self._log(f"⬇️ Baixando vídeo para extração de thumbnail...")
            
            tmp_vid = os.path.join(tempfile.gettempdir(), f"vid_thumb_{int(time.time())}.mp4")
            if self._download_file(video_url, tmp_vid):
                try:
                    return self.extract_video_thumbnail(tmp_vid)
                finally:
                    if os.path.exists(tmp_vid):
                        os.unlink(tmp_vid)
            else:
                self._log("⚠️ Falha ao baixar vídeo para extração de thumbnail.")
                return None
        except Exception as e:
            self._log(f"⚠️ Erro em extract_video_thumbnail_from_id: {e}")
            return None

    def upload_image(self, file_path):
        """Upload de imagem para a conta. Retorna image_hash.
        Estratégia 1: SDK (AdImage.remote_create)
        Estratégia 2 (fallback): REST API direta via requests.post
        """
        filename = os.path.basename(file_path)
        file_size = os.path.getsize(file_path)
        self._log(f"📤 Fazendo upload de imagem: {filename} ({file_size / 1024:.0f} KB)...")

        # --- Estratégia 1: SDK ---
        try:
            def _do_sdk():
                image = AdImage(parent_id=self.account_id)
                image[AdImage.Field.filename] = file_path
                image.remote_create()
                return image[AdImage.Field.hash]

            image_hash = self._with_retry(f"Upload imagem SDK '{filename}'", _do_sdk)
            self._log(f"✅ Imagem '{filename}' enviada via SDK (hash: {image_hash[:12]}...)")
            return image_hash
        except Exception as sdk_err:
            self._log(f"⚠️ SDK falhou para '{filename}': {str(sdk_err)[:120]}. Tentando REST API...")

        # --- Estratégia 2: REST API direta (fallback) ---
        def _do_rest():
            api_url = f"{GRAPH_BASE}/{self.account_id}/adimages"
            with open(file_path, 'rb') as img_file:
                resp = self._post(
                    api_url,
                    data={'access_token': self.access_token},
                    files={'filename': (filename, img_file)},
                    timeout=60
                )
            result = resp.json()
            if 'error' in result:
                raise Exception(f"REST API error: {result['error'].get('message', '?')}")
            images = result.get('images', {})
            if not images:
                raise Exception("REST API não retornou hash da imagem")
            return list(images.values())[0].get('hash')

        image_hash = self._with_retry(f"Upload imagem REST '{filename}'", _do_rest)
        self._log(f"✅ Imagem '{filename}' enviada via REST API (hash: {image_hash[:12]}...)")
        return image_hash

    def upload_video(self, file_path):
        """
        Upload de vídeo para a conta de forma resiliente, usando Resumable Chunked Uploads
        (Start -> Transfer -> Finish). Evita timeouts da VPS em vídeos grandes.
        Retorna video_id.
        """
        filename = os.path.basename(file_path)
        file_size = os.path.getsize(file_path)
        self._log(f"📤 Iniciando upload de vídeo (Chunked): {filename} ({file_size / 1024 / 1024:.1f} MB)...")

        def _do():
            # 1. START PHASE
            self._log(f"   → Fase 1/3: START")
            start_url = f"{GRAPH_BASE}/{self.account_id}/advideos"
            start_data = {
                'upload_phase': 'start',
                'file_size': file_size,
                'access_token': self.access_token
            }
            start_resp = self._post(start_url, data=start_data, timeout=30).json()
            if 'error' in start_resp:
                raise Exception(f"Erro no START: {start_resp['error'].get('message')}")
            
            upload_session_id = start_resp.get('upload_session_id')
            video_id = start_resp.get('video_id')
            start_offset = int(start_resp.get('start_offset', 0))
            end_offset = int(start_resp.get('end_offset', 0))

            if not upload_session_id:
                raise Exception("API não retornou upload_session_id no START.")

            # 2. TRANSFER PHASE
            self._log(f"   → Fase 2/3: TRANSFER (Sessão: {upload_session_id})")
            
            with open(file_path, 'rb') as f:
                while start_offset < file_size:
                    chunk_size = end_offset - start_offset
                    f.seek(start_offset)
                    chunk_data = f.read(chunk_size)

                    pct = (start_offset / file_size) * 100
                    self._log(f"\x00INLINE\x00      - Enviando chunks... {pct:.1f}% ({start_offset}–{end_offset} bytes)")

                    transfer_data = {
                        'upload_phase': 'transfer',
                        'upload_session_id': upload_session_id,
                        'start_offset': start_offset,
                        'access_token': self.access_token
                    }
                    files = {'video_file_chunk': chunk_data}

                    # Retry local para o chunk
                    chunk_attempts = 3
                    for attempt in range(1, chunk_attempts + 1):
                        try:
                            # Timeout maior (60s) só para esse pedaço
                            t_resp = self._post(start_url, data=transfer_data, files=files, timeout=60).json()
                            if 'error' in t_resp:
                                raise Exception(t_resp['error'].get('message', 'Erro no chunk'))
                            
                            start_offset = int(t_resp.get('start_offset'))
                            end_offset = int(t_resp.get('end_offset'))
                            break # Chunk enviado com sucesso
                        except Exception as e_chunk:
                            if attempt == chunk_attempts:
                                raise Exception(f"Falha ao enviar chunk após {chunk_attempts} tentativas: {e_chunk}")
                            self._log(f"      ⚠️ Falha no chunk. Retentando ({attempt}/{chunk_attempts})...")
                            time.sleep(2)

            # 3. FINISH PHASE
            self._log(f"   → Fase 3/3: FINISH")
            finish_data = {
                'upload_phase': 'finish',
                'upload_session_id': upload_session_id,
                'access_token': self.access_token
            }
            # Se a Meta preferir o título do arquivo
            finish_data['title'] = filename

            f_resp = self._post(start_url, data=finish_data, timeout=60).json()
            if 'error' in f_resp:
                raise Exception(f"Erro no FINISH: {f_resp['error'].get('message')}")

            if f_resp.get('success'):
                # O video_id já foi obtido no start
                return video_id
            else:
                raise Exception("API não confirmou sucesso no FINISH.")

        video_id = self._with_retry(f"Upload vídeo Chunked '{filename}'", _do)
        self._log(f"✅ Vídeo '{filename}' enviado com sucesso (ID: {video_id})")
        return video_id

    def upload_media(self, file_path=None, url=None):
        """
        Upload de mídia (imagem ou vídeo), seja via arquivo local ou URL.
        Detecta tipo proativamente via extensão ou cabeçalhos HTTP.
        """
        # Se for URL
        if url:
            norm_url = self._normalize_drive_link(url)
            
            # Tentar detectar tipo via extensão primeiro
            ext = os.path.splitext(norm_url.split('?')[0])[1].lower()
            video_exts = {'.mp4', '.mov', '.avi', '.mkv', '.webm', '.m4v', '.gif'}
            image_exts = {'.jpg', '.jpeg', '.png', '.webp', '.heic'}
            
            media_type = None
            if ext in video_exts: media_type = 'video'
            elif ext in image_exts: media_type = 'image'

            # Se não detectou (ex: Drive link), fazer uma requisição HEAD para ver o Content-Type
            if not media_type or 'drive.google.com' in norm_url:
                try:
                    head = requests.head(norm_url, allow_redirects=True, timeout=5)
                    ct = head.headers.get('Content-Type', '').lower()
                    if 'video' in ct: media_type = 'video'
                    elif 'image' in ct: media_type = 'image'
                except Exception:
                    pass
            
            # Fallback final: se ainda não sabe, tenta vídeo primeiro (comportamento atual, mas mais seguro)
            if media_type == 'video' or (not media_type and 'drive.google.com' in norm_url):
                try:
                    video_id = self.upload_video_url(url)
                    # Capturar thumbnail gerada durante o download local (se houver)
                    thumb_hash = getattr(self, '_pending_thumb_hash', None)
                    return {'type': 'video', 'id': video_id, 'hash': None, 'thumb_hash': thumb_hash, 'source_url': url}
                except Exception as e:
                    # Se falhar como vídeo e o erro sugerir que é imagem, tenta imagem
                    if 'image' in str(e).lower() or 'not a video' in str(e).lower():
                         image_hash = self.upload_image_url(url)
                         return {'type': 'image', 'hash': image_hash, 'id': None, 'source_url': url}
                    raise e
            else:
                image_hash = self.upload_image_url(url)
                return {'type': 'image', 'hash': image_hash, 'id': None, 'source_url': url}

        # Se for arquivo local
        if file_path:
            # Validação de existência e tamanho
            if not os.path.exists(file_path):
                self._log(f"❌ Arquivo local não encontrado: {file_path}")
                raise FileNotFoundError(f"Arquivo não encontrado: {file_path}")
            
            file_size = os.path.getsize(file_path)
            if file_size == 0:
                self._log(f"❌ Arquivo local tem 0 bytes: {file_path}")
                raise ValueError(f"Arquivo vazio (0 bytes): {os.path.basename(file_path)}")
            
            self._log(f"📁 Arquivo local validado: {os.path.basename(file_path)} ({file_size / 1024:.0f} KB)")

            ext = os.path.splitext(file_path)[1].lower()
            video_exts = {'.mp4', '.mov', '.avi', '.mkv', '.webm', '.m4v', '.gif'}

            if ext in video_exts:
                # Extrair thumbnail ANTES de subir o vídeo (temos o arquivo local)
                thumb_hash = self.extract_video_thumbnail(file_path)
                if thumb_hash:
                    self._log("✅ Thumbnail extraída do arquivo local de vídeo.")
                video_id = self.upload_video(file_path)
                return {'type': 'video', 'id': video_id, 'hash': None, 'thumb_hash': thumb_hash}
            else:
                image_hash = self.upload_image(file_path)
                return {'type': 'image', 'hash': image_hash, 'id': None}
        
        return None

    def wait_for_video_ready(self, video_id, timeout=120, interval=10):
        """
        Consulta o status do vídeo na Meta API até que esteja 'ready' ou atinja o timeout.
        Evita erro de 'arquivo inválido' ao criar criativos imediatamente após upload.
        """
        self._log(f"⏳ Consultando processamento do vídeo {video_id}...")
        from modules.meta_client import meta_get
        start_time = time.time()
        # Intervalo progressivo (10s → 15s → 22s → 30s cap): reduz o nº de
        # chamadas de polling — em dev tier cada GET custa 1 ponto de 60/5min
        cur_interval = float(interval)

        while time.time() - start_time < timeout:
            try:
                url = f"{GRAPH_BASE}/{video_id}"
                params = {
                    'fields': 'status',
                    'access_token': self.access_token
                }
                resp = meta_get(url, params, timeout=30)

                status_data = resp.get('status', {})
                video_status = status_data.get('video_status')

                if video_status == 'ready':
                    self._log(f"✅ Vídeo {video_id} processado e pronto para uso.")
                    return True
                elif video_status == 'error':
                    err_msg = status_data.get('error_description', 'Erro de processamento na Meta')
                    self._log(f"❌ Erro no processamento do vídeo: {err_msg}")
                    return False

                self._log(f"   → Status: {video_status}. Aguardando {cur_interval:.0f}s...")
                time.sleep(cur_interval)

            except Exception as e:
                self._log(f"⚠️ Falha na chamada de polling: {e}")
                time.sleep(cur_interval)
            cur_interval = min(cur_interval * 1.5, 30.0)

        self._log(f"⚠️ Timeout de {timeout}s atingido. Prosseguindo com cautela...")
        return False

    def wait_for_image_ready(self, image_hash, timeout=60, interval=5):
        """
        Consulta o status da imagem na Meta API até que esteja 'ACTIVE'.
        Embora imagens sejam processadas rápido, garante proatividade em URLs lentas.
        """
        self._log(f"⏳ Verificando disponibilidade da imagem {image_hash[:12]}...")
        from modules.meta_client import meta_get
        start_time = time.time()
        cur_interval = float(interval)  # progressivo: 5s → 7.5s → 11s → 15s cap

        while time.time() - start_time < timeout:
            try:
                # Consulta act_id/adimages com filtro de hash
                url = f"{GRAPH_BASE}/{self.account_id}/adimages"
                params = {
                    'hashes': json.dumps([image_hash]),
                    'fields': 'hash,status',
                    'access_token': self.access_token
                }
                resp = meta_get(url, params, timeout=30)

                images = resp.get('data', [])
                if images:
                    img_status = images[0].get('status')
                    if img_status == 'ACTIVE':
                        self._log(f"✅ Imagem {image_hash[:12]} está ativa e pronta.")
                        return True
                    self._log(f"   → Status: {img_status}. Aguardando {cur_interval:.0f}s...")
                else:
                    self._log(f"   → Imagem ainda não indexada. Aguardando {cur_interval:.0f}s...")

                time.sleep(cur_interval)

            except Exception as e:
                self._log(f"⚠️ Falha na chamada de polling de imagem: {e}")
                time.sleep(cur_interval)
            cur_interval = min(cur_interval * 1.5, 15.0)

        self._log(f"⚠️ Timeout atingido para imagem. Prosseguindo...")
        return False

    # ======================== CREATIVE COM ASSET CUSTOMIZATION ========================

    # ======================== CREATIVE COM ASSET CUSTOMIZATION ========================

    def create_creative_with_placements(self, page_id, feed_media, stories_media,
                                         link_url, primary_texts, headlines,
                                         cta_type, instagram_user_id=None, url_tags='',
                                         lead_gen_form_id=None):
        """
        Cria AdCreative via REST API direta.
        Estratégia 1: asset_feed_spec com asset_customization_rules (feed+stories)
        Estratégia 2 (fallback): link_data simples (1 imagem para todos os placements)
        Retorna o ID numérico do creative criado.
        """
        import json

        self._log("🎨 Criando AdCreative...")

        # Fallback Logic
        if not feed_media and not stories_media:
             raise ValueError("Nenhuma mídia fornecida para criar o criativo.")
        if not feed_media:
            feed_media = stories_media
        if not stories_media:
            stories_media = feed_media

        api_url = f"{GRAPH_BASE}/{self.account_id}/adcreatives"

        # Normalizar textos
        body_text = primary_texts[0] if primary_texts else "Check this out!"
        if isinstance(body_text, dict):
            body_text = body_text.get('text', ' ')
        headline_text = headlines[0] if headlines else "Limited Offer"
        if isinstance(headline_text, dict):
            headline_text = headline_text.get('text', ' ')

        def _post_creative(payload_dict, label=""):
            """Helper: POST para /adcreatives com log completo."""
            post_data = {'access_token': self.access_token}
            for k, v in payload_dict.items():
                post_data[k] = json.dumps(v) if isinstance(v, (dict, list)) else v

            # Polling de segurança para mídias: Garante que a Meta processou tudo
            video_ids = []
            image_hashes = []

            # Detectar vídeos e imagens no payload
            id_str = str(payload_dict)
            
            # Polling de Vídeos — buscar em todas as estruturas possíveis
            if 'videos' in payload_dict:
                video_ids = [v.get('video_id') for v in payload_dict['videos'] if v.get('video_id')]
            
            # asset_feed_spec contém videos[] dentro dele (try_complex_creative)
            afs = payload_dict.get('asset_feed_spec', {})
            if isinstance(afs, dict) and 'videos' in afs:
                video_ids += [v.get('video_id') for v in afs['videos'] if v.get('video_id')]
            
            if not video_ids and 'object_story_spec' in payload_dict:
                vd = payload_dict['object_story_spec'].get('video_data', {})
                if vd.get('video_id'):
                    video_ids = [vd['video_id']]

            # Polling de Imagens — buscar em todas as estruturas possíveis
            if 'images' in payload_dict:
                image_hashes = [img.get('hash') for img in payload_dict['images'] if img.get('hash')]
            
            # asset_feed_spec contém images[] dentro dele
            if isinstance(afs, dict) and 'images' in afs:
                image_hashes += [img.get('hash') for img in afs['images'] if img.get('hash')]
            
            if not image_hashes and 'object_story_spec' in payload_dict:
                ld = payload_dict['object_story_spec'].get('link_data', {})
                if ld.get('image_hash'):
                    image_hashes = [ld['image_hash']]
                vd = payload_dict['object_story_spec'].get('video_data', {})
                if vd.get('image_hash'):
                    image_hashes.append(vd['image_hash'])

            # Aguardar mídias
            for vid in video_ids:
                self.wait_for_video_ready(vid)
            
            for h in image_hashes:
                self.wait_for_image_ready(h)

            resp = self._post(api_url, data=post_data, timeout=60)
            result = resp.json()

            if 'error' in result:
                error = result['error']
                error_detail = (
                    f"Code: {error.get('code')}, "
                    f"SubCode: {error.get('error_subcode', 'N/A')}, "
                    f"Message: {error.get('message', '?')}, "
                    f"Type: {error.get('type', '?')}, "
                    f"Title: {error.get('error_user_title', 'N/A')}, "
                    f"UserMsg: {error.get('error_user_msg', 'N/A')}"
                )
                print(f"❌ [{label}] API Error Detail: {json.dumps(result, indent=2, ensure_ascii=False)}")
                self._log(f"❌ [{label}] Falha: {error.get('message', '?')} ({error.get('error_user_msg', 'N/A')})")
                return None, error.get('message', 'Unknown error')

            creative_id = result.get('id')
            if creative_id:
                print(f"✅ [{label}] Creative criado: {creative_id}")
            return creative_id, None

        # ===== ESTRATÉGIA 1: asset_feed_spec (Completa com Customização) =====
        def try_complex_creative():
            self._log("📋 Tentando criativo completo (asset_feed_spec)...")
            payload = self._build_creative_payload(
                page_id=page_id,
                feed_media=feed_media,
                stories_media=stories_media,
                link_url=link_url,
                bodies=primary_texts,
                titles=headlines,
                cta_type=cta_type,
                url_tags=url_tags,
                instagram_user_id=instagram_user_id,
                lead_gen_form_id=lead_gen_form_id
            )
            creative_id, error = _post_creative(payload, "complex")
            return creative_id, error

        # ===== ESTRATÉGIA 2: link_data ou video_data (Fallback) =====
        def try_simple_creative():
            self._log("📋 Tentando criativo simples (link_data/video_data) como fallback...")
            
            cta_payload = {
                'type': cta_type,
                'value': {
                    'lead_gen_form_id': lead_gen_form_id
                } if lead_gen_form_id else {
                    'link': link_url
                }
            }

            object_story_spec = {'page_id': page_id}
            
            if feed_media['type'] == 'video':
                # Para vídeo, usamos video_data
                video_payload = {
                    'video_id': feed_media['id'],
                    'message': body_text,
                    'call_to_action': cta_payload,
                    'title': headline_text
                }
                
                # FIX: Instagram EXIGE image_hash ou image_url em video_data
                # Prioridade 1: usar imagem do par (stories_media)
                if stories_media and stories_media['type'] == 'image':
                    video_payload['image_hash'] = stories_media['hash']
                    self._log("🖼️ Usando imagem do Stories como thumbnail para o vídeo de Feed.")
                
                # Prioridade 2: usar thumbnail já extraída durante o upload (do arquivo local do Drive)
                elif feed_media.get('thumb_hash'):
                    video_payload['image_hash'] = feed_media['thumb_hash']
                    self._log("✅ Usando thumbnail extraída durante o upload do vídeo.")
                
                # Prioridade 3: baixar do Drive novamente para extrair thumbnail (evita baixar do Facebook)
                elif feed_media.get('source_url'):
                    self._log("🔍 Extraindo thumbnail do vídeo via link original do Drive...")
                    try:
                        tmp_vid = os.path.join(tempfile.gettempdir(), f"vid_thumb_{int(time.time())}.mp4")
                        if self._download_file(feed_media['source_url'], tmp_vid):
                            try:
                                thumb_hash = self.extract_video_thumbnail(tmp_vid)
                                if thumb_hash:
                                    video_payload['image_hash'] = thumb_hash
                                    self._log("✅ Thumbnail gerada do link original do Drive.")
                                else:
                                    self._log("⚠️ ffmpeg não conseguiu extrair thumbnail do vídeo.")
                            finally:
                                if os.path.exists(tmp_vid):
                                    os.unlink(tmp_vid)
                                    self._log("🗑️ Arquivo temporário de thumbnail deletado.")
                    except Exception as te:
                        self._log(f"⚠️ Erro ao extrair thumbnail via Drive: {te}")
                
                else:
                    self._log("⚠️ Sem thumbnail disponível. Criativo pode ser rejeitado pelo Instagram.")
                
                object_story_spec['video_data'] = video_payload
            else:
                # Para imagem, usamos link_data
                object_story_spec['link_data'] = {
                    'link': link_url,
                    'message': body_text,
                    'name': headline_text,
                    'image_hash': feed_media['hash'],
                    'call_to_action': cta_payload
                }
            
            if instagram_user_id:
                object_story_spec['instagram_user_id'] = instagram_user_id

            payload = {'object_story_spec': object_story_spec}
            if url_tags:
                payload['url_tags'] = url_tags

            # Tentar com IG
            creative_id, error = _post_creative(payload, "simple+ig")
            
            # Se IG falhou, tenta sem
            if not creative_id and instagram_user_id and 'instagram' in (error or '').lower():
                self._log("⚠️ Removendo instagram_user_id e tentando novamente...")
                del object_story_spec['instagram_user_id']
                creative_id, error = _post_creative(payload, "simple-ig")

            return creative_id, error

        def _do():
            # Tentar Complexo primeiro para manter Stories 9:16
            cid, err = try_complex_creative()
            if cid: return cid
            
            # Se falhou, tenta Simples
            cid, err = try_simple_creative()
            if cid: return cid
            
            raise Exception(f"Criação de criativo falhou em todas as estratégias. Último erro: {err}")

        creative_id = self._with_retry("Criar AdCreative", _do)
        self._log(f"✅ AdCreative criado (ID: {creative_id})")
        return creative_id

    def _build_creative_payload(self, page_id, feed_media, stories_media,
                                link_url, bodies, titles, cta_type, url_tags, instagram_user_id=None, lead_gen_form_id=None):
        """Monta o payload completo para POST /adcreatives."""

        # Normalize: convert plain strings to {"text": "..."} format
        def to_text_list(items, fallback=' '):
            if not items:
                return [{'text': fallback}]
            return [{'text': item} if isinstance(item, str) else item for item in items]

        # Labels
        FEED_LABEL = "feed_creative"
        STORY_LABEL = "story_creative"

        # Build images/videos arrays
        images = []
        videos = []
        
        def add_media(media, label):
            if media['type'] == 'image':
                images.append({'hash': media['hash'], 'adlabels': [{'name': label}]})
            elif media['type'] == 'video':
                # NOTA: asset_feed_spec NÃO aceita image_hash dentro de videos[]
                # A Meta gera thumbnails automaticamente para vídeos nesse formato
                video_data = {'video_id': media['id'], 'adlabels': [{'name': label}]}
                videos.append(video_data)

        add_media(feed_media, FEED_LABEL)
        add_media(stories_media, STORY_LABEL)

        # Build customization rules
        feed_rule = {
            'customization_spec': {
                'publisher_platforms': ['facebook', 'instagram'],
                'facebook_positions': ['feed', 'marketplace', 'video_feeds', 'search'],
                'instagram_positions': ['stream', 'explore', 'profile_feed'],
            },
        }
        stories_rule = {
            'customization_spec': {
                'publisher_platforms': ['facebook', 'instagram'],
                'facebook_positions': ['story'],
                'instagram_positions': ['story', 'reels'],
            },
        }

        # Match label type to media type
        if feed_media['type'] == 'image':
            feed_rule['image_label'] = {'name': FEED_LABEL}
        else:
            feed_rule['video_label'] = {'name': FEED_LABEL}

        if stories_media['type'] == 'image':
            stories_rule['image_label'] = {'name': STORY_LABEL}
        else:
            stories_rule['video_label'] = {'name': STORY_LABEL}

        link_url_payload = {'website_url': link_url}
        if lead_gen_form_id:
            link_url_payload['lead_gen_form_id'] = lead_gen_form_id
            # Para Lead Ads, website_url deve ser a URL da página ou omitido em alguns contextos
            # Mas na Graph API v18+, website_url é aceito como destino opcional
            if '//' in link_url:
                link_url_payload['display_url'] = link_url.split('//')[1].split('/')[0]

        asset_feed_spec = {
            'bodies': to_text_list(bodies),
            'titles': to_text_list(titles),
            'call_to_action_types': [cta_type],
            'link_urls': [link_url_payload],
            'asset_customization_rules': [feed_rule, stories_rule],
        }
        
        # Adicionar descrições apenas se houver algo para não poluir
        asset_feed_spec['descriptions'] = [{'text': ' '}]

        # Definir formatos e mídias
        formats = []
        if images: 
            formats.append('SINGLE_IMAGE')
            asset_feed_spec['images'] = images
        if videos: 
            formats.append('SINGLE_VIDEO')
            asset_feed_spec['videos'] = videos
        
        # Se for misto, a Meta geralmente aceita o primeiro ou espera ambos no ad_formats
        asset_feed_spec['ad_formats'] = formats if formats else ['SINGLE_IMAGE']

        object_story_spec = {'page_id': page_id}
        if instagram_user_id:
            object_story_spec['instagram_user_id'] = instagram_user_id

        payload = {
            'asset_feed_spec': asset_feed_spec,
            'object_story_spec': object_story_spec,
            'degrees_of_freedom_spec': {
                'creative_features_spec': {
                    # Desativados por solicitação (2026-02-18):
                    # "Melhorias no texto" = text_optimizations
                    # "Aprimorar CTA"      = enhance_cta
                    'text_optimizations': {'enroll_status': 'OPT_OUT'},
                    'enhance_cta': {'enroll_status': 'OPT_OUT'},
                    # Os demais (image_template, image_touchups, video_auto_crop, inline_comment)
                    # ficam sem especificação = comportamento padrão da Meta
                },
            },
        }
        if url_tags:
            payload['url_tags'] = url_tags

        return payload

    # ======================== CREATIVE CARROSSEL (CHILD ATTACHMENTS) ========================

    def create_carousel_creative(self, page_id, cards, link_url_fallback,
                                  primary_texts, headlines, cta_type,
                                  instagram_user_id=None, url_tags='',
                                  lead_gen_form_id=None):
        """
        Cria AdCreative de Carrossel (link_data.child_attachments).

        cards: lista ordenada de dicts:
            [{'media': {...upload_media result...}, 'link': 'url opcional'}]
          A ORDEM da lista É a ordem final dos cards no anúncio.

        IMPORTANTE: Todos os aprimoramentos de carrossel ficam DESATIVADOS por padrão:
          - multi_share_optimized: False  → desliga "melhor card primeiro"
          - multi_share_end_card: False   → desliga o card automático do Facebook no final
          - text_optimizations / enhance_cta: OPT_OUT
        """
        import json

        if not cards:
            raise ValueError("Carrossel precisa de pelo menos 1 card.")
        if len(cards) < 2:
            raise ValueError("Carrossel exige no mínimo 2 cards.")
        if len(cards) > 10:
            raise ValueError("Carrossel aceita no máximo 10 cards (Meta limit).")

        self._log(f"🎠 Criando AdCreative de Carrossel ({len(cards)} cards, ordem preservada)...")

        # Normalizar textos globais (herdados)
        body_text = primary_texts[0] if primary_texts else "Check this out!"
        if isinstance(body_text, dict):
            body_text = body_text.get('text', ' ')
        headline_text = headlines[0] if headlines else "Limited Offer"
        if isinstance(headline_text, dict):
            headline_text = headline_text.get('text', ' ')

        # Montar child_attachments na ORDEM RECEBIDA
        child_attachments = []
        for idx, card in enumerate(cards):
            media = card.get('media') or {}
            card_link = card.get('link') or link_url_fallback
            if not card_link:
                raise ValueError(f"Card #{idx+1} sem link (nem global nem por card).")

            att = {
                'link': card_link,
                'name': headline_text,  # herda do global; Meta exige algum texto no name
            }

            m_type = media.get('type')
            if m_type == 'image':
                if not media.get('hash'):
                    raise ValueError(f"Card #{idx+1} (imagem) sem image_hash após upload.")
                att['image_hash'] = media['hash']
            elif m_type == 'video':
                if not media.get('id'):
                    raise ValueError(f"Card #{idx+1} (vídeo) sem video_id após upload.")
                att['video_id'] = media['id']
                # Vídeo precisa de thumbnail — usa a extraída localmente se houver
                if media.get('thumb_hash'):
                    att['image_hash'] = media['thumb_hash']
            else:
                raise ValueError(f"Card #{idx+1} com tipo de mídia desconhecido: {m_type}")

            child_attachments.append(att)

        # CTA aplicado ao anúncio (nível link_data, não por card — comportamento padrão quando não se sobreescreve por card)
        cta_payload = {
            'type': cta_type,
            'value': ({'lead_gen_form_id': lead_gen_form_id}
                      if lead_gen_form_id else {'link': link_url_fallback})
        }

        link_data = {
            'link': link_url_fallback,
            'message': body_text,
            'name': headline_text,
            'child_attachments': child_attachments,
            'call_to_action': cta_payload,
            # ⬇️⬇️ DESLIGA OS APRIMORAMENTOS DE CARROSSEL ⬇️⬇️
            'multi_share_optimized': False,   # ordem fixa, sem "melhor card primeiro"
            'multi_share_end_card': False,    # sem card automático do Facebook no final
        }

        object_story_spec = {
            'page_id': page_id,
            'link_data': link_data,
        }
        if instagram_user_id:
            object_story_spec['instagram_user_id'] = instagram_user_id

        payload = {
            'object_story_spec': object_story_spec,
            # Opt-out das "Melhorias criativas" automáticas da Meta
            'degrees_of_freedom_spec': {
                'creative_features_spec': {
                    'text_optimizations': {'enroll_status': 'OPT_OUT'},
                    'enhance_cta': {'enroll_status': 'OPT_OUT'},
                },
            },
        }
        if url_tags:
            payload['url_tags'] = url_tags

        # POST → /adcreatives
        api_url = f"{GRAPH_BASE}/{self.account_id}/adcreatives"

        def _do():
            # Aguardar mídias ficarem prontas (todas)
            for att in child_attachments:
                if att.get('video_id'):
                    self.wait_for_video_ready(att['video_id'])
                if att.get('image_hash'):
                    self.wait_for_image_ready(att['image_hash'])

            post_data = {'access_token': self.access_token}
            for k, v in payload.items():
                post_data[k] = json.dumps(v) if isinstance(v, (dict, list)) else v

            resp = self._post(api_url, data=post_data, timeout=60)
            result = resp.json()

            if 'error' in result:
                error = result['error']
                error_detail = (
                    f"Code: {error.get('code')}, "
                    f"SubCode: {error.get('error_subcode', 'N/A')}, "
                    f"Message: {error.get('message', '?')}, "
                    f"UserMsg: {error.get('error_user_msg', 'N/A')}"
                )
                print(f"❌ [carousel] API Error: {json.dumps(result, indent=2, ensure_ascii=False)}")
                self._log(f"❌ [carousel] Falha: {error.get('message', '?')} ({error.get('error_user_msg', 'N/A')})")
                raise Exception(f"Criação de carrossel falhou: {error_detail}")

            cid = result.get('id')
            if not cid:
                raise Exception(f"Carrossel criado mas sem ID retornado: {result}")
            return cid

        creative_id = self._with_retry("Criar AdCreative Carrossel", _do)
        self._log(f"✅ AdCreative Carrossel criado (ID: {creative_id}, {len(cards)} cards ordenados)")
        return creative_id

    # ======================== CRIAR AD (PAUSADO) ========================

    def create_ad(self, adset_id, creative_id, ad_name, pixel_id=None, ad_status='PAUSED'):
        """Cria um Ad via REST API direta. Status padrão: PAUSED."""
        status_label = ad_status.upper() if ad_status in ('ACTIVE', 'PAUSED') else 'PAUSED'
        self._log(f"📌 Criando Ad '{ad_name}' (status: {status_label})...")

        def _do():
            import json
            url = f"{GRAPH_BASE}/{self.account_id}/ads"

            # creative_id DEVE ser número (int), não string
            try:
                cid = int(creative_id)
            except (ValueError, TypeError):
                cid = creative_id

            post_data = {
                'access_token': self.access_token,
                'name': ad_name,
                'adset_id': adset_id,
                'creative': json.dumps({'creative_id': cid}),
                'status': status_label,
            }

            if pixel_id:
                post_data['tracking_specs'] = json.dumps([
                    {'action.type': 'offsite_conversion', 'fb_pixel': [pixel_id]}
                ])

            self._log(f"   → adset_id={adset_id}, creative_id={cid}, pixel_id={pixel_id}")
            
            # Log completo dos params (sem access_token)
            debug_data = {k: v for k, v in post_data.items() if k != 'access_token'}
            print(f"🔍 [create_ad] Params enviados: {json.dumps(debug_data, indent=2)}")
            
            resp = self._post(url, data=post_data, timeout=60).json()
            print(f"🔍 [create_ad] Resposta completa: {json.dumps(resp, indent=2, ensure_ascii=False)}")

            if 'error' in resp:
                error = resp['error']
                error_detail = (
                    f"Code: {error.get('code')}, "
                    f"SubCode: {error.get('error_subcode', 'N/A')}, "
                    f"Message: {error.get('message', '?')}, "
                    f"Type: {error.get('type', '?')}, "
                    f"UserMsg: {error.get('error_user_msg', 'N/A')}"
                )
                self._log(f"❌ [create_ad] {error_detail}")
                raise Exception(f"Ad falhou: {error.get('message', 'Unknown')}")

            ad_id = resp.get('id')
            if not ad_id:
                raise Exception(f"Ad criado mas sem ID: {resp}")
            return ad_id

        ad_id = self._with_retry(f"Criar Ad '{ad_name}'", _do)
        self._log(f"✅ Ad '{ad_name}' criado com sucesso (ID: {ad_id}) — {status_label}")
        return ad_id

    # ======================== DUPLICAR AD SET ========================

    def duplicate_adset(self, source_adset_id, new_name=None, adset_status='PAUSED',
                        excluded_countries=None, compliance_advertiser=None, compliance_payer=None,
                        start_time=None):
        """Duplica um Ad Set existente. Retorna o ID do novo Ad Set.

        excluded_countries:   lista de códigos ISO a excluir da segmentação (ex: ['TW']).
        compliance_advertiser: nome do anunciante para transparência de anúncios.
        compliance_payer:      nome do pagador (se diferente do anunciante).
        """
        adset_status = adset_status.upper() if adset_status in ('ACTIVE', 'PAUSED') else 'PAUSED'
        extra = f" | excluindo: {excluded_countries}" if excluded_countries else ""
        self._log(f"📋 Duplicando Ad Set {source_adset_id} (status: {adset_status}{extra})...")

        # Caminho manual SÓ para casos que create_copy não suporta nativamente:
        #   - Geo-exclusão (precisa reescrever targeting)
        #   - Compliance de transparência (Taiwan, etc.)
        # start_time NÃO precisa do manual: create_copy + PATCH posterior funciona, pois:
        #   - A cópia é criada PAUSED e zero impressões
        #   - Meta permite atualizar start_time de adset paused que ainda não entregou
        if excluded_countries or compliance_advertiser:
            reason = []
            if excluded_countries:    reason.append(f"geo-exclusão: {excluded_countries}")
            if compliance_advertiser: reason.append(f"compliance: {compliance_advertiser}")
            self._log(f"🔧 Criando manualmente ({', '.join(reason)})...")
            adset_id = self._manual_duplicate_adset(
                source_adset_id, new_name,
                adset_status=adset_status,
                excluded_countries=excluded_countries,
                compliance_advertiser=compliance_advertiser,
                compliance_payer=compliance_payer,
                start_time=start_time,
            )
            self._log(f"✅ Ad Set duplicado (novo ID: {adset_id})")
            return adset_id

        def _do():
            source = AdSet(source_adset_id)
            params = {
                'deep_copy': False,
                'status_option': 'PAUSED',  # sempre cria pausado; ajustamos depois
            }
            if not new_name:
                params['rename_options'] = {
                    'rename_suffix': f' - Cópia {int(time.time())}',
                }

            try:
                result = source.create_copy(params=params)
                copied_id = result.get('copied_adset_id') or result.get('id')
            except Exception as copy_err:
                err_str = str(copy_err)
                # Fallback 1: erro location_types → cria manualmente
                if '1870199' in err_str or 'location_types' in err_str:
                    self._log("⚠️ Erro location_types na cópia. Criando manualmente...")
                    copied_id = self._manual_duplicate_adset(
                        source_adset_id, new_name, adset_status=adset_status)
                    return copied_id
                # Fallback 2: erro de compliance geográfica → propaga como GeoComplianceError
                country_code, country_name = _detect_geo_compliance_error(err_str)
                if country_code:
                    self._log(f"⚠️ Erro de conformidade para {country_name} ({country_code})")
                    raise GeoComplianceError(country_code, country_name, err_str)
                raise

            # Definir status final + renomear
            if copied_id:
                try:
                    # PATCH 1: status + nome — crítico, mantido separado do start_time
                    # (misturar start_time aqui causa falha da Meta que cancela o nome também)
                    update_data = {
                        'status': adset_status,
                        'access_token': self.access_token
                    }
                    if new_name:
                        update_data['name'] = new_name

                    url = f"{GRAPH_BASE}/{copied_id}"
                    resp = self._post(url, data=update_data, timeout=30).json()
                    if 'error' in resp:
                        self._log(f"⚠️ Falha ao atualizar Ad Set: {resp['error'].get('message')}")
                    else:
                        self._log(f"✅ Ad Set configurado: {adset_status}{' / ' + new_name if new_name else ''}")

                    # PATCH 2: start_time — opcional, request separado para não impactar nome.
                    # A cópia herda start_time do original. A Meta permite atualizar
                    # apenas se o adset não tiver entregado (caso da nossa cópia paused).
                    # Estratégia: tenta ISO 8601 → se falhar, tenta Unix timestamp.
                    # Também limpa end_time da cópia para evitar conflito (se end < new_start).
                    if start_time:
                        iso_str = _parse_start_time(start_time)
                        if iso_str:
                            # Converte ISO de volta pra Unix como fallback
                            try:
                                from datetime import datetime as _dt
                                _epoch = int(_dt.strptime(iso_str, '%Y-%m-%dT%H:%M:%S%z').timestamp())
                            except Exception:
                                _epoch = None

                            def _patch_start_time(payload_value, label):
                                payload = {
                                    'start_time': payload_value,
                                    'end_time': '',  # limpa end_time herdado para evitar conflito
                                    'access_token': self.access_token,
                                }
                                r2 = self._post(url, data=payload, timeout=30).json()
                                if 'error' in r2:
                                    err = r2['error']
                                    detalhe = err.get('error_user_msg') or err.get('message') or 'sem detalhe'
                                    self._log(f"⚠️ PATCH start_time ({label}) rejeitado: {detalhe} (subcode={err.get('error_subcode')}, fbtrace={err.get('fbtrace_id')})")
                                    return False
                                return True

                            ok = _patch_start_time(iso_str, 'ISO 8601')
                            if not ok and _epoch:
                                self._log(f"🔁 Tentando fallback com Unix timestamp...")
                                ok = _patch_start_time(_epoch, 'Unix epoch')
                            if ok:
                                self._log(f"📅 Data de início configurada: {start_time} (BRT)")
                            else:
                                self._log(f"⚠️ Não foi possível aplicar a data de início ao conjunto {copied_id}. Conjunto criado normalmente — ajuste manual no Ads Manager se necessário.")
                except Exception as e:
                    self._log(f"⚠️ Erro ao atualizar Ad Set: {e}")

            return copied_id

        adset_id = self._with_retry(f"Duplicar Ad Set", _do)
        self._log(f"✅ Ad Set duplicado (novo ID: {adset_id})")
        return adset_id

    def _manual_duplicate_adset(self, source_adset_id, new_name=None,
                                adset_status='PAUSED', excluded_countries=None,
                                compliance_advertiser=None, compliance_payer=None,
                                start_time=None):
        """Cria um novo Ad Set copiando configs do original.
        Usado como fallback para location_types, geo-exclusão e compliance de transparência.

        excluded_countries:   lista de códigos ISO (ex: ['TW']). Remove restrições de país
                              do targeting original e adiciona como excluded_geo_locations.
        compliance_advertiser: nome do anunciante para transparência de anúncios (Meta Taiwan etc.).
        compliance_payer:      nome do pagador (se diferente do anunciante).
        """
        import json as _json

        # Ler config completa do original
        fields_to_read = [
            'name', 'campaign_id', 'daily_budget', 'lifetime_budget',
            'bid_amount', 'bid_strategy', 'billing_event',
            'optimization_goal', 'targeting', 'promoted_object',
            'start_time', 'end_time', 'attribution_spec',
            'destination_type',
        ]
        url = f"{GRAPH_BASE}/{source_adset_id}"
        resp = self._get(url, params={
            'fields': ','.join(fields_to_read),
            'access_token': self.access_token
        }, timeout=30).json()

        if 'error' in resp:
            err = resp['error']
            self._log(f"❌ [GET adset original] msg='{err.get('message')}' code={err.get('code')} subcode={err.get('error_subcode')} user_msg='{err.get('error_user_msg')}' user_title='{err.get('error_user_title')}' fbtrace={err.get('fbtrace_id')}")
            raise Exception(f"Erro ao ler Ad Set original: {err.get('message')}")

        # Log do que veio do original (debug)
        _campos_lidos = sorted([k for k in resp.keys() if k != 'access_token'])
        self._log(f"🔍 Campos lidos do conjunto modelo: {_campos_lidos}")

        # Processar targeting
        targeting = resp.get('targeting', {})
        geo = targeting.get('geo_locations', {})

        # Sempre remove location_types (causa erros na API)
        if 'location_types' in geo:
            del geo['location_types']
            self._log("🔧 Removido location_types do targeting")

        if excluded_countries:
            # Modo geo-exclusão: remove restrição de países específicos → targeting mundial
            # mantendo apenas exclusões. A Meta interpreta ausência de geo_locations.countries
            # + presença de excluded_geo_locations como "todo mundo exceto X".
            if 'countries' in geo:
                original_countries = geo.pop('countries')
                self._log(f"🌍 Removido targeting de países original ({original_countries}) → mundial")
            if 'regions' in geo:
                del geo['regions']
            if 'cities' in geo:
                del geo['cities']

            # Garante que há ao menos um campo em geo_locations (obrigatório pela API)
            if not geo:
                geo['location_types'] = ['home']  # Meta aceita este valor mínimo
            targeting['geo_locations'] = geo

            # Adiciona exclusão dos países problemáticos
            existing_excl = targeting.get('excluded_geo_locations', {})
            excl_countries = list(set(existing_excl.get('countries', []) + excluded_countries))
            existing_excl['countries'] = excl_countries
            targeting['excluded_geo_locations'] = existing_excl
            self._log(f"🚫 Países excluídos da segmentação: {excl_countries}")

        # Montar params do novo ad set
        create_params = {
            'campaign_id': resp['campaign_id'],
            'name': new_name or f"{resp.get('name', 'Conjunto')} - Cópia {int(time.time())}",
            'status': adset_status,
            'targeting': _json.dumps(targeting),
            'billing_event': resp.get('billing_event', 'IMPRESSIONS'),
            'optimization_goal': resp.get('optimization_goal', 'OFFSITE_CONVERSIONS'),
            'access_token': self.access_token,
        }

        # Transparência dos anúncios (obrigatório em alguns países como Taiwan)
        if compliance_advertiser:
            compliance_section = {'advertiser_name': compliance_advertiser}
            if compliance_payer:
                compliance_section['payer_name'] = compliance_payer
            create_params['compliance_section'] = _json.dumps(compliance_section)
            self._log(f"📋 Compliance: anunciante={compliance_advertiser}" +
                      (f", pagador={compliance_payer}" if compliance_payer else ""))

        # Copiar campos opcionais
        if resp.get('daily_budget'):
            create_params['daily_budget'] = resp['daily_budget']
        if resp.get('lifetime_budget'):
            create_params['lifetime_budget'] = resp['lifetime_budget']
        if resp.get('bid_amount'):
            create_params['bid_amount'] = resp['bid_amount']
        if resp.get('bid_strategy'):
            create_params['bid_strategy'] = resp['bid_strategy']
        if resp.get('promoted_object'):
            create_params['promoted_object'] = _json.dumps(resp['promoted_object'])
        if resp.get('attribution_spec'):
            create_params['attribution_spec'] = _json.dumps(resp['attribution_spec'])
        if resp.get('destination_type'):
            create_params['destination_type'] = resp['destination_type']
        # start_time: guarda separado para poder tentar sem ele em caso de rejeição
        _start_ts = None
        if start_time:
            _start_ts = _parse_start_time(start_time)
            if _start_ts:
                create_params['start_time'] = _start_ts

        # Log dos parâmetros que vão pra Meta (sanitiza access_token)
        _safe_params = {k: v for k, v in create_params.items() if k != 'access_token'}
        # Encurta strings longas pra não poluir
        _safe_log = {}
        for k, v in _safe_params.items():
            sv = str(v)
            _safe_log[k] = sv if len(sv) <= 200 else sv[:200] + f'... [+{len(sv)-200} chars]'
        self._log(f"📤 [create_adset] params: {_safe_log}")

        # Criar novo ad set — com fallback sem start_time se a Meta rejeitar
        create_url = f"{GRAPH_BASE}/{self.account.get_id()}/adsets"
        create_resp = self._post(create_url, data=create_params, timeout=60).json()

        def _log_meta_err(prefix, err):
            self._log(f"❌ [{prefix}] msg='{err.get('message')}' code={err.get('code')} subcode={err.get('error_subcode')} type={err.get('type')}")
            if err.get('error_user_msg'):  self._log(f"   ↳ user_msg: {err.get('error_user_msg')}")
            if err.get('error_user_title'): self._log(f"   ↳ user_title: {err.get('error_user_title')}")
            if err.get('error_data'):       self._log(f"   ↳ error_data: {err.get('error_data')}")
            if err.get('fbtrace_id'):       self._log(f"   ↳ fbtrace_id: {err.get('fbtrace_id')}")

        if 'error' in create_resp:
            _log_meta_err('create_adset (tentativa 1)', create_resp['error'])
            # Se falhou e havia start_time, tenta novamente sem ele
            if _start_ts and 'start_time' in create_params:
                self._log(f"⚠️ Criação com start_time falhou — retentando sem data de início")
                del create_params['start_time']
                create_resp = self._post(create_url, data=create_params, timeout=60).json()
                if 'error' in create_resp:
                    _log_meta_err('create_adset (tentativa 2 sem start_time)', create_resp['error'])
            if 'error' in create_resp:
                err = create_resp['error']
                detalhe = err.get('error_user_msg') or err.get('message') or 'sem detalhe'
                raise Exception(f"Erro ao criar Ad Set: {detalhe} (subcode={err.get('error_subcode')}, fbtrace={err.get('fbtrace_id')})")

        new_id = create_resp.get('id')
        self._log(f"✅ Ad Set criado manualmente: {new_id}")

        # start_time via PATCH separado (caso não tenha sido incluído no create)
        if new_id and _start_ts and 'start_time' not in create_params:
            try:
                url2 = f"{GRAPH_BASE}/{new_id}"
                r2 = self._post(url2, data={
                    'start_time': _start_ts,
                    'access_token': self.access_token
                }, timeout=30).json()
                if 'error' in r2:
                    self._log(f"⚠️ Data de início não aceita: {r2['error'].get('message')}")
                else:
                    self._log(f"📅 Data de início configurada: {start_time} (BRT)")
            except Exception:
                pass

        return new_id

    # ======================== PROCESSAR FILA ========================

    def process_queue(self, queue_items, global_config, adset_id):
        """
        Processa a fila completa de uploads.

        queue_items: lista de dicts com {ad_name, feed_file_path, stories_file_path}
        global_config: dict com {url, utms, cta, textos, titulos, page_id}
        adset_id: ID do conjunto de anúncios destino

        Retorna lista de resultados: [{ad_name, success, ad_id, error}]
        """
        results = []
        total = len(queue_items)
        self._log(f"🚀 Lote iniciado — {total} anúncio(s) na fila")

        for i, item in enumerate(queue_items, 1):
            ad_name = item.get('ad_name', f'Ad {i}')
            self._log(f"\n{'='*40}")
            self._log(f"📦 Processando {i}/{total}: \"{ad_name}\"")

            try:
                # Upload feed media
                feed_media = None
                if item.get('feed_file_path'):
                    feed_media = self.upload_media(item['feed_file_path'])
                    self.smart_delay()

                # Upload stories media
                stories_media = None
                if item.get('stories_file_path'):
                    stories_media = self.upload_media(item['stories_file_path'])
                    self.smart_delay()

                # Create creative
                creative_id = self.create_creative_with_placements(
                    page_id=global_config.get('page_id'),
                    feed_media=feed_media,
                    stories_media=stories_media,
                    link_url=global_config['url'],
                    primary_texts=global_config.get('textos', []),
                    headlines=global_config.get('titulos', []),
                    cta_type=global_config.get('cta', 'LEARN_MORE'),
                    instagram_user_id=global_config.get('instagram_actor_id'), # Mapeia do front que ainda envia este nome
                    url_tags=global_config.get('utms', ''),
                    lead_gen_form_id=global_config.get('lead_gen_form_id'),
                )
                self.smart_delay()

                # Create ad (PAUSED)
                ad_id = self.create_ad(adset_id, creative_id, ad_name, pixel_id=global_config.get('pixel_id'))

                results.append({
                    'ad_name': ad_name,
                    'success': True,
                    'ad_id': ad_id,
                    'error': None,
                })

            except Exception as e:
                self._log(f"❌ Erro fatal ao processar '{ad_name}': {str(e)[:200]}")
                results.append({
                    'ad_name': ad_name,
                    'success': False,
                    'ad_id': None,
                    'error': str(e),
                })

            # Delay between ads
            if i < total:
                self.smart_delay()

        # Summary
        ok = sum(1 for r in results if r['success'])
        fail = sum(1 for r in results if not r['success'])
        self._log(f"\n{'='*40}")
        self._log(f"🏁 Lote concluído: {ok} ✅ sucesso, {fail} ❌ erro(s)")

        return results
