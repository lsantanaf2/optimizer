from flask import Blueprint, jsonify, render_template, request, session, redirect, url_for
import os



optimization_bp = Blueprint('optimization', __name__)

APP_ID = os.getenv('APP_ID')
APP_SECRET = os.getenv('APP_SECRET')

def _get_date_params():
    """Extrai parâmetros de data da request: date_preset OU since/until."""
    since = request.args.get('since')
    until = request.args.get('until')
    date_preset = request.args.get('date_preset', 'today')
    return date_preset, since, until

@optimization_bp.before_request
def _teto_do_periodo():
    """Período personalizado acima do teto não chega na Meta (aba Otimizar)."""
    if request.endpoint in ('optimization.api_campaigns', 'optimization.api_adsets',
                            'optimization.api_ads'):
        from modules.meta_client import periodo_invalido
        erro = periodo_invalido(request.args.get('since'), request.args.get('until'))
        if erro:
            return jsonify({"success": False, "error": erro}), 400


@optimization_bp.route('/account/<account_id>/otimizar')
def otimizar_campanhas(account_id):
    from app import obter_token
    token = obter_token()
    if not token:
        return redirect(url_for('pagina_login'))
    from modules.account_settings import usar_conta
    usar_conta(account_id)
    return render_template('optimizer.html', account_id=account_id)

# ======================== DATA ENDPOINTS ========================

@optimization_bp.route('/api/account/<account_id>/campaigns')
def api_campaigns(account_id):
    from app import obter_token
    from meta_api import MetaUploader

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401

    date_preset, since, until = _get_date_params()

    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        data = uploader.get_campaigns_list(date_preset=date_preset, since=since, until=until)
        return jsonify({"success": True, "data": data})
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500

@optimization_bp.route('/api/account/<account_id>/adsets')
def api_adsets(account_id):
    from app import obter_token
    from meta_api import MetaUploader

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401

    campaign_ids = request.args.get('campaign_ids', '')
    ids_list = [cid.strip() for cid in campaign_ids.split(',') if cid.strip()] if campaign_ids else []
    date_preset, since, until = _get_date_params()

    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        if ids_list:
            data = uploader.get_adsets_list(ids_list, date_preset=date_preset, since=since, until=until)
        else:
            # Sem filtro: buscar todas as campanhas ativas primeiro, depois adsets
            camps = uploader.get_campaigns_list(date_preset=date_preset, since=since, until=until)
            camp_ids = [c['id'] for c in camps]
            data = uploader.get_adsets_list(camp_ids, date_preset=date_preset, since=since, until=until) if camp_ids else []
        return jsonify({"success": True, "data": data})
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500

@optimization_bp.route('/api/account/<account_id>/ads')
def api_ads(account_id):
    from app import obter_token
    from meta_api import MetaUploader

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401

    adset_ids = request.args.get('adset_ids', '')
    ids_list = [aid.strip() for aid in adset_ids.split(',') if aid.strip()] if adset_ids else []
    date_preset, since, until = _get_date_params()

    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        if ids_list:
            data = uploader.get_ads_list(ids_list, date_preset=date_preset, since=since, until=until)
        else:
            # Sem filtro: buscar campanhas -> adsets -> ads
            camps = uploader.get_campaigns_list(date_preset=date_preset, since=since, until=until)
            camp_ids = [c['id'] for c in camps]
            if camp_ids:
                adsets = uploader.get_adsets_list(camp_ids, date_preset=date_preset, since=since, until=until)
                adset_id_list = [a['id'] for a in adsets]
                data = uploader.get_ads_list(adset_id_list, date_preset=date_preset, since=since, until=until) if adset_id_list else []
            else:
                data = []
        return jsonify({"success": True, "data": data})
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500

# ======================== ACTION ENDPOINTS ========================

@optimization_bp.route('/api/account/<account_id>/entity/status', methods=['POST'])
def api_entity_status(account_id):
    from app import obter_token
    from meta_api import MetaUploader

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401

    data = request.get_json()
    if not data:
        return jsonify({"success": False, "error": "JSON inválido"}), 400

    entity_id = data.get('entity_id')
    entity_type = data.get('entity_type', 'unknown')
    new_status = data.get('status')

    if not entity_id or not new_status:
        return jsonify({"success": False, "error": "entity_id e status são obrigatórios"}), 400

    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        result = uploader.update_entity_status(entity_id, entity_type, new_status)
        return jsonify(result)
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500

@optimization_bp.route('/api/account/<account_id>/entity/budget', methods=['POST'])
def api_entity_budget(account_id):
    from app import obter_token
    from meta_api import MetaUploader

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401

    data = request.get_json()
    if not data:
        return jsonify({"success": False, "error": "JSON inválido"}), 400

    entity_id = data.get('entity_id')
    entity_type = data.get('entity_type', 'unknown')
    daily_budget = data.get('daily_budget')

    if not entity_id or daily_budget is None:
        return jsonify({"success": False, "error": "entity_id e daily_budget são obrigatórios"}), 400

    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        result = uploader.update_budget(entity_id, entity_type, daily_budget)
        return jsonify(result)
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500


@optimization_bp.route('/api/account/<account_id>/entity/budget-batch', methods=['POST'])
def api_entity_budget_batch(account_id):
    """Publica várias alterações de verba de uma vez via Graph Batch API
    (até 50 operações por request HTTP — recomendação do manual da Meta)."""
    from app import obter_token
    from meta_api import MetaUploader

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401

    data = request.get_json()
    changes = (data or {}).get('changes') or []
    if not changes:
        return jsonify({"success": False, "error": "Nenhuma alteração enviada"}), 400

    # Validação de cada item antes de tocar a Meta
    for ch in changes:
        if not ch.get('entity_id') or ch.get('daily_budget') is None:
            return jsonify({"success": False,
                            "error": "Cada item precisa de entity_id e daily_budget"}), 400
        try:
            if float(ch['daily_budget']) <= 0:
                return jsonify({"success": False,
                                "error": f"Verba inválida para {ch['entity_id']}"}), 400
        except (TypeError, ValueError):
            return jsonify({"success": False,
                            "error": f"Verba inválida para {ch['entity_id']}"}), 400

    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        result = uploader.update_budgets_batch(changes)
        return jsonify(result)
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500

# ======================== TURBINADA ========================

@optimization_bp.route('/account/<account_id>/turbinada')
def turbinada_page(account_id):
    from app import obter_token
    token = obter_token()
    if not token:
        return redirect(url_for('pagina_login'))
    from modules.account_settings import usar_conta
    usar_conta(account_id)

    # Buscar CAC máximo salvo no banco
    cac_max = 150  # fallback padrão
    custos_max = {}  # custo máximo dos outros resultados: {'conversas': 5.0}
    account_name = None
    user_id = session.get('user_id')
    if user_id:
        try:
            from modules.account_settings import get_settings_for_setup
            settings = get_settings_for_setup(user_id, account_id)
            if settings.get('cac_target_value'):
                cac_max = settings['cac_target_value']
            custos_max = (settings.get('saved_assets') or {}).get('custo_max') or {}
        except Exception:
            pass

        # Nome da conta de anúncios (para o título da aba do navegador)
        try:
            from modules.account_settings import list_imported_accounts
            clean = str(account_id).replace('act_', '')
            for a in list_imported_accounts(user_id):
                if str(a.get('meta_account_id')) == clean:
                    account_name = a.get('account_name') or None
                    break
        except Exception:
            pass

    return render_template('turbinada.html', account_id=account_id, cac_max=cac_max, account_name=account_name,
                           custos_max=custos_max)


@optimization_bp.route('/api/account/<account_id>/turbinada/custo-max', methods=['POST'])
def api_turbinada_custo_max(account_id):
    """Salva o custo máximo de um tipo de resultado. Vazio apaga."""
    import math
    import re
    from modules.account_settings import save_custo_max
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({"success": False, "error": "Não autenticado"}), 401
    dados = request.get_json(silent=True) or {}
    tipo = str(dados.get('tipo') or '')
    if not re.fullmatch(r'[a-z]{2,20}|outro:[\w.:-]{1,120}', tipo) or tipo in ('vendas', 'misto'):
        return jsonify({"success": False, "error": "Tipo de resultado inválido"}), 400
    valor = dados.get('valor')
    if valor in (None, ''):
        valor = None
    else:
        try:
            valor = round(float(valor), 2)
        except (TypeError, ValueError):
            valor = 0
        if not math.isfinite(valor) or not 0 < valor < 1e6:
            return jsonify({"success": False, "error": "Custo máximo inválido"}), 400
    ok = save_custo_max(user_id, account_id, tipo, valor)
    return jsonify({"success": ok, **({} if ok else {"error": "Não foi possível salvar"})}), 200 if ok else 500

@optimization_bp.route('/api/account/<account_id>/turbinada/<level>')
def api_turbinada(account_id, level):
    from app import obter_token
    from meta_api import MetaUploader

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401

    if level not in ('campaign', 'adset', 'ad'):
        return jsonify({"success": False, "error": f"Nível inválido: {level}"}), 400

    if not APP_ID or not APP_SECRET:
        return jsonify({"success": False, "error": "APP_ID ou APP_SECRET não configurados"}), 500

    parent_ids = request.args.get('parent_ids', '')
    parent_list = [pid.strip() for pid in parent_ids.split(',') if pid.strip()] if parent_ids else None
    parent_type = request.args.get('parent_type', None)  # 'campaign' ou 'adset'

    # status_filter=ACTIVE para trazer só ativas (padrão selecionado na UI)
    status_filter = request.args.get('status_filter', None)  # ex: "ACTIVE"

    # Períodos dinâmicos enviados pelo frontend como JSON
    periods_json = request.args.get('periods', None)
    periods_dict = None
    if periods_json:
        try:
            import json
            periods_dict = json.loads(periods_json)
        except Exception:
            periods_dict = None

    # Teto do período personalizado: consulta agregada por entidade não
    # aproveita o cache semanal, então período longo pesa inteiro na Meta.
    from modules.meta_client import periodo_invalido, MetaRateLimited
    if isinstance(periods_dict, dict):
        for p in periods_dict.values():
            erro = periodo_invalido((p or {}).get('since'), (p or {}).get('until'))
            if erro:
                return jsonify({"success": False, "error": erro}), 400

    insights_only = request.args.get('insights_only') == '1'

    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        data = uploader.get_turbinada_data(level=level, parent_ids=parent_list, parent_type=parent_type,
                                           status_filter=status_filter, periods=periods_dict,
                                           insights_only=insights_only)
        return jsonify({"success": True, "data": data})
    except MetaRateLimited as e:
        return jsonify({"success": False, "error": str(e), "rate_limited": True}), 429
    except Exception as e:
        import traceback
        tb = traceback.format_exc()
        print(f"❌ [turbinada] Erro: {tb}")
        return jsonify({"success": False, "error": str(e), "traceback": tb}), 500


@optimization_bp.route('/api/account/<account_id>/turbinada/<level>/struct')
def api_turbinada_struct(account_id, level):
    """Nome, status e verba de até 50 IDs — fecha a carga progressiva."""
    from app import obter_token
    from meta_api import MetaUploader
    from modules.meta_client import MetaRateLimited

    token = obter_token()
    if not token:
        return jsonify({"success": False, "error": "Não autenticado"}), 401
    if level not in ('campaign', 'adset', 'ad'):
        return jsonify({"success": False, "error": f"Nível inválido: {level}"}), 400
    ids = [i.strip() for i in (request.args.get('ids') or '').split(',') if i.strip().isdigit()]
    if not ids or len(ids) > 50:
        return jsonify({"success": False, "error": "Informe de 1 a 50 IDs"}), 400
    try:
        uploader = MetaUploader(account_id, token, APP_ID, APP_SECRET)
        return jsonify({"success": True, "data": uploader.get_turbinada_struct(level, ids)})
    except MetaRateLimited as e:
        return jsonify({"success": False, "error": str(e), "rate_limited": True}), 429
    except Exception as e:
        print(f"❌ [turbinada/struct] {e}")
        return jsonify({"success": False, "error": str(e)}), 500


# ======================== VISUALIZATION MODES (Squad 5) ========================

@optimization_bp.route('/api/viz-modes', methods=['GET'])
def api_get_viz_modes():
    """Retorna os modos de visualização salvos pelo usuário."""
    from modules.account_settings import get_viz_modes
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401
    modes = get_viz_modes(user_id)
    return jsonify({'modes': modes})


@optimization_bp.route('/api/viz-modes', methods=['POST'])
def api_save_viz_mode():
    """Salva ou atualiza um modo de visualização."""
    from modules.account_settings import save_viz_mode
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401

    data = request.get_json() or {}
    mode_name = data.get('mode_name', '').strip()
    periods = data.get('periods', {})
    is_default = data.get('is_default', False)
    mode_id = data.get('mode_id')

    if not mode_name:
        return jsonify({'error': 'Nome do modo é obrigatório'}), 400
    if not periods.get('columns'):
        return jsonify({'error': 'Períodos inválidos'}), 400

    saved_id = save_viz_mode(user_id, mode_name, periods, is_default, mode_id)
    if saved_id:
        return jsonify({'success': True, 'mode_id': saved_id})
    return jsonify({'error': 'Banco de dados indisponível'}), 503


@optimization_bp.route('/api/viz-modes/<mode_id>', methods=['DELETE'])
def api_delete_viz_mode(mode_id):
    """Remove um modo de visualização."""
    from modules.account_settings import delete_viz_mode
    user_id = session.get('user_id')
    if not user_id:
        return jsonify({'error': 'Não autenticado'}), 401
    delete_viz_mode(user_id, mode_id)
    return jsonify({'success': True})
