/* ============================================================
   CRM — kanban, ficha do lead e alerta de lead novo.
   Vanilla JS, sem dependências (mesmo padrão do resto do optimizer).
   ============================================================ */

const CRM = (() => {
    const CFG = window.CRM_CONFIG || {};
    const ETAPAS = CFG.etapas || [];
    const SLA_META = CFG.slaMetaMin || 15;

    // Intervalo do polling. 12s é o compromisso: rápido o bastante para o
    // alerta ser útil, leve o bastante para não ocupar worker do Gunicorn
    // (os 4 workers já atendem as SSE das dashes).
    const POLL_MS = 12000;

    let leads = [];
    let leadAberto = null;
    let saidaPendente = null;      // { status, leadId }
    let agoraDb = new Date();      // NOW() do banco, vindo da listagem
    let foco = null;               // recorte do painel do dia
    let lastSeen = null;           // relógio do SERVIDOR, nunca do browser
    let pollTimer = null;
    let alertasAtivos = false;
    let audioCtx = null;
    let tituloOriginal = document.title;
    let piscaTimer = null;
    let naoLidos = 0;

    // ───────────────────────────────────────────────────────────
    // Util
    // ───────────────────────────────────────────────────────────
    const $ = (sel, root = document) => root.querySelector(sel);
    const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g,
        c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

    // Respostas que a pessoa marcou no formulário, como ela marcou. Ficam no
    // payload da submissão; sem isto, pergunta nova na LP gravava e não
    // aparecia em lugar nenhum. `linha` já escapa o valor.
    // Rótulo bonito das respostas conhecidas. Esta lista só define a ORDEM e
    // o nome: o que não estiver aqui continua aparecendo, com o rótulo
    // derivado da própria chave. Antes a lista era um filtro, e cada campo
    // novo de LP (tipo de negócio, unidades, leva) sumia da ficha.
    const RESPOSTAS_FORM = [
        ['instagram', 'Instagram'],
        ['tipo_negocio', 'Tipo de negócio'],
        ['unidades', 'Unidades'],
        ['ja_vende', 'Já vende?'],
        ['faturamento_faixa', 'Faturamento declarado'],
        ['verba_anuncios', 'Tem a verba de anúncio?'],
        ['segmento', 'Segmento'],
        ['origem_leva', 'Leva'],
    ];
    // Controle interno da captura, não é resposta de ninguém.
    const RESPOSTAS_OCULTAS = new Set([
        'parcial', 'motivo', 'submission_id', 'form_key', 'vez', 'first_referrer',
    ]);

    function rotuloDaChave(k) {
        const t = k.replace(/_/g, ' ');
        return t.charAt(0).toUpperCase() + t.slice(1);
    }

    // [[rótulo, valor]] de TUDO que a pessoa respondeu, na ordem conhecida
    // primeiro e o resto depois.
    function paresDeRespostas(payload) {
        const p = payload || {};
        const vistos = new Set(RESPOSTAS_FORM.map(r => r[0]));
        const pares = RESPOSTAS_FORM
            .filter(([k]) => p[k] != null && p[k] !== '')
            .map(([k, rot]) => [rot, p[k]]);
        Object.keys(p).forEach(k => {
            if (vistos.has(k) || RESPOSTAS_OCULTAS.has(k)) return;
            if (p[k] == null || p[k] === '') return;
            pares.push([rotuloDaChave(k), p[k]]);
        });
        return pares;
    }

    function respostasDoForm(payload, linha) {
        return paresDeRespostas(payload).map(([rot, v]) => linha(rot, v)).join('');
    }

    function fmtData(iso, comHora = true) {
        if (!iso) return '—';
        const d = new Date(iso);
        const opts = comHora
            ? { day: '2-digit', month: '2-digit', year: '2-digit', hour: '2-digit', minute: '2-digit' }
            : { day: '2-digit', month: '2-digit', year: '2-digit' };
        return d.toLocaleString('pt-BR', opts);
    }

    function fmtDuracao(min) {
        if (min == null) return '—';
        if (min < 60) return `${Math.round(min)}min`;
        if (min < 1440) return `${(min / 60).toFixed(1)}h`;
        return `${(min / 1440).toFixed(1)}d`;
    }

    function fmtMoeda(v) {
        if (v == null || v === '') return '—';
        return Number(v).toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' });
    }

    async function api(url, opts = {}) {
        const resp = await fetch(url, {
            headers: { 'Content-Type': 'application/json' },
            ...opts,
        });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) throw new Error(data.error || `Erro ${resp.status}`);
        return data;
    }

    // ───────────────────────────────────────────────────────────
    // Kanban
    // ───────────────────────────────────────────────────────────
    async function carregar() {
        const periodo = $('#filtro-periodo').value;
        const status = $('#filtro-status').value;
        const arquivados = $('#filtro-arquivados').checked ? '1' : '0';
        try {
            // Abandono vem SEMPRE: agora tem coluna própria. A caixa de seleção
            // passou a só mostrar ou esconder essa coluna.
            const data = await api(`/api/crm/leads?periodo=${periodo}&status=${status}` +
                                   `&arquivados=${arquivados}&parciais=1`);
            leads = data.leads || [];
            // "Hoje" é o dia do BANCO. O relógio do navegador é do visitante e
            // o da aplicação já esteve 102s atrás.
            agoraDb = data.agora_db ? new Date(data.agora_db) : new Date();
            render();
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        }
    }

    function slaClasse(lead) {
        // A borda do card reflete o SEU trabalho, não a reação do lead:
        // quem já foi abordado não fica vermelho só porque não respondeu.
        if (lead.contato_estado === 'nao_abordado') {
            const esperando = lead.aguardando_min;
            if (esperando == null) return '';
            if (esperando > SLA_META) return 'atrasado';
            if (esperando > SLA_META / 2) return 'correndo';
            return '';
        }
        return lead.sla_ok ? 'ok' : 'atrasado';
    }

    function cardHtml(lead) {
        const sla = slaClasse(lead);
        const tags = [];

        if (lead.contato_estado === 'respondeu') {
            tags.push(`<span class="crm-tag sla-${lead.sla_ok ? 'ok' : 'atrasado'}">
                respondeu · abordado em ${fmtDuracao(lead.sla_min)}</span>`);
        } else if (lead.contato_estado === 'sem_resposta') {
            // O ponto da correção: mensagem enviada aparece como enviada.
            tags.push(`<span class="crm-tag sem-resposta">
                📨 sem resposta há ${fmtDuracao(lead.aguardando_resposta_min)}</span>`);
            tags.push(`<span class="crm-tag sla-${lead.sla_ok ? 'ok' : 'atrasado'}">
                abordado em ${fmtDuracao(lead.sla_min)}</span>`);
        } else if (lead.aguardando_min != null) {
            tags.push(`<span class="crm-tag sla-${sla || 'correndo'}">
                ⏳ não abordado há ${fmtDuracao(lead.aguardando_min)}</span>`);
        }
        if (lead.submissions_count > 1) {
            tags.push(`<span class="crm-tag recorrente">${lead.submissions_count}x cadastrou</span>`);
        }
        if (lead.captura_parcial) {
            tags.push('<span class="crm-tag abandono">abandonou o formulário</span>');
        }
        if (lead.faturamento_faixa) {
            // Rótulo declarado, não o número estimado: "Até 20 mil" diz mais
            // para qualificar do que "10000".
            tags.push(`<span class="crm-tag faturamento">💰 ${esc(lead.faturamento_faixa)}</span>`);
        }
        if (lead.qualificado === true) tags.push('<span class="crm-tag qualificado">qualificado</span>');
        if (lead.status !== 'ativo') {
            tags.push(`<span class="crm-tag">${esc(lead.status_label)}</span>`);
        }
        if (lead.tarefas_pendentes > 0) {
            tags.push(`<span class="crm-tag tarefa">⏰ ${fmtData(lead.proxima_tarefa_em)}</span>`);
        }
        if (lead.valor_fechado) {
            tags.push(`<span class="crm-tag qualificado">${fmtMoeda(lead.valor_fechado)}</span>`);
        }

        const origem = [lead.utm_source, lead.utm_campaign].filter(Boolean).join(' · ') || 'direto';

        // Marcar a 1ª mensagem precisa ser 1 clique, no próprio card: se
        // depender de abrir a ficha e preencher canal/resultado, esquece-se
        // justamente nos dias cheios — foi assim que o SLA ficou errado antes.
        const botaoMsg = lead.contato_estado === 'nao_abordado'
            ? `<button class="card-acao" title="Marca que você mandou a primeira mensagem (fecha o SLA)"
                       onclick="event.stopPropagation();CRM.marcarMensagemEnviada('${lead.id}', this)">
                 📨 marquei a 1ª mensagem
               </button>`
            : '';

        return `
        <div class="lead-card" draggable="true" data-id="${lead.id}"
             data-sla="${sla}" data-status="${lead.status}" data-parcial="${lead.captura_parcial ? 1 : 0}"
             onclick="CRM.abrirLead('${lead.id}')">
            <div class="lead-card-nome">${esc(lead.nome || 'Sem nome')}</div>
            <div class="lead-card-meta">
                <span>${esc(lead.whatsapp_display || '')}</span>
            </div>
            <div class="lead-card-meta" style="margin-top:3px;">
                <span>📍 ${esc(origem)}</span>
                <span>· ${fmtData(lead.created_at)}</span>
            </div>
            <div class="lead-card-tags">${tags.join('')}</div>
            ${botaoMsg}
        </div>`;
    }

    // ───────────────────────────────────────────────────────────
    // Painel do dia — responde "por onde eu começo?"
    // ───────────────────────────────────────────────────────────
    const umDia = 86400000;

    function mesmoDia(a, b) {
        return a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth()
            && a.getDate() === b.getDate();
    }

    // Um lead entra em cada recorte do painel. Abandono fica de fora de todos:
    // não é fila de trabalho, é material para decidir se vale abordar.
    const RECORTES = {
        abordar: l => !l.captura_parcial && l.status === 'ativo'
            && l.contato_estado === 'nao_abordado',
        vencidos: l => !l.captura_parcial && l.proxima_tarefa_em
            && new Date(l.proxima_tarefa_em) < agoraDb
            && !mesmoDia(new Date(l.proxima_tarefa_em), agoraDb),
        hoje: l => !l.captura_parcial && l.proxima_tarefa_em
            && mesmoDia(new Date(l.proxima_tarefa_em), agoraDb),
        // Proposta parada: enviada e sem retorno marcado. É o buraco que o
        // Lucas apontou — "o que eu faço com quem recebeu proposta?".
        proposta: l => !l.captura_parcial && l.status === 'ativo'
            && l.etapa === 'proposta' && !l.proxima_tarefa_em,
    };

    function renderHoje() {
        const painel = $('#crm-hoje');
        let algum = false;
        Object.keys(RECORTES).forEach(k => {
            const n = leads.filter(RECORTES[k]).length;
            $('#hoje-' + k).textContent = n;
            const botao = painel.querySelector(`[data-hoje="${k}"]`);
            botao.classList.toggle('vazio', n === 0);
            botao.classList.toggle('ativo', foco === k);
            if (n > 0) algum = true;
        });
        painel.hidden = !algum;
        $('#hoje-limpar').style.display = foco ? 'inline-flex' : 'none';
    }

    function focar(tipo) {
        foco = (foco === tipo) ? null : tipo;
        render();
    }

    function render() {
        const filtro = foco ? RECORTES[foco] : null;
        const visiveis = filtro ? leads.filter(filtro) : leads;

        // Abandono em coluna própria: não é etapa do funil, é quem nem enviou.
        const col = $('[data-etapa="abandono"]');
        const mostrarAbandono = $('#filtro-parciais').checked && !foco;
        col.hidden = !mostrarAbandono;
        if (mostrarAbandono) {
            const parciais = leads.filter(l => l.captura_parcial);
            $('[data-count="abandono"]').textContent = parciais.length;
            $('[data-body="abandono"]').innerHTML = parciais.length
                ? parciais.map(cardHtml).join('')
                : '<div class="kanban-empty">—</div>';
        }

        ETAPAS.forEach(etapa => {
            const body = $(`[data-body="${etapa}"]`);
            const doEtapa = visiveis.filter(l => l.etapa === etapa && !l.captura_parcial);
            $(`[data-count="${etapa}"]`).textContent = doEtapa.length;
            body.innerHTML = doEtapa.length
                ? doEtapa.map(cardHtml).join('')
                : '<div class="kanban-empty">—</div>';
        });
        renderHoje();
        ligarDragDrop();
    }

    // ───────────────────────────────────────────────────────────
    // Drag & drop (HTML5 nativo — sem biblioteca)
    // ───────────────────────────────────────────────────────────
    function ligarDragDrop() {
        document.querySelectorAll('.lead-card').forEach(card => {
            card.addEventListener('dragstart', e => {
                e.dataTransfer.setData('text/plain', card.dataset.id);
                card.classList.add('dragging');
            });
            card.addEventListener('dragend', () => card.classList.remove('dragging'));
        });

        document.querySelectorAll('.kanban-col').forEach(col => {
            if (col.dataset.dndReady) return;
            col.dataset.dndReady = '1';
            col.addEventListener('dragover', e => {
                e.preventDefault();
                col.classList.add('drag-over');
            });
            col.addEventListener('dragleave', () => col.classList.remove('drag-over'));
            col.addEventListener('drop', async e => {
                e.preventDefault();
                col.classList.remove('drag-over');
                const id = e.dataTransfer.getData('text/plain');
                const etapa = col.dataset.etapa;
                const lead = leads.find(l => l.id === id);
                if (!lead || lead.etapa === etapa) return;
                await mover(id, { etapa });
            });
        });
    }

    async function marcarMensagemEnviada(id, btn) {
        if (btn) { btn.disabled = true; btn.textContent = 'marcando...'; }
        try {
            // Reaproveita o registro de contato: canal whatsapp, sem resposta.
            // É o que preenche primeira_tentativa_em e tira o lead de Novo.
            await api(`/api/crm/leads/${id}/contato`, {
                method: 'POST',
                body: JSON.stringify({ canal: 'whatsapp', resultado: 'sem_resposta' }),
            });
            await carregar();
            mostrarToast('📨 1ª mensagem marcada — SLA registrado');
        } catch (e) {
            if (btn) { btn.disabled = false; btn.textContent = '📨 marquei a 1ª mensagem'; }
            mostrarToast('❌ ' + e.message);
        }
    }

    async function marcarMensagemEnviadaFicha(btn) {
        if (!leadAberto) return;
        await marcarMensagemEnviada(leadAberto.lead.id, btn);
        await abrirLead(leadAberto.lead.id);   // recarrega a ficha já atualizada
    }

    async function mover(id, payload) {
        try {
            const data = await api(`/api/crm/leads/${id}/mover`, {
                method: 'POST', body: JSON.stringify(payload),
            });
            substituirLead(data.lead);
            render();
            mostrarToast('✅ Lead movido');
            return data;
        } catch (e) {
            mostrarToast('❌ ' + e.message);
            throw e;
        }
    }

    function substituirLead(lead) {
        const i = leads.findIndex(l => l.id === lead.id);
        if (i >= 0) leads[i] = lead; else leads.unshift(lead);
    }

    // ───────────────────────────────────────────────────────────
    // Modal do lead
    // ───────────────────────────────────────────────────────────
    async function abrirLead(id) {
        try {
            const data = await api(`/api/crm/leads/${id}`);
            leadAberto = data;
            preencherModal(data);
            $('#modal-lead').classList.add('open');
            document.body.style.overflow = 'hidden';
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        }
    }

    function fecharLead() {
        $('#modal-lead').classList.remove('open');
        document.body.style.overflow = '';
        leadAberto = null;
    }

    // O que a PESSOA respondeu no formulário, do jeito que respondeu.
    // Ordem fixa para a leitura ser sempre a mesma.
    function renderChegada(data) {
        const l = data.lead;
        const sub = (data.submissions || [])[0] || {};
        const chips = paresDeRespostas(sub.payload)
            .map(([rot, v]) => `<span class="chip"><b>${esc(rot)}</b>${esc(v)}</span>`);
        if (!chips.length) {
            chips.push('<span class="chip vazio">sem respostas de formulário</span>');
        }
        const origem = [sub.utm_source, sub.utm_campaign].filter(Boolean).join(' · ') || 'direto';
        $('#ml-chegada').innerHTML = `
            <div class="chegada-topo">
                <span>Como ele chegou</span>
                <span class="chegada-origem">📍 ${esc(origem)} · ${fmtData(l.created_at)}</span>
            </div>
            <div class="chegada-chips">${chips.join('')}</div>`;
    }

    function renderTrilha(l) {
        const atual = CFG.etapas.indexOf(l.etapa);
        $('#ml-trilha').innerHTML = CFG.etapas.map((e, i) => `
            <span class="trilha-passo ${i < atual ? 'feito' : ''} ${i === atual ? 'atual' : ''}">
                ${esc(CFG.etapaLabels[e] || e)}
            </span>`).join('');
    }

    // O bloco de ação é o que muda por etapa. Cada etapa tem UMA pergunta.
    function renderAcao(l) {
        const caixa = $('#ml-acao');
        const contato = $('#ml-contato-wrap');
        contato.hidden = true;
        if (l.status !== 'ativo') {
            const porque = l.motivo_perda_label ? ` · ${esc(l.motivo_perda_label)}` : '';
            caixa.innerHTML = `
                <div class="acao-titulo">${esc(l.status_label)}${porque}</div>
                <div class="acao-texto">${esc(l.motivo_saida || 'Sem anotação.')}</div>
                <div class="acao-botoes">
                    <button class="crm-btn" onclick="CRM.reativar()">↩ Trazer de volta</button>
                </div>`;
            return;
        }

        const botoesSaida = `
            <span class="crm-spacer"></span>
            <button class="crm-btn" onclick="CRM.abrirSaida('timing_errado')">⏳ Vai pensar</button>
            <button class="crm-btn danger" onclick="CRM.abrirSaida('perdido')">✖ Não fechou</button>`;

        if (l.etapa === 'novo') {
            contato.hidden = false;
            caixa.innerHTML = `
                <div class="acao-titulo">Fale com ele</div>
                <div class="acao-texto">
                    ${l.contato_estado === 'nao_abordado'
                        ? `Esperando há ${fmtDuracao(l.aguardando_min)}.`
                        : 'Primeira mensagem já marcada.'}
                </div>
                <div class="acao-botoes">
                    <button class="crm-btn primary" onclick="CRM.marcarMensagemEnviadaFicha()">📨 Marquei a 1ª mensagem</button>
                    <button class="crm-btn" onclick="CRM.moverPara('contatado')">→ Contatado</button>
                </div>`;
            return;
        }
        if (l.etapa === 'contatado') {
            contato.hidden = false;
            caixa.innerHTML = `
                <div class="acao-titulo">Agende a call</div>
                <div class="acao-texto">
                    ${l.contato_estado === 'sem_resposta'
                        ? `Sem resposta há ${fmtDuracao(l.aguardando_resposta_min)}.`
                        : 'Conversa iniciada.'}
                </div>
                <div class="acao-botoes">
                    <button class="crm-btn primary" onclick="CRM.moverPara('call_agendada')">📅 Call agendada</button>
                    ${botoesSaida}
                </div>`;
            return;
        }
        if (l.etapa === 'call_agendada') {
            caixa.innerHTML = `
                <div class="acao-titulo">A call aconteceu?</div>
                <div class="acao-texto">${l.proxima_tarefa_em
                    ? 'Marcada para ' + fmtData(l.proxima_tarefa_em) + '.'
                    : 'Sem horário registrado — use Notas e tarefas para marcar.'}</div>
                <div class="acao-botoes">
                    <button class="crm-btn primary" onclick="CRM.marcarCallRealizada()">✅ Realizada</button>
                    <button class="crm-btn danger" onclick="CRM.marcarNoShow()">🚫 No-show</button>
                    ${botoesSaida}
                </div>`;
            return;
        }
        if (l.etapa === 'proposta') {
            const esperando = l.proxima_tarefa_em
                ? `Retorno marcado para ${fmtData(l.proxima_tarefa_em)}.`
                : '⚠️ Sem retorno marcado — este lead some se você não marcar.';
            caixa.innerHTML = `
                <div class="acao-titulo">Proposta enviada. E agora?</div>
                <div class="acao-texto">${esperando}</div>
                <div class="acao-botoes">
                    <button class="crm-btn primary" onclick="CRM.moverPara('fechado')">🏆 Fechou</button>
                    ${botoesSaida}
                </div>`;
            return;
        }
        caixa.innerHTML = `
            <div class="acao-titulo">Fechado 🏆</div>
            <div class="acao-texto">${l.valor_fechado
                ? fmtMoeda(l.valor_fechado) + (l.data_fechamento ? ' · ' + fmtData(l.data_fechamento) : '')
                : 'Preencha o valor fechado abaixo: é ele que vira receita e CAC.'}</div>`;
    }

    function preencherModal(data) {
        const l = data.lead;
        renderChegada(data);
        renderTrilha(l);
        renderAcao(l);
        // Campo só aparece quando já dá para preenchê-lo: apuração depois da
        // call, dinheiro depois da proposta.
        const i = CFG.etapas.indexOf(l.etapa);
        // Esconder campo VAZIO fora da etapa é o certo; esconder campo já
        // PREENCHIDO é sumir com dado. Então, se tem valor, aparece sempre.
        const temValor = (...campos) =>
            campos.some(c => l[c] !== null && l[c] !== undefined && l[c] !== '');
        $('#grupo-apuracao').hidden = i < CFG.etapas.indexOf('call_agendada')
            && !temValor('faturamento_anual', 'investimento_midia', 'ja_fez_trafego',
                         'urgencia', 'qualificado');
        $('#grupo-negocio').hidden = i < CFG.etapas.indexOf('proposta')
            && !temValor('valor_proposta', 'valor_fechado', 'data_fechamento');
        $('#ml-nome').textContent = l.nome || 'Sem nome';
        $('#ml-sub').textContent =
            `${l.whatsapp_display || ''} · ${l.email || 'sem e-mail'} · ${l.etapa_label}` +
            (l.status !== 'ativo' ? ` · ${l.status_label}` : '');
        $('#ml-whats').href = l.whatsapp_link || '#';
        // O botão só aparece enquanto ninguém abordou: depois disso ele não
        // tem o que marcar e viraria ruído.
        const btnMsg = $('#ml-marcar-msg');
        if (btnMsg) {
            const pendente = l.contato_estado === 'nao_abordado';
            btnMsg.style.display = pendente ? 'inline-flex' : 'none';
            btnMsg.disabled = false;
            btnMsg.textContent = '📨 Marquei a 1ª mensagem';
        }
        $('#btn-arquivar').textContent = l.arquivado_em ? '📦 Desarquivar' : '📦 Arquivar';

        // Ficha
        ['nome', 'email', 'empresa_segmento', 'faturamento_anual',
            'investimento_midia', 'valor_proposta', 'valor_fechado'].forEach(c => {
                $('#f-' + c).value = l[c] == null ? '' : l[c];
            });
        // O que a PESSOA marcou no formulário, literal. O campo numérico ao
        // lado é do operador, para o valor apurado na conversa.
        const declarado = (data.submissions || [])
            .map(s => s.payload && s.payload.faturamento_faixa)
            .find(Boolean);
        const dica = $('#f-faturamento-declarado-hint');
        if (dica) {
            dica.textContent = declarado
                ? `No formulário ele marcou: ${declarado}`
                : 'Ele não informou no formulário.';
        }
        $('#f-ja_fez_trafego').value = l.ja_fez_trafego == null ? '' : String(l.ja_fez_trafego);
        $('#f-qualificado').value = l.qualificado == null ? '' : String(l.qualificado);
        $('#f-urgencia').value = l.urgencia || '';
        $('#m-etapa').value = l.etapa;
        $('#ml-save-status').textContent = '';

        // Origem e cadastros — o histórico que responde "quantas vezes e de onde"
        const subs = data.submissions || [];
        $('#ml-subs-count').textContent = subs.length > 1 ? `(${subs.length})` : '';
        $('#ml-origem-resumo').textContent = subs.length > 1
            ? `Esta pessoa se cadastrou ${subs.length} vezes. Cada cadastro abaixo com a origem daquela vez.`
            : 'Um cadastro.';
        $('#ml-subs').innerHTML = subs.map((s, i) => {
            const vez = subs.length - i;
            // O rótulo pode vir do NOME de um campo enviado à captura pública:
            // escapar os dois, senão um campo "<img onerror=...>" roda aqui.
            const linha = (rotulo, valor) => valor
                ? `<div><b>${esc(rotulo)}</b><br>${esc(valor)}</div>` : '';
            return `
            <div class="crm-sub">
                <div class="crm-sub-head">
                    <span class="crm-sub-vez">Cadastro #${vez}</span>
                    <span class="crm-sub-when">${fmtData(s.created_at)}</span>
                </div>
                <div class="crm-sub-grid">
                    ${respostasDoForm(s.payload, linha)}
                    ${linha('source', s.utm_source || 'direto')}
                    ${linha('medium', s.utm_medium)}
                    ${linha('campaign', s.utm_campaign)}
                    ${linha('content', s.utm_content)}
                    ${linha('term', s.utm_term)}
                    ${linha('1º contato com a marca', s.first_utm_source
                    ? `${s.first_utm_source} / ${s.first_utm_campaign || '—'}` : '')}
                    ${linha('anúncio (ad_id)', s.meta_ad_id)}
                    ${linha('fbclid', s.fbclid ? s.fbclid.slice(0, 22) + '…' : '')}
                    ${linha('gclid', s.gclid ? s.gclid.slice(0, 22) + '…' : '')}
                    ${linha('referrer', s.referrer)}
                    ${linha('página', s.landing_url)}
                </div>
            </div>`;
        }).join('') || '<div class="kanban-empty">Sem cadastros registrados.</div>';

        // Histórico de eventos
        const LABEL_EVENTO = {
            lead_criado: '🆕 Lead criado', recadastro: '🔁 Cadastrou de novo',
            lead_parcial: '✏️ Começou a preencher', lead_completado: '🆕 Completou o cadastro',
            etapa_mudou: '➡️ Mudou de etapa', status_mudou: '🏷️ Mudou de status',
            contato_tentado: '📞 Tentativa de contato', contato_efetivo: '✅ Contato efetivo',
            call_agendada: '📅 Call agendada', no_show: '🚫 No-show',
            call_realizada: '🎙️ Call realizada', proposta_enviada: '📄 Proposta enviada',
            ganho: '🏆 Ganho', perdido: '✖ Perdido',
            qualificacao_atualizada: '✏️ Ficha atualizada', nota_adicionada: '📝 Nota',
            tarefa_criada: '⏰ Tarefa criada', tarefa_concluida: '☑️ Tarefa concluída',
        };
        $('#ml-eventos').innerHTML = (data.eventos || []).map(e => {
            let detalhe = '';
            if (e.tipo === 'etapa_mudou') {
                detalhe = `${CFG.etapaLabels[e.de_etapa] || e.de_etapa} → ${CFG.etapaLabels[e.para_etapa] || e.para_etapa}`;
            } else if (e.tipo === 'status_mudou') {
                detalhe = `${CFG.statusLabels[e.de_status] || e.de_status} → ${CFG.statusLabels[e.para_status] || e.para_status}`;
            }
            const p = e.payload || {};
            const extras = [p.canal, p.resultado, p.motivo, p.observacao, p.preview]
                .filter(Boolean).join(' · ');
            const destaque = ['lead_criado', 'lead_completado', 'recadastro', 'ganho', 'perdido'].includes(e.tipo);
            return `
            <li class="${destaque ? 'destaque' : ''}">
                <div class="quando">${fmtData(e.created_at)}${e.autor_email ? ' · ' + esc(e.autor_email) : ''}</div>
                <div class="oque">${LABEL_EVENTO[e.tipo] || e.tipo}</div>
                ${detalhe ? `<div class="detalhe">${esc(detalhe)}</div>` : ''}
                ${extras ? `<div class="detalhe">${esc(extras)}</div>` : ''}
            </li>`;
        }).join('') || '<div class="kanban-empty">Sem histórico.</div>';

        // Notas
        $('#ml-notas').innerHTML = (data.notas || []).map(n => `
            <li>
                <div class="quando">${fmtData(n.created_at)}${n.autor_email ? ' · ' + esc(n.autor_email) : ''}</div>
                <div class="oque" style="white-space:pre-wrap">${esc(n.texto)}</div>
            </li>`).join('') || '<div class="kanban-empty">Sem notas.</div>';

        // Tarefas
        $('#ml-tarefas').innerHTML = (data.tarefas || []).map(t => `
            <li class="${t.status === 'pendente' ? 'destaque' : ''}">
                <div class="quando">${fmtData(t.due_at)} · ${esc(t.tipo)} · ${esc(t.status)}</div>
                <div class="oque">${esc(t.motivo || t.titulo || '—')}</div>
                ${t.status === 'pendente'
                ? `<button class="crm-btn" style="margin-top:5px;padding:3px 9px;font-size:11px"
                             onclick="CRM.concluirTarefa('${t.id}')">Concluir</button>` : ''}
            </li>`).join('') || '<div class="kanban-empty">Sem tarefas.</div>';
    }

    async function salvarFicha() {
        if (!leadAberto) return;
        const id = leadAberto.lead.id;
        const tri = v => v === '' ? null : v === 'true';
        const payload = {
            nome: $('#f-nome').value,
            email: $('#f-email').value,
            empresa_segmento: $('#f-empresa_segmento').value,
            faturamento_anual: $('#f-faturamento_anual').value,
            investimento_midia: $('#f-investimento_midia').value,
            valor_proposta: $('#f-valor_proposta').value,
            valor_fechado: $('#f-valor_fechado').value,
            ja_fez_trafego: tri($('#f-ja_fez_trafego').value),
            qualificado: tri($('#f-qualificado').value),
            urgencia: $('#f-urgencia').value,
        };
        $('#ml-save-status').textContent = 'Salvando...';
        try {
            const data = await api(`/api/crm/leads/${id}`, {
                method: 'PATCH', body: JSON.stringify(payload),
            });
            substituirLead(data.lead);
            render();
            $('#ml-save-status').textContent = '✅ Salvo';
            setTimeout(() => { $('#ml-save-status').textContent = ''; }, 2500);
        } catch (e) {
            $('#ml-save-status').textContent = '❌ ' + e.message;
        }
    }

    async function recarregarAberto() {
        if (leadAberto) await abrirLead(leadAberto.lead.id);
        await carregar();
    }

    async function registrarContato() {
        if (!leadAberto) return;
        try {
            await api(`/api/crm/leads/${leadAberto.lead.id}/contato`, {
                method: 'POST',
                body: JSON.stringify({
                    canal: $('#c-canal').value,
                    resultado: $('#c-resultado').value,
                }),
            });
            mostrarToast('✅ Contato registrado');
            await recarregarAberto();
        } catch (e) { mostrarToast('❌ ' + e.message); }
    }

    async function marcarNoShow() {
        if (!leadAberto) return;
        await api(`/api/crm/leads/${leadAberto.lead.id}/no-show`, { method: 'POST', body: '{}' });
        mostrarToast('Registrado no-show');
        await recarregarAberto();
    }

    async function marcarCallRealizada() {
        if (!leadAberto) return;
        await api(`/api/crm/leads/${leadAberto.lead.id}/call-realizada`, { method: 'POST', body: '{}' });
        mostrarToast('✅ Call realizada');
        await recarregarAberto();
    }

    async function moverPeloModal() {
        if (!leadAberto) return;
        await mover(leadAberto.lead.id, { etapa: $('#m-etapa').value });
        await recarregarAberto();
    }

    async function reativar() {
        if (!leadAberto) return;
        await mover(leadAberto.lead.id, { status: 'ativo' });
        await recarregarAberto();
    }

    async function arquivar() {
        if (!leadAberto) return;
        const arquivar = !leadAberto.lead.arquivado_em;
        await api(`/api/crm/leads/${leadAberto.lead.id}/arquivar`, {
            method: 'POST', body: JSON.stringify({ arquivar }),
        });
        fecharLead();
        await carregar();
    }

    async function salvarNota() {
        if (!leadAberto) return;
        const texto = $('#n-texto').value.trim();
        if (!texto) return;
        try {
            await api(`/api/crm/leads/${leadAberto.lead.id}/notas`, {
                method: 'POST', body: JSON.stringify({ texto }),
            });
            $('#n-texto').value = '';
            await recarregarAberto();
        } catch (e) { mostrarToast('❌ ' + e.message); }
    }

    async function criarTarefa() {
        if (!leadAberto) return;
        const due = $('#t-due').value;
        if (!due) { mostrarToast('Informe a data'); return; }
        try {
            await api(`/api/crm/leads/${leadAberto.lead.id}/tarefas`, {
                method: 'POST',
                body: JSON.stringify({
                    due_at: due, tipo: $('#t-tipo').value, motivo: $('#t-motivo').value,
                }),
            });
            $('#t-motivo').value = '';
            await recarregarAberto();
        } catch (e) { mostrarToast('❌ ' + e.message); }
    }

    async function concluirTarefa(id) {
        await api(`/api/crm/tarefas/${id}/concluir`, { method: 'POST', body: '{}' });
        await recarregarAberto();
    }

    // ───────────────────────────────────────────────────────────
    // Exclusão definitiva
    // ───────────────────────────────────────────────────────────
    function abrirExclusao() {
        if (!leadAberto) return;
        const l = leadAberto.lead;
        // Os totais já estão carregados no modal do lead; não precisa ir ao
        // servidor só para contar.
        const n = {
            subs: (leadAberto.submissions || []).length,
            ev: (leadAberto.eventos || []).length,
            notas: (leadAberto.notas || []).length,
            tarefas: (leadAberto.tarefas || []).length,
        };
        const linha = (qtd, singular, plural) =>
            qtd > 0 ? `<li>${qtd} ${qtd === 1 ? singular : plural}</li>` : '';

        $('#me-resumo').innerHTML = `
            <div style="margin-bottom:10px">Vai apagar
              <b>${esc(l.nome || 'Sem nome')}</b> — ${esc(l.whatsapp_display || '')}
              ${l.email ? '· ' + esc(l.email) : ''}</div>
            <div style="color:var(--text-muted);margin-bottom:6px">e junto com ele:</div>
            <ul style="margin-left:18px;color:var(--text-secondary)">
              ${linha(n.subs, 'cadastro com a origem', 'cadastros com a origem')}
              ${linha(n.ev, 'evento do histórico', 'eventos do histórico')}
              ${linha(n.notas, 'nota', 'notas')}
              ${linha(n.tarefas, 'tarefa', 'tarefas')}
            </ul>`;

        $('#me-confirma').value = '';
        $('#me-confirmar').disabled = true;
        $('#modal-excluir').classList.add('open');
        setTimeout(() => $('#me-confirma').focus(), 80);
    }

    function fecharExclusao() {
        $('#modal-excluir').classList.remove('open');
    }

    function validarExclusao() {
        $('#me-confirmar').disabled = $('#me-confirma').value.trim().toUpperCase() !== 'EXCLUIR';
    }

    async function confirmarExclusao() {
        if (!leadAberto) return;
        if ($('#me-confirma').value.trim().toUpperCase() !== 'EXCLUIR') return;
        const id = leadAberto.lead.id;
        const btn = $('#me-confirmar');
        btn.disabled = true;
        btn.textContent = 'Excluindo...';
        try {
            await api(`/api/crm/leads/${id}?confirmar=1`, { method: 'DELETE' });
            leads = leads.filter(l => l.id !== id);
            fecharExclusao();
            fecharLead();
            render();
            mostrarToast('🗑 Lead excluído definitivamente');
        } catch (e) {
            btn.disabled = false;
            btn.textContent = 'Excluir para sempre';
            mostrarToast('❌ ' + e.message);
        }
    }

    // ───────────────────────────────────────────────────────────
    // Saída do fluxo — motivo obrigatório
    // ───────────────────────────────────────────────────────────
    function abrirSaida(status) {
        if (!leadAberto) return;
        saidaPendente = { status, leadId: leadAberto.lead.id };
        const timing = status === 'timing_errado';
        $('#ms-titulo').textContent = timing ? '⏳ Timing errado' : '✖ Marcar como perdido';
        $('#ms-sub').textContent = timing
            ? 'Agende o recontato para o lead não ser esquecido.'
            : 'O motivo alimenta o relatório de motivos de perda.';
        $('#ms-data-wrap').style.display = timing ? 'block' : 'none';
        // "Vai pensar" não é perda: não pede categoria, pede data de retorno.
        $('#ms-perda-wrap').style.display = timing ? 'none' : 'block';
        $('#ms-perda').value = '';
        $('#ms-motivo').value = '';
        if (timing) {
            // Sugestão: 30 dias à frente, no mesmo horário.
            const d = new Date(Date.now() + 30 * 86400000);
            d.setMinutes(d.getMinutes() - d.getTimezoneOffset());
            $('#ms-data').value = d.toISOString().slice(0, 16);
        }
        $('#modal-saida').classList.add('open');
    }

    function fecharSaida() {
        $('#modal-saida').classList.remove('open');
        saidaPendente = null;
    }

    // Atalho do bloco de ação: avança a etapa sem passar pelo select.
    async function moverPara(etapa) {
        if (!leadAberto) return;
        try {
            await mover(leadAberto.lead.id, { etapa });
            await abrirLead(leadAberto.lead.id);
            await carregar();
        } catch (e) { /* mover já avisou */ }
    }

    async function confirmarSaida() {
        if (!saidaPendente) return;
        const motivo = $('#ms-motivo').value.trim();
        if (!motivo) { mostrarToast('Informe o motivo'); return; }
        const payload = { status: saidaPendente.status, motivo };
        if (saidaPendente.status === 'timing_errado') {
            const data = $('#ms-data').value;
            if (!data) { mostrarToast('Informe a data de recontato'); return; }
            payload.data_recontato = data;
        } else {
            const perda = $('#ms-perda').value;
            if (!perda) { mostrarToast('Escolha o motivo da perda'); return; }
            payload.motivo_perda = perda;
        }
        try {
            await mover(saidaPendente.leadId, payload);
            fecharSaida();
            fecharLead();
            await carregar();
        } catch (e) { /* mover já avisou */ }
    }

    // ───────────────────────────────────────────────────────────
    // Alerta de lead novo
    // ───────────────────────────────────────────────────────────
    // Um clique em "Ativar alertas" faz as duas coisas que exigem gesto do
    // usuário: pede permissão de notificação e cria o AudioContext (o browser
    // bloqueia áudio sem interação). Depois disso o alerta é automático.
    async function ativarAlertas() {
        try {
            audioCtx = new (window.AudioContext || window.webkitAudioContext)();
            if (audioCtx.state === 'suspended') await audioCtx.resume();
        } catch (e) {
            console.warn('Áudio indisponível', e);
        }

        let permissao = 'default';
        if ('Notification' in window) {
            permissao = Notification.permission;
            if (permissao === 'default') permissao = await Notification.requestPermission();
        }

        alertasAtivos = true;
        ligarKeepalive();
        localStorage.setItem('crm-alertas', '1');
        const btn = $('#btn-alertas');
        btn.classList.add('on');
        beep();   // confirma que o som funciona AGORA, não na hora do lead

        if (permissao !== 'granted') {
            btn.textContent = '🔔 Alertas (só som)';
            mostrarToast('Som ativo. Permita notificações para ser avisado com a aba em segundo plano.');
            return;
        }

        // Com permissão concedida, tenta também o push — é o que cobre a aba
        // fechada. Se falhar, o som e a notificação continuam valendo.
        btn.textContent = '🔔 Alertas ativos';
        const push = await inscreverPush();
        if (push.ok) {
            btn.textContent = '🔔 Alertas ativos + push';
            mostrarToast('✅ Avisos ativos — inclusive com o CRM fechado');
        } else {
            mostrarToast('Som e notificação ativos. Push indisponível: ' + push.motivo);
        }
    }

    // ── Web Push: aviso com a aba do CRM fechada ──────────────
    // O alerta da página (toque + overlay) só existe com a aba aberta. O push
    // é entregue ao Service Worker, que o navegador acorda sozinho — é o que
    // cobre "fechei o CRM e fui almoçar". Os dois convivem: com a aba aberta
    // você ouve o toque; sem ela, chega a notificação.
    function base64UrlParaBytes(b64) {
        const pad = '='.repeat((4 - (b64.length % 4)) % 4);
        const bruto = atob((b64 + pad).replace(/-/g, '+').replace(/_/g, '/'));
        return Uint8Array.from(bruto, c => c.charCodeAt(0));
    }

    async function inscreverPush() {
        if (!('serviceWorker' in navigator) || !('PushManager' in window)) {
            return { ok: false, motivo: 'navegador sem suporte a push' };
        }
        if (Notification.permission !== 'granted') {
            return { ok: false, motivo: 'notificações não permitidas' };
        }
        try {
            const r = await api('/api/crm/push/chave');
            if (!r.habilitado) return { ok: false, motivo: 'servidor sem VAPID_PRIVATE_KEY' };

            // O SW já é registrado pelo upload-manager; aqui só esperamos ficar pronto.
            const reg = await navigator.serviceWorker.ready;
            let sub = await reg.pushManager.getSubscription();
            if (!sub) {
                sub = await reg.pushManager.subscribe({
                    userVisibleOnly: true,     // exigido pelo Chrome
                    applicationServerKey: base64UrlParaBytes(r.chave),
                });
            }
            await api('/api/crm/push/inscrever', {
                method: 'POST', body: JSON.stringify(sub.toJSON()),
            });
            return { ok: true };
        } catch (e) {
            return { ok: false, motivo: e.message };
        }
    }

    // ── Toque de telefone ──────────────────────────────────────
    // Gerado na hora com Web Audio: nada para baixar nem hospedar, e o
    // volume não depende do arquivo. Imita o toque brasileiro: dois tons
    // juntos (425Hz, como a telefonia usa), 1s tocando e 4s de silêncio.
    let toqueTimer = null;
    let tocando = false;

    function umToque() {
        if (!audioCtx) return;
        const t0 = audioCtx.currentTime;
        const DUR = 1.0;
        const mestre = audioCtx.createGain();
        // Alto de propósito: é para ouvir de outro cômodo.
        mestre.gain.setValueAtTime(0.9, t0);
        mestre.connect(audioCtx.destination);

        // Duas frequências somadas dão o timbre de telefone; uma só soa
        // como alarme de micro-ondas.
        for (const hz of [440, 480]) {
            const osc = audioCtx.createOscillator();
            const g = audioCtx.createGain();
            osc.type = 'sine';
            osc.frequency.value = hz;
            // Ataque e corte rápidos evitam o "clique" do corte seco.
            g.gain.setValueAtTime(0, t0);
            g.gain.linearRampToValueAtTime(0.5, t0 + 0.02);
            g.gain.setValueAtTime(0.5, t0 + DUR - 0.03);
            g.gain.linearRampToValueAtTime(0, t0 + DUR);
            osc.connect(g).connect(mestre);
            osc.start(t0);
            osc.stop(t0 + DUR + 0.05);
        }
    }

    // ── Keepalive contra o estrangulamento de aba em segundo plano ──
    // O Chrome limita timers de aba escondida a ~1 execução por minuto depois
    // de alguns minutos ("intensive throttling"), o que atrasaria o alerta em
    // até 1 min por mais alto que fosse o som. Aba que está REPRODUZINDO ÁUDIO
    // é isenta. Então mantemos um tom inaudível rodando: o custo é desprezível
    // e o polling continua nos 12s mesmo com a aba no fundo.
    let keepaliveNo = null;

    function ligarKeepalive() {
        if (!audioCtx || keepaliveNo) return;
        const osc = audioCtx.createOscillator();
        const g = audioCtx.createGain();
        osc.type = 'sine';
        osc.frequency.value = 20;          // abaixo do audível
        g.gain.value = 0.0001;             // inaudível, mas conta como áudio
        osc.connect(g).connect(audioCtx.destination);
        osc.start();
        keepaliveNo = osc;
    }

    function tocarAteAtender() {
        if (tocando) return;          // já está chamando por outro lead
        tocando = true;
        umToque();
        // 5s = 1s de toque + 4s de silêncio, a cadência de telefone.
        toqueTimer = setInterval(umToque, 5000);
    }

    function pararToque() {
        tocando = false;
        if (toqueTimer) { clearInterval(toqueTimer); toqueTimer = null; }
    }

    // Mantido só para o teste do botão "Ativar alertas": um toque único.
    function beep() { umToque(); }

    function notificar(lead) {
        if (!('Notification' in window) || Notification.permission !== 'granted') return;
        const origem = [lead.utm_source, lead.utm_campaign].filter(Boolean).join(' · ') || 'direto';
        const n = new Notification(
            lead.tipo === 'recadastro' ? '🔁 Lead voltou!' : '🎯 LEAD NOVO!',
            {
                body: `${lead.nome || 'Sem nome'}\n${lead.whatsapp}\n${origem}`,
                tag: 'crm-lead-' + lead.lead_id,
                requireInteraction: true,   // fica na tela até você olhar
            }
        );
        n.onclick = () => { window.focus(); pararToque(); dispensarChamada(); abrirLead(lead.lead_id); n.close(); };
    }

    // Título piscando + contador: funciona mesmo sem permissão nenhuma.
    function piscarTitulo() {
        naoLidos++;
        if (piscaTimer) return;
        let on = false;
        piscaTimer = setInterval(() => {
            on = !on;
            document.title = on
                ? `🔴 (${naoLidos}) LEAD NOVO!`
                : `(${naoLidos}) ${tituloOriginal}`;
        }, 900);
    }

    function pararPisca() {
        if (piscaTimer) { clearInterval(piscaTimer); piscaTimer = null; }
        naoLidos = 0;
        document.title = tituloOriginal;
    }

    // Overlay de chamada: ocupa a tela do CRM e só sai no clique, como uma
    // ligação. A notificação do Windows cobre o caso de estar em outro app;
    // este cobre o caso de estar no navegador, em outra aba.
    function abrirChamada(novos) {
        const el = $('#crm-chamada');
        if (!el) return;
        const l = novos[0];
        const origem = [l.utm_source, l.utm_campaign].filter(Boolean).join(' · ') || 'direto';
        $('#ch-titulo').textContent = novos.length > 1
            ? `${novos.length} leads novos` : (l.tipo === 'recadastro' ? 'Lead voltou!' : 'Lead novo!');
        $('#ch-nome').textContent = l.nome || 'Sem nome';
        $('#ch-meta').textContent = `${l.whatsapp || ''} · ${origem}`;
        el.dataset.leadId = l.lead_id;
        el.classList.add('open');
        document.title = '🔴 LEAD NOVO!';
    }

    function atender() {
        pararToque();
        pararPisca();
        const el = $('#crm-chamada');
        const id = el && el.dataset.leadId;
        if (el) el.classList.remove('open');
        if (id) abrirLead(id);
    }

    function dispensarChamada() {
        pararToque();
        pararPisca();
        const el = $('#crm-chamada');
        if (el) el.classList.remove('open');
    }

    function banner(lead) {
        const wrap = $('#crm-alertas');
        const el = document.createElement('div');
        el.className = 'crm-alert';
        const origem = [lead.utm_source, lead.utm_campaign].filter(Boolean).join(' · ') || 'direto';
        el.innerHTML = `
            <div class="crm-alert-title">${lead.tipo === 'recadastro'
                ? `🔁 LEAD VOLTOU (${lead.submissions_count}ª vez)` : '🎯 LEAD NOVO'}</div>
            <div class="crm-alert-nome">${esc(lead.nome || 'Sem nome')}</div>
            <div class="crm-alert-meta">${esc(lead.whatsapp)} · ${esc(origem)}</div>
            <div class="crm-alert-meta">clique para abrir</div>`;
        el.onclick = () => {
            pararToque();
            abrirLead(lead.lead_id);
            el.remove();
            if (!wrap.children.length) wrap.classList.remove('show');
        };
        wrap.appendChild(el);
        wrap.classList.add('show');
        setTimeout(() => {
            el.remove();
            if (!wrap.children.length) wrap.classList.remove('show');
        }, 60000);
    }

    async function poll() {
        try {
            const data = await api(`/api/crm/novos?since=${encodeURIComponent(lastSeen)}`);
            // Avança pelo relógio do servidor: o do browser pode estar torto e
            // isso faria o alerta repetir ou pular leads.
            lastSeen = data.server_time;
            $('#crm-status-poll').textContent = '● ' + new Date().toLocaleTimeString('pt-BR');

            const novos = data.novos || [];
            if (novos.length) {
                novos.forEach(lead => {
                    banner(lead);
                    if (alertasAtivos) notificar(lead);
                });
                if (alertasAtivos) {
                    tocarAteAtender();     // insiste até você clicar
                    abrirChamada(novos);
                }
                document.body.classList.add('crm-lead-chegou');
                setTimeout(() => document.body.classList.remove('crm-lead-chegou'), 3200);
                if (document.hidden) piscarTitulo();
                await carregar();
                // Destaca os cards que acabaram de chegar
                novos.forEach(l => {
                    const card = document.querySelector(`.lead-card[data-id="${l.lead_id}"]`);
                    if (card) card.classList.add('novo-flash');
                });
            }
        } catch (e) {
            $('#crm-status-poll').textContent = '○ sem conexão';
        }
    }

    // ───────────────────────────────────────────────────────────
    // Init
    // ───────────────────────────────────────────────────────────
    function init() {
        tituloOriginal = document.title;
        lastSeen = new Date().toISOString();

        ['filtro-periodo', 'filtro-status', 'filtro-arquivados', 'filtro-parciais'].forEach(id => {
            $('#' + id).addEventListener('change', carregar);
        });

        document.querySelectorAll('.crm-tab').forEach(tab => {
            tab.addEventListener('click', () => {
                document.querySelectorAll('.crm-tab').forEach(t => t.classList.remove('active'));
                document.querySelectorAll('.crm-tabpanel').forEach(p => p.classList.remove('active'));
                tab.classList.add('active');
                $(`[data-panel="${tab.dataset.tab}"]`).classList.add('active');
            });
        });

        document.addEventListener('keydown', e => {
            if (e.key === 'Escape') { fecharExclusao(); fecharSaida(); fecharLead(); }
        });

        // Voltar para a aba limpa o pisca do título
        document.addEventListener('visibilitychange', () => {
            if (!document.hidden) pararPisca();
        });

        // Se já ativou antes, o botão mostra o estado — mas o AudioContext
        // só volta a funcionar com um clique novo (regra do browser).
        if (localStorage.getItem('crm-alertas') === '1') {
            const btn = $('#btn-alertas');
            btn.textContent = '🔔 Reativar alertas (1 clique)';
            btn.classList.add('on');
        }

        carregar();
        poll();
        pollTimer = setInterval(poll, POLL_MS);
    }

    document.addEventListener('DOMContentLoaded', init);

    return {
        carregar, abrirLead, fecharLead, salvarFicha, registrarContato,
        marcarMensagemEnviada, marcarMensagemEnviadaFicha,
        marcarNoShow, marcarCallRealizada, moverPeloModal, moverPara, reativar, arquivar,
        focar,
        salvarNota, criarTarefa, concluirTarefa,
        abrirSaida, fecharSaida, confirmarSaida,
        abrirExclusao, fecharExclusao, validarExclusao, confirmarExclusao,
        ativarAlertas, atender, dispensarChamada,
    };
})();
