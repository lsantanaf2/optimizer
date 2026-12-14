/* ============================================================
   CRM — quadro, lista, ficha do lead e alerta de lead novo.
   Vanilla JS, sem dependências (mesmo padrão do resto do optimizer).

   A ideia que organiza a tela: todo lead em andamento tem um PRÓXIMO
   PASSO com data (um retorno ou uma call). O card mostra esse passo, a
   fila do dia é feita dele, e cada ação da ficha já pergunta o seguinte.
   Lead sem próximo passo aparece marcado — é o que esfria sem ninguém ver.
   ============================================================ */

const CRM = (() => {
    const CFG = window.CRM_CONFIG || {};
    const ETAPAS = CFG.etapas || [];
    const SLA_META = CFG.slaMetaMin || 15;
    const TZ = 'America/Sao_Paulo';

    // Intervalo do polling. 12s é o compromisso: rápido o bastante para o
    // alerta ser útil, leve o bastante para não ocupar worker do Gunicorn
    // (os 4 workers já atendem as SSE das dashes).
    const POLL_MS = 12000;
    // A cada tantos polls a lista é recarregada inteira: mantém a fila do dia
    // e o trabalho de outra aba em dia sem ninguém apertar "atualizar".
    const POLLS_ATE_RECARREGAR = 5;

    let leads = [];
    let leadAberto = null;         // { lead, submissions, eventos, notas, tarefas }
    let painelAberto = null;       // formulário aberto dentro do bloco de ação
    let ocupado = false;           // trava contra duplo clique nas ações
    let agoraDb = new Date();      // NOW() do banco, vindo da listagem
    let foco = null;               // recorte da fila do dia
    let modoVisao = 'quadro';      // 'quadro' | 'lista'
    let ordemLista = null;         // { col, dir } quando o usuário clica num cabeçalho
    let prefixoForm = '';          // parte comum aos nomes dos formulários
    let lastSeen = null;           // relógio do SERVIDOR, nunca do browser
    let pollTimer = null;
    let pollsSemRecarregar = 0;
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
    const plural = (n, um, varios) => `${n} ${n === 1 ? um : varios}`;

    function fmtDuracao(min) {
        if (min == null) return '—';
        if (min < 60) return `${Math.max(1, Math.round(min))} min`;
        if (min < 1440) return `${(min / 60).toFixed(1).replace('.', ',')} h`;
        return `${Math.round(min / 1440)} d`;
    }

    function fmtMoeda(v) {
        if (v == null || v === '') return '—';
        return Number(v).toLocaleString('pt-BR', {
            style: 'currency', currency: 'BRL', maximumFractionDigits: 2,
        });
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
    // Datas — sempre no horário de Brasília e contra o relógio do BANCO
    // ───────────────────────────────────────────────────────────
    // Regra da casa: "agora" vem do banco, e data digitada é de Brasília.
    // A tela segue as duas: "hoje/amanhã/atrasado" são contados a partir do
    // NOW() que veio na listagem, e todo horário é mostrado em Brasília —
    // mesmo que o computador esteja em outro fuso.
    const fDia = new Intl.DateTimeFormat('en-CA', {
        timeZone: TZ, year: 'numeric', month: '2-digit', day: '2-digit',
    });
    const fHora = new Intl.DateTimeFormat('pt-BR', { timeZone: TZ, hour: '2-digit', minute: '2-digit' });
    const fDiaMes = new Intl.DateTimeFormat('pt-BR', { timeZone: TZ, day: '2-digit', month: '2-digit' });
    const fSemana = new Intl.DateTimeFormat('pt-BR', { timeZone: TZ, weekday: 'short' });
    const fAno = new Intl.DateTimeFormat('pt-BR', { timeZone: TZ, year: '2-digit' });

    // 'YYYY-MM-DD' do dia em Brasília
    const diaBR = (d) => fDia.format(d);

    function diaNum(d) {
        const [y, m, dia] = diaBR(d).split('-').map(Number);
        return Date.UTC(y, m - 1, dia) / 86400000;
    }

    // Quantos dias de calendário faltam (negativo = já passou).
    const diasAte = (iso) => diaNum(new Date(iso)) - diaNum(agoraDb);

    function fmtData(iso, comHora = true) {
        if (!iso) return '—';
        const d = new Date(iso);
        return `${fDiaMes.format(d)}/${fAno.format(d)}` + (comHora ? ' ' + fHora.format(d) : '');
    }

    // "hoje 14:00", "amanhã 09:00", "qui 18/12 10:00", "03/01 09:00"
    function fmtQuando(iso, comHora = true) {
        if (!iso) return '—';
        const d = new Date(iso);
        const dd = diasAte(iso);
        const h = comHora ? ' ' + fHora.format(d) : '';
        if (dd === 0) return 'hoje' + h;
        if (dd === 1) return 'amanhã' + h;
        if (dd === -1) return 'ontem' + h;
        const dm = fDiaMes.format(d);
        if (dd > 1 && dd < 7) return `${fSemana.format(d).replace('.', '')} ${dm}${h}`;
        const outroAno = fAno.format(d) !== fAno.format(agoraDb);
        return dm + (outroAno ? '/' + fAno.format(d) : '') + h;
    }

    // Valor para <input type="datetime-local">: daqui a `dias`, na hora dada.
    function inputEmDias(dias, hora) {
        const d = new Date((diaNum(agoraDb) + dias) * 86400000);   // meia-noite UTC do dia certo
        return `${d.toISOString().slice(0, 10)}T${hora}`;
    }

    function idade(iso) {
        return fmtDuracao((agoraDb - new Date(iso)) / 60000).replace(' ', '');
    }

    // ───────────────────────────────────────────────────────────
    // Respostas do formulário
    // ───────────────────────────────────────────────────────────
    // Rótulo bonito das respostas conhecidas. Esta lista só define a ORDEM e
    // o nome: o que não estiver aqui continua aparecendo, com o rótulo
    // derivado da própria chave. Antes a lista era um filtro, e cada campo
    // novo de LP (tipo de negócio, unidades, leva) sumia da ficha.
    const RESPOSTAS_FORM = [
        ['instagram', 'Instagram'],
        ['website', 'Site'],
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
        'manual', 'origem_manual',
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

    // ───────────────────────────────────────────────────────────
    // Origem — a oferta em que ele se cadastrou, não o utm cru
    // ───────────────────────────────────────────────────────────
    // Os formulários costumam ter um prefixo igual ("Captura SK — salões",
    // "Captura SK — delivery"). No card cabe pouco, então o prefixo comum sai
    // e fica só o que distingue um do outro.
    function calcularPrefixo() {
        const nomes = [...new Set(leads.map(l => l.form_name).filter(Boolean))];
        prefixoForm = '';
        if (nomes.length < 2) return;
        let p = nomes[0];
        nomes.forEach(n => { while (p && !n.startsWith(p)) p = p.slice(0, -1); });
        // Corta no último separador, para não partir uma palavra ao meio.
        const m = p.match(/^.*(\s[—–-]\s|:\s)/);
        prefixoForm = m ? m[0] : '';
    }

    function rotuloOrigem(l) {
        if (l.form_name) {
            const curto = prefixoForm && l.form_name.startsWith(prefixoForm)
                ? l.form_name.slice(prefixoForm.length) : l.form_name;
            return curto.charAt(0).toUpperCase() + curto.slice(1);
        }
        return l.origem_label || 'Direto';
    }

    const chaveOrigem = (l) => l.form_key || (l.manual ? 'manual' : 'direto');

    function montarOrigens() {
        const sel = $('#filtro-origem');
        const atual = sel.value;
        const grupos = new Map();
        leads.forEach(l => {
            const k = chaveOrigem(l);
            if (!grupos.has(k)) {
                grupos.set(k, {
                    rotulo: k === 'manual' ? 'Cadastro manual'
                        : (k === 'direto' ? 'Sem formulário' : rotuloOrigem(l)),
                    n: 0,
                });
            }
            grupos.get(k).n++;
        });
        const opcoes = [...grupos.entries()].sort((a, b) => b[1].n - a[1].n);
        sel.innerHTML = '<option value="">Todas as origens</option>' + opcoes.map(([k, g]) =>
            `<option value="${esc(k)}">${esc(g.rotulo)} (${g.n})</option>`).join('');
        sel.value = grupos.has(atual) ? atual : '';
        // Com uma origem só o filtro não filtra nada: some.
        sel.hidden = opcoes.length < 2;
    }

    // ───────────────────────────────────────────────────────────
    // O estado de um lead, em três perguntas
    // ───────────────────────────────────────────────────────────
    const emAndamento = (l) => l.status === 'ativo' && l.etapa !== 'fechado' && !l.captura_parcial;

    // 1) Qual o próximo passo? (a tarefa pendente que vence primeiro)
    //    'nenhum' = deveria ter e não tem; 'na' = não se aplica.
    function proximo(l) {
        // Negócio encerrado não tem próximo passo, mesmo que tenha sobrado
        // tarefa antiga pendurada nele.
        if (l.status === 'perdido' || (l.status === 'ativo' && l.etapa === 'fechado')) return { k: 'na' };
        if (!l.proxima_tarefa_em) {
            const precisa = emAndamento(l) && l.etapa !== 'novo';
            return { k: precisa ? 'nenhum' : 'na' };
        }
        const dd = diasAte(l.proxima_tarefa_em);
        const call = l.proximo_tipo === 'call';
        if (dd < 0) return { k: 'atrasado', dd, call };
        if (dd === 0) return { k: 'hoje', dd, call, passou: new Date(l.proxima_tarefa_em) < agoraDb };
        return { k: 'futuro', dd, call };
    }

    function textoProximo(l) {
        const p = proximo(l);
        const q = l.proxima_tarefa_em;
        switch (p.k) {
            case 'atrasado':
                return p.call ? `📅 Call de ${fmtQuando(q)} — aconteceu?`
                    : `⏰ Retorno atrasado há ${plural(-p.dd, 'dia', 'dias')}`;
            case 'hoje':
                if (p.call) return p.passou ? `📅 Call das ${fHora.format(new Date(q))} — aconteceu?`
                    : `📅 Call hoje ${fHora.format(new Date(q))}`;
                return '↩ Retorno hoje';
            case 'futuro':
                return p.call ? `📅 Call ${fmtQuando(q)}` : `↩ Retorno ${fmtQuando(q, false)}`;
            case 'nenhum':
                return '⚠ Sem próximo passo';
            default:
                return '';
        }
    }

    // 2) Precisa de atenção agora? Define a cor do card e a ordem na coluna.
    //    Reflete o que há PARA FAZER, não o histórico: antes a borda ficava
    //    vermelha para sempre em quem foi abordado fora do SLA um mês atrás.
    function urgencia(l) {
        if (l.captura_parcial || l.status === 'perdido') return '';
        if (l.status === 'ativo' && l.etapa === 'fechado') return '';
        if (l.status === 'ativo' && l.contato_estado === 'nao_abordado') {
            return (l.aguardando_min || 0) > SLA_META ? 'atrasado' : 'hoje';
        }
        return { atrasado: 'atrasado', hoje: 'hoje', nenhum: 'solto', futuro: 'ok', na: '' }[proximo(l).k];
    }

    const PESO = { atrasado: 0, hoje: 1, solto: 2, ok: 3, '': 4 };

    function porUrgencia(a, b) {
        const d = PESO[urgencia(a)] - PESO[urgencia(b)];
        if (d) return d;
        if (a.proxima_tarefa_em && b.proxima_tarefa_em) {
            return new Date(a.proxima_tarefa_em) - new Date(b.proxima_tarefa_em);
        }
        return new Date(b.created_at) - new Date(a.created_at);
    }

    // 3) Em que pé está a conversa? Uma linha, em português.
    function situacao(l) {
        if (l.captura_parcial) return { t: 'Abandonou o formulário', tom: 'aviso' };
        if (l.status === 'perdido') {
            return { t: 'Perdido' + (l.motivo_perda_label ? ' · ' + l.motivo_perda_label : ''), tom: 'ruim' };
        }
        if (l.status === 'timing_errado') return { t: 'Em espera', tom: 'neutro' };
        if (l.etapa === 'fechado') {
            return { t: 'Fechado' + (l.valor_fechado ? ' · ' + fmtMoeda(l.valor_fechado) : ''), tom: 'bom' };
        }
        if (l.contato_estado === 'nao_abordado') {
            return {
                t: `Esperando há ${fmtDuracao(l.aguardando_min)}`,
                tom: (l.aguardando_min || 0) > SLA_META ? 'ruim' : 'aviso',
            };
        }
        if (l.etapa === 'proposta') {
            return { t: 'Proposta enviada' + (l.valor_proposta ? ' · ' + fmtMoeda(l.valor_proposta) : ''), tom: 'neutro' };
        }
        if (l.etapa === 'call_agendada') {
            if (l.proximo_tipo === 'call') return { t: 'Call marcada', tom: 'bom' };
            if (l.call_estado === 'call_realizada') return { t: 'Call feita', tom: 'bom' };
            if (l.call_estado === 'no_show') return { t: 'Não apareceu na call', tom: 'ruim' };
            return { t: 'Call sem horário', tom: 'aviso' };
        }
        if (l.contato_estado === 'respondeu') return { t: 'Em conversa', tom: 'bom' };
        const n = l.tentativas || 1;
        return { t: `Sem resposta · ${plural(n, 'tentativa', 'tentativas')}`, tom: 'neutro' };
    }

    // ───────────────────────────────────────────────────────────
    // Carga e filtros
    // ───────────────────────────────────────────────────────────
    async function carregar() {
        const periodo = $('#filtro-periodo').value;
        const arquivados = $('#filtro-arquivados').checked ? '1' : '0';
        try {
            // Vêm todos os status e os abandonos: visão, busca e origem são
            // filtros de tela. Assim a fila do dia enxerga também quem está
            // em espera com retorno vencendo.
            const data = await api(`/api/crm/leads?periodo=${periodo}&arquivados=${arquivados}&parciais=1`);
            leads = data.leads || [];
            // "Hoje" é o dia do BANCO. O relógio do navegador é do visitante e
            // o da aplicação já esteve 102s atrás.
            agoraDb = data.agora_db ? new Date(data.agora_db) : new Date();
            pollsSemRecarregar = 0;
            calcularPrefixo();
            montarOrigens();
            render();
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        }
    }

    const semAcento = (s) => String(s || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();

    function casaBusca(l, termo) {
        if (!termo) return true;
        const digitos = termo.replace(/\D/g, '');
        if (digitos.length >= 3 && (l.whatsapp_e164 || '').replace(/\D/g, '').includes(digitos)) return true;
        const alvo = semAcento([l.nome, l.empresa_segmento, l.email, l.whatsapp_display].join(' '));
        return semAcento(termo).split(/\s+/).filter(Boolean).every(p => alvo.includes(p));
    }

    // Recortes da fila do dia. Abandono fica fora de todos: não é fila de
    // trabalho, é material para decidir se vale abordar.
    const naFila = (l) => !l.captura_parcial && !l.arquivado_em && l.status !== 'perdido';
    const RECORTES = {
        abordar: l => naFila(l) && l.status === 'ativo' && l.contato_estado === 'nao_abordado',
        atrasados: l => naFila(l) && proximo(l).k === 'atrasado',
        hoje: l => naFila(l) && proximo(l).k === 'hoje',
        soltos: l => naFila(l) && proximo(l).k === 'nenhum',
    };

    const VISOES = {
        // Em espera com retorno vencendo entra aqui: chegou a hora de retomar.
        andamento: l => l.status === 'ativo'
            || (l.status === 'timing_errado' && ['atrasado', 'hoje'].includes(proximo(l).k)),
        espera: l => l.status === 'timing_errado',
        perdidos: l => l.status === 'perdido',
        todos: () => true,
    };

    // Leads que passam por busca e origem (sem olhar visão nem foco).
    function daBusca() {
        const termo = $('#filtro-busca').value.trim();
        const origem = $('#filtro-origem').value;
        return leads.filter(l => (!origem || chaveOrigem(l) === origem) && casaBusca(l, termo));
    }

    // O que está na tela agora (fora a coluna de abandonos).
    function visiveis() {
        const base = daBusca().filter(l => !l.captura_parcial);
        if (foco) return base.filter(RECORTES[foco]);
        return base.filter(VISOES[$('#filtro-visao').value] || VISOES.andamento);
    }

    // ───────────────────────────────────────────────────────────
    // Card
    // ───────────────────────────────────────────────────────────
    function cardHtml(l) {
        const s = situacao(l);
        const p = proximo(l);
        const tags = [];
        if (l.status === 'timing_errado') tags.push('<span class="crm-tag espera">⏸ em espera</span>');
        if (l.arquivado_em) tags.push('<span class="crm-tag">📦 arquivado</span>');
        if (l.faturamento_faixa) {
            // Rótulo declarado, não o número estimado: "Até 20 mil" diz mais
            // para qualificar do que "10000".
            tags.push(`<span class="crm-tag faturamento">💰 ${esc(l.faturamento_faixa)}</span>`);
        }
        if (l.submissions_count > 1) {
            tags.push(`<span class="crm-tag recorrente">${l.submissions_count}x cadastrou</span>`);
        }
        if (l.qualificado === true) tags.push('<span class="crm-tag qualificado">qualificado</span>');
        if (l.qualificado === false) tags.push('<span class="crm-tag">fora do perfil</span>');

        const sub = [l.empresa_segmento, rotuloOrigem(l)].filter(Boolean).join(' · ');
        const prox = textoProximo(l);

        // Marcar a 1ª mensagem precisa ser 1 clique, no próprio card: se
        // depender de abrir a ficha e preencher canal/resultado, esquece-se
        // justamente nos dias cheios — foi assim que o SLA ficou errado antes.
        const botaoMsg = (l.contato_estado === 'nao_abordado' && l.status === 'ativo')
            ? `<button class="card-acao" title="Marca que você mandou a primeira mensagem e agenda o retorno para amanhã"
                       onclick="event.stopPropagation();CRM.primeiraMensagem('${l.id}', this)">
                 📨 1ª mensagem enviada
               </button>`
            : '';

        return `
        <div class="lead-card" draggable="true" data-id="${l.id}" data-urg="${urgencia(l)}"
             data-status="${esc(l.status)}" data-parcial="${l.captura_parcial ? 1 : 0}"
             onclick="CRM.abrirLead('${l.id}')">
            <div class="lc-topo">
                <span class="lc-nome">${esc(l.nome || 'Sem nome')}</span>
                <span class="lc-idade" title="Entrou em ${fmtData(l.created_at)}">${idade(l.created_at)}</span>
            </div>
            ${sub ? `<div class="lc-sub">${esc(sub)}</div>` : ''}
            <div class="lc-sit tom-${s.tom}"><i></i>${esc(s.t)}</div>
            ${prox ? `<div class="lc-prox px-${p.k}">${esc(prox)}</div>` : ''}
            ${tags.length ? `<div class="lead-card-tags">${tags.join('')}</div>` : ''}
            ${botaoMsg}
            <a class="lc-wa" href="${esc(linkWhats(l))}" target="_blank" rel="noopener"
               title="Abrir a conversa no WhatsApp (${esc(l.whatsapp_display || '')})"
               onclick="event.stopPropagation()">💬</a>
        </div>`;
    }

    // ───────────────────────────────────────────────────────────
    // Fila do dia e resumo
    // ───────────────────────────────────────────────────────────
    function renderHoje() {
        const painel = $('#crm-hoje');
        Object.keys(RECORTES).forEach(k => {
            const n = leads.filter(RECORTES[k]).length;
            $('#hoje-' + k).textContent = n;
            const botao = painel.querySelector(`[data-hoje="${k}"]`);
            botao.classList.toggle('vazio', n === 0);
            botao.classList.toggle('ativo', foco === k);
        });
        $('#hoje-limpar').style.display = foco ? 'inline-flex' : 'none';
    }

    function renderResumo() {
        const base = leads.filter(l => !l.captura_parcial && !l.arquivado_em);
        const andamento = base.filter(emAndamento);
        const emProposta = andamento.filter(l => l.etapa === 'proposta')
            .reduce((s, l) => s + (Number(l.valor_proposta) || 0), 0);
        const espera = base.filter(l => l.status === 'timing_errado').length;
        const partes = [`${andamento.length} em andamento`];
        if (emProposta > 0) partes.push(`${fmtMoeda(emProposta)} em propostas`);
        if (espera) partes.push(`${espera} em espera`);
        $('#crm-resumo').textContent = partes.join(' · ');
    }

    function focar(tipo) {
        foco = (foco === tipo) ? null : tipo;
        render();
    }

    function modo(m) {
        modoVisao = m;
        document.querySelectorAll('#modo-visao button').forEach(b =>
            b.classList.toggle('ativo', b.dataset.modo === m));
        render();
    }

    // ───────────────────────────────────────────────────────────
    // Quadro
    // ───────────────────────────────────────────────────────────
    function render() {
        renderHoje();
        renderResumo();
        const lista = visiveis();
        renderVazio(lista.length);
        $('#kanban').hidden = modoVisao !== 'quadro';
        $('#crm-lista').hidden = modoVisao !== 'lista';
        if (modoVisao === 'lista') { renderLista(lista); return; }

        const vazio = (txt) => `<div class="kanban-empty">${txt}</div>`;

        // Abandono em coluna própria: não é etapa do funil, é quem nem enviou.
        const col = $('[data-etapa="abandono"]');
        const mostrarAbandono = $('#filtro-parciais').checked && !foco;
        col.hidden = !mostrarAbandono;
        if (mostrarAbandono) {
            const parciais = daBusca().filter(l => l.captura_parcial);
            $('[data-count="abandono"]').textContent = parciais.length;
            $('[data-body="abandono"]').innerHTML = parciais.length
                ? parciais.map(cardHtml).join('') : vazio('Ninguém abandonou no período.');
        }

        ETAPAS.forEach(etapa => {
            const doEtapa = lista.filter(l => l.etapa === etapa).sort(porUrgencia);
            $(`[data-count="${etapa}"]`).textContent = doEtapa.length;
            // Dinheiro na coluna: quanto há em proposta, quanto já fechou.
            const campo = etapa === 'proposta' ? 'valor_proposta'
                : (etapa === 'fechado' ? 'valor_fechado' : null);
            const soma = campo ? doEtapa.reduce((s, l) => s + (Number(l[campo]) || 0), 0) : 0;
            $(`[data-valor="${etapa}"]`).textContent = soma > 0 ? fmtMoeda(soma) : '';
            $(`[data-body="${etapa}"]`).innerHTML = doEtapa.length
                ? doEtapa.map(cardHtml).join('') : vazio('—');
        });
    }

    // Nada na tela: diz por quê e oferece a saída. O caso comum é procurar
    // um perdido ou fechado antigo com o histórico limitado a 30 dias.
    function renderVazio(n) {
        const el = $('#crm-vazio');
        const periodo = $('#filtro-periodo');
        el.hidden = n > 0;
        if (n > 0) return;
        const limitado = periodo.value !== 'tudo';
        const texto = (leads.length || limitado)
            ? 'Nenhum lead com esses filtros.'
            : 'Nenhum lead ainda. Eles chegam aqui quando alguém preenche um formulário — ou cadastre com “+ Novo lead”.';
        el.innerHTML = texto + (limitado
            ? ` O histórico está limitado a ${esc(periodo.selectedOptions[0].textContent.replace('Histórico: ', ''))}.
               <button type="button" class="crm-link" onclick="CRM.verTudo()">Ver todo o histórico</button>`
            : '');
    }

    function verTudo() {
        $('#filtro-periodo').value = 'tudo';
        carregar();
    }

    // ───────────────────────────────────────────────────────────
    // Lista — a mesma seleção do quadro, em tabela ordenável
    // ───────────────────────────────────────────────────────────
    const COLUNAS = {
        nome: l => semAcento(l.nome),
        etapa: l => ETAPAS.indexOf(l.etapa),
        situacao: l => situacao(l).t,
        proximo: l => (l.proxima_tarefa_em ? new Date(l.proxima_tarefa_em).getTime() : Infinity),
        origem: l => semAcento(rotuloOrigem(l)),
        entrada: l => new Date(l.created_at).getTime(),
        parado: l => (l.parado_dias == null ? -1 : l.parado_dias),
        valor: l => Number(l.valor_fechado || l.valor_proposta) || 0,
    };

    function renderLista(lista) {
        const linhas = lista.slice();
        if (ordemLista) {
            const f = COLUNAS[ordemLista.col];
            linhas.sort((a, b) => {
                const va = f(a), vb = f(b);
                const d = (typeof va === 'string') ? va.localeCompare(vb, 'pt-BR') : va - vb;
                return ordemLista.dir === 'asc' ? d : -d;
            });
        } else {
            linhas.sort(porUrgencia);
        }
        document.querySelectorAll('#crm-lista th').forEach(th => {
            th.dataset.ord = ordemLista && ordemLista.col === th.dataset.col ? ordemLista.dir : '';
        });
        $('#crm-lista-corpo').innerHTML = linhas.map(l => {
            const s = situacao(l);
            const p = proximo(l);
            const valor = l.valor_fechado || l.valor_proposta;
            return `
            <tr data-urg="${urgencia(l)}" onclick="CRM.abrirLead('${l.id}')">
                <td><b>${esc(l.nome || 'Sem nome')}</b>
                    <div class="td-sub">${esc(l.empresa_segmento || '')}</div></td>
                <td>${esc(l.etapa_label || '')}${l.status === 'timing_errado' ? ' <span class="crm-tag espera">⏸</span>' : ''}</td>
                <td><span class="lc-sit tom-${s.tom}"><i></i>${esc(s.t)}</span></td>
                <td><span class="lc-prox px-${p.k}">${esc(textoProximo(l)) || '—'}</span></td>
                <td>${esc(rotuloOrigem(l))}</td>
                <td>${fmtData(l.created_at, false)}</td>
                <td class="num">${emAndamento(l) && l.parado_dias != null ? l.parado_dias + ' d' : '—'}</td>
                <td class="num">${valor ? fmtMoeda(valor) : '—'}</td>
            </tr>`;
        }).join('') || '<tr><td colspan="8" class="kanban-empty">Nenhum lead com esses filtros.</td></tr>';
    }

    function ordenarLista(col) {
        if (!COLUNAS[col]) return;
        // 1º clique desc (maior/mais recente em cima), 2º asc, 3º volta ao padrão.
        const textual = ['nome', 'situacao', 'origem', 'etapa', 'proximo'].includes(col);
        const primeira = textual ? 'asc' : 'desc';
        if (!ordemLista || ordemLista.col !== col) ordemLista = { col, dir: primeira };
        else if (ordemLista.dir === primeira) ordemLista.dir = primeira === 'asc' ? 'desc' : 'asc';
        else ordemLista = null;
        render();
    }

    // ───────────────────────────────────────────────────────────
    // Exportar o que está na tela
    // ───────────────────────────────────────────────────────────
    function exportar() {
        const lista = visiveis().sort(porUrgencia);
        if (!lista.length) { mostrarToast('Nenhum lead na tela para exportar'); return; }
        const cab = ['Nome', 'WhatsApp', 'E-mail', 'Empresa/segmento', 'Etapa', 'Status', 'Situação',
            'Próximo passo', 'Data do próximo passo', 'Origem', 'utm_source', 'utm_campaign',
            'Entrou em', 'Dias parado', 'Valor proposta', 'Valor fechado'];
        const num = (v) => (v == null || v === '' ? '' : String(v).replace('.', ','));
        const linhas = lista.map(l => [
            l.nome, l.whatsapp_display, l.email, l.empresa_segmento, l.etapa_label, l.status_label,
            situacao(l).t, textoProximo(l).replace(/^[^\wÀ-ú]+\s*/, ''),
            l.proxima_tarefa_em ? fmtData(l.proxima_tarefa_em) : '',
            rotuloOrigem(l), l.utm_source, l.utm_campaign, fmtData(l.created_at),
            l.parado_dias, num(l.valor_proposta), num(l.valor_fechado),
        ]);
        // Célula que começa com = + - @ é lida como fórmula pelo Excel: o
        // nome vem de formulário público, então neutraliza.
        const cel = (v) => {
            let s = String(v == null ? '' : v);
            if (/^[=+\-@\t\r]/.test(s) && !/^[+\-]?[\d\s().,-]+$/.test(s)) s = "'" + s;
            return '"' + s.replace(/"/g, '""') + '"';
        };
        const csv = '﻿' + [cab, ...linhas].map(r => r.map(cel).join(';')).join('\r\n');
        const a = document.createElement('a');
        a.href = URL.createObjectURL(new Blob([csv], { type: 'text/csv;charset=utf-8' }));
        a.download = `leads-${diaBR(agoraDb)}.csv`;
        document.body.appendChild(a);
        a.click();
        setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 500);
    }

    // ───────────────────────────────────────────────────────────
    // Arrastar e soltar (HTML5 nativo — sem biblioteca)
    // ───────────────────────────────────────────────────────────
    // Etapa que precisa de uma informação (hora da call, valor) não é só
    // soltar o card: abre a ficha já no formulário certo.
    const PAINEL_DA_ETAPA = { call_agendada: 'call', proposta: 'proposta', fechado: 'fechou' };

    function ligarDragDrop() {
        const quadro = $('#kanban');
        quadro.addEventListener('dragstart', e => {
            const card = e.target.closest && e.target.closest('.lead-card');
            if (!card) return;
            e.dataTransfer.setData('text/plain', card.dataset.id);
            card.classList.add('dragging');
        });
        quadro.addEventListener('dragend', e => {
            const card = e.target.closest && e.target.closest('.lead-card');
            if (card) card.classList.remove('dragging');
            document.querySelectorAll('.kanban-col.drag-over').forEach(c => c.classList.remove('drag-over'));
        });
        document.querySelectorAll('.kanban-col').forEach(col => {
            if (col.dataset.etapa === 'abandono') return;      // ninguém "vira" abandono
            col.addEventListener('dragover', e => { e.preventDefault(); col.classList.add('drag-over'); });
            col.addEventListener('dragleave', e => {
                if (!col.contains(e.relatedTarget)) col.classList.remove('drag-over');
            });
            col.addEventListener('drop', async e => {
                e.preventDefault();
                col.classList.remove('drag-over');
                const id = e.dataTransfer.getData('text/plain');
                const etapa = col.dataset.etapa;
                const lead = leads.find(l => l.id === id);
                if (!lead || (lead.etapa === etapa && !lead.captura_parcial)) return;
                if (PAINEL_DA_ETAPA[etapa]) { abrirLead(id, PAINEL_DA_ETAPA[etapa]); return; }
                await mover(id, { etapa });
            });
        });
    }

    async function primeiraMensagem(id, btn) {
        const rotulo = btn && btn.textContent;
        if (btn) { btn.disabled = true; btn.textContent = 'marcando…'; }
        try {
            // Canal whatsapp, sem resposta: preenche primeira_tentativa_em e
            // tira o lead de Novo. O retorno de amanhã vai junto — sem ele a
            // primeira mensagem era também a última.
            const data = await api(`/api/crm/leads/${id}/contato`, {
                method: 'POST',
                body: JSON.stringify({ canal: 'whatsapp', resultado: 'sem_resposta', proximo_dias: 1 }),
            });
            substituirLead(data.lead);
            render();
            if (leadAberto && leadAberto.lead.id === id) await recarregarFicha(id);
            mostrarToast('📨 1ª mensagem marcada · retorno amanhã');
        } catch (e) {
            if (btn) { btn.disabled = false; btn.textContent = rotulo; }
            mostrarToast('❌ ' + e.message);
        }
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
        if (!lead) return;
        const i = leads.findIndex(l => l.id === lead.id);
        if (i >= 0) leads[i] = lead; else leads.unshift(lead);
    }

    // ───────────────────────────────────────────────────────────
    // WhatsApp — mensagem já escrita
    // ───────────────────────────────────────────────────────────
    // Ficam no navegador (localStorage): é preferência de quem atende.
    const MSGS_PADRAO = {
        abertura: 'Oi {nome}, tudo bem? Recebi seu cadastro e queria entender melhor o que você precisa. Pode falar agora?',
        retorno: 'Oi {nome}, tudo bem? Passando para saber se você viu minha mensagem. Consegue falar hoje?',
    };

    function mensagens() {
        try {
            const salvo = JSON.parse(localStorage.getItem('crm-msgs') || 'null');
            if (salvo && typeof salvo === 'object') return { ...MSGS_PADRAO, ...salvo };
        } catch (e) { /* JSON quebrado: volta ao padrão */ }
        return { ...MSGS_PADRAO };
    }

    function primeiroNome(l) {
        const n = String(l.nome || '').trim().split(/\s+/)[0] || '';
        return n ? n.charAt(0).toUpperCase() + n.slice(1).toLowerCase() : '';
    }

    function textoWhats(l) {
        const m = mensagens();
        let texto = '';
        // A abertura fala em "recebi seu cadastro": não serve para quem foi
        // cadastrado à mão, então nesse caso a conversa abre em branco.
        if (l.contato_estado === 'nao_abordado') texto = l.manual ? '' : m.abertura;
        else if (l.contato_estado === 'sem_resposta' && l.status === 'ativo') texto = m.retorno;
        return String(texto || '').replace(/\{nome\}/g, primeiroNome(l))
            .replace(/\s+,/g, ',').replace(/\s{2,}/g, ' ').trim();
    }

    function linkWhats(l) {
        const base = l.whatsapp_link || '#';
        const texto = textoWhats(l);
        return texto ? `${base}?text=${encodeURIComponent(texto)}` : base;
    }

    // Conversa na ficha. Busca à parte: a ficha abre sem esperar por ela.
    // Abre com as últimas 5; subir a rolagem (ou o link) traz as anteriores.
    const CONVERSA_MS = 20000;
    const CONVERSA_INICIAL = 5;
    const CONVERSA_PASSO = 20;
    let conversaDe = null;      // lead cuja conversa está na tela
    let conversaVista = '';     // o que já foi desenhado: sem novidade, não mexe na rolagem
    let conversaLimite = CONVERSA_INICIAL;
    let conversaTemMais = false;
    let conversaPedido = 0;     // só a resposta do pedido mais novo vale
    let conversaTopo = 0;

    async function carregarConversa() {
        const caixa = $('#ml-conversa');
        if (!caixa || !leadAberto) return;
        const id = leadAberto.lead.id;
        if (conversaDe !== id) {
            conversaDe = id;
            conversaVista = '';
            conversaLimite = CONVERSA_INICIAL;
            conversaTemMais = false;
            caixa.innerHTML = '<div class="vazia">Carregando…</div>';
            // Rascunho de um lead não pode sobrar para o seguinte.
            $('#cv-texto').value = '';
        }
        const pedido = ++conversaPedido;
        const limite = conversaLimite;
        let data = null;
        let erro = '';
        try {
            data = await api(`/api/crm/leads/${id}/conversa?limite=${limite}`);
        } catch (e) {
            erro = e.message;
        }
        // Trocou de lead, ou já há um pedido mais novo: esta resposta não vale.
        if (!leadAberto || leadAberto.lead.id !== id || conversaDe !== id || pedido !== conversaPedido) return;
        if (!data) {
            // Falha numa atualização não apaga o que já estava na tela.
            if (!conversaVista) caixa.innerHTML = `<div class="vazia">${esc(erro)}</div>`;
            else conversaLimite = Math.max(CONVERSA_INICIAL, caixa.querySelectorAll('.msg').length);
            return;
        }
        const msgs = data.mensagens || [];
        const assinatura = JSON.stringify([msgs, data.tem_mais]);
        if (assinatura === conversaVista) return;
        const doFim = caixa.scrollHeight - caixa.scrollTop;
        const noFim = !conversaVista || doFim - caixa.clientHeight < 40;
        const antes = caixa.querySelectorAll('.msg').length;
        const maisAntigas = !!antes && limite > antes && msgs.length > antes + 1;
        conversaVista = assinatura;
        conversaTemMais = !!data.tem_mais;
        caixa.innerHTML = (conversaTemMais
            ? '<button type="button" class="anteriores" onclick="CRM.conversaAnteriores()">Ver anteriores</button>' : '')
            + (msgs.map(m => `<div class="msg ${m.de_mim ? 'minha' : ''}">${esc(m.texto)}<span
            class="quando">${m.de_mim ? 'Você · ' : ''}${fmtData(m.ts * 1000)}</span></div>`).join('')
            || '<div class="vazia">Nenhuma mensagem desde 14/12/2026, quando a gravação foi ligada.</div>');
        // Anteriores entram por cima: mantém na tela o que a pessoa estava lendo.
        caixa.scrollTop = noFim && !maisAntigas ? caixa.scrollHeight : caixa.scrollHeight - doFim;
        conversaTopo = caixa.scrollTop;
    }

    function conversaAnteriores() {
        if (!conversaTemMais) return;
        conversaTemMais = false;        // até a resposta chegar, não pede de novo
        conversaLimite += CONVERSA_PASSO;
        const b = $('#ml-conversa .anteriores');
        if (b) b.textContent = 'Carregando…';
        carregarConversa().then(() => {
            const r = $('#ml-conversa .anteriores');
            if (r && r.textContent === 'Carregando…') { r.textContent = 'Ver anteriores'; conversaTemMais = true; }
        });
    }

    function ligarConversa() {
        const caixa = $('#ml-conversa');
        if (!caixa) return;
        caixa.addEventListener('scroll', () => {
            const subindo = caixa.scrollTop < conversaTopo;
            conversaTopo = caixa.scrollTop;
            if (subindo && caixa.scrollTop < 30) conversaAnteriores();
        });
        // Com 5 mensagens curtas não há o que rolar: a roda para cima também vale.
        caixa.addEventListener('wheel', e => {
            if (e.deltaY < 0 && caixa.scrollHeight <= caixa.clientHeight) conversaAnteriores();
        }, { passive: true });
        $('#cv-texto').addEventListener('keydown', e => {
            if (e.key !== 'Enter' || e.shiftKey || e.isComposing) return;
            e.preventDefault();
            if (!e.repeat) enviarNaConversa();
        });
    }

    async function enviarNaConversa() {
        if (!leadAberto || enviandoWhats) return;
        const campo = $('#cv-texto');
        const btn = $('#cv-enviar');
        const id = leadAberto.lead.id;
        const texto = campo.value.trim();
        if (!texto || conversaDe !== id) return;
        enviandoWhats = true;
        campo.readOnly = true;
        btn.disabled = true;
        btn.textContent = 'Enviando…';
        let data = null;
        try {
            data = await api(`/api/crm/leads/${id}/whatsapp`, {
                method: 'POST', body: JSON.stringify({ texto, em_conversa: true }),
            });
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        } finally {
            enviandoWhats = false;
            campo.readOnly = false;
            btn.disabled = false;
            btn.textContent = 'Enviar';
        }
        if (!data) return;              // deu erro: o texto fica no campo
        if (!data.registrado) mostrarToast('⚠️ A mensagem saiu, mas não ficou registrada. Não envie de novo.');
        if (data.lead) substituirLead(data.lead);
        render();
        if (!leadAberto || leadAberto.lead.id !== id) return;
        campo.value = '';
        campo.focus();
        $('#ml-conversa').scrollTop = $('#ml-conversa').scrollHeight;
        carregarConversa();
        recarregarFicha(id);
    }

    // Envio pelo número business, sem sair do CRM. O lead fica preso na
    // abertura da janela: trocar de ficha no meio não muda o destinatário.
    let envioPara = null;
    let enviandoWhats = false;

    function abrirEnvio() {
        if (!leadAberto || enviandoWhats) return;
        const l = leadAberto.lead;
        envioPara = l.id;
        $('#ev-para').textContent = `${l.nome || 'Sem nome'} · ${l.whatsapp_display || ''}`;
        $('#ev-texto').value = textoWhats(l);
        $('#ev-prazo').value = '1';
        $('#modal-envio').classList.add('open');
        setTimeout(() => $('#ev-texto').focus(), 60);
    }

    function fecharEnvio() {
        if (enviandoWhats) return;
        $('#modal-envio').classList.remove('open');
        envioPara = null;
    }

    async function confirmarEnvio() {
        if (!envioPara || enviandoWhats) return;
        const texto = $('#ev-texto').value.trim();
        if (!texto) { mostrarToast('Escreva a mensagem'); return; }
        const id = envioPara;
        const prazo = $('#ev-prazo').value;
        const btn = $('#ev-enviar');
        enviandoWhats = true;
        btn.disabled = true;
        btn.textContent = 'Enviando…';
        let data = null;
        try {
            data = await api(`/api/crm/leads/${id}/whatsapp`, {
                method: 'POST',
                body: JSON.stringify({ texto, ...(prazo ? { proximo_dias: Number(prazo) } : {}) }),
            });
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        } finally {
            enviandoWhats = false;
            btn.disabled = false;
            btn.textContent = 'Enviar agora';
        }
        if (!data) return;
        fecharEnvio();
        mostrarToast(data.registrado ? '📤 Mensagem enviada e registrada'
            : '⚠️ A mensagem saiu, mas não ficou registrada. Não envie de novo.');
        if (data.lead) substituirLead(data.lead);
        render();
        await recarregarFicha(id);
        carregarConversa();
    }

    function abrirMensagens() {
        const m = mensagens();
        $('#mm-abertura').value = m.abertura;
        $('#mm-retorno').value = m.retorno;
        $('#modal-msgs').classList.add('open');
    }

    function fecharMensagens() { $('#modal-msgs').classList.remove('open'); }

    function salvarMensagens() {
        localStorage.setItem('crm-msgs', JSON.stringify({
            abertura: $('#mm-abertura').value.trim(),
            retorno: $('#mm-retorno').value.trim(),
        }));
        fecharMensagens();
        render();
        if (leadAberto) renderFicha();
        mostrarToast('✅ Mensagens salvas');
    }

    function restaurarMensagens() {
        $('#mm-abertura').value = MSGS_PADRAO.abertura;
        $('#mm-retorno').value = MSGS_PADRAO.retorno;
    }

    // Abriu o WhatsApp de um lead ainda não abordado: o passo seguinte é
    // marcar que a mensagem saiu. Chama a atenção para o botão.
    function cliqueWhats() {
        if (!leadAberto || leadAberto.lead.contato_estado !== 'nao_abordado') return;
        const btn = $('#ml-acao .crm-btn.primary');
        if (btn) btn.classList.add('pulsar');
    }

    async function copiarFone() {
        if (!leadAberto) return;
        try {
            await navigator.clipboard.writeText(leadAberto.lead.whatsapp_display || '');
            mostrarToast('📋 WhatsApp copiado');
        } catch (e) {
            mostrarToast('Não consegui copiar — selecione o número.');
        }
    }

    // ───────────────────────────────────────────────────────────
    // Ficha do lead
    // ───────────────────────────────────────────────────────────
    async function abrirLead(id, painel) {
        try {
            const data = await api(`/api/crm/leads/${id}`);
            leadAberto = data;
            painelAberto = painel || null;
            substituirLead(data.lead);
            renderFicha();
            $('#n-texto').value = '';
            $('#modal-lead').classList.add('open');
            carregarConversa();
            document.body.style.overflow = 'hidden';
            // O endereço passa a apontar para o lead: dá para recarregar a
            // página ou mandar o link para alguém da equipe.
            history.replaceState(null, '', `${location.pathname}?lead=${id}`);
            if (painelAberto) focarPainel();
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        }
    }

    function fecharLead() {
        $('#modal-lead').classList.remove('open');
        document.body.style.overflow = '';
        leadAberto = null;
        painelAberto = null;
        conversaDe = null;
        history.replaceState(null, '', location.pathname);
    }

    async function recarregarFicha(id) {
        if (!leadAberto || leadAberto.lead.id !== id) return;
        try {
            const data = await api(`/api/crm/leads/${id}`);
            if (!leadAberto || leadAberto.lead.id !== id) return;
            leadAberto = data;
            substituirLead(data.lead);
            renderFicha();
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        }
    }

    // Tarefas pendentes do lead aberto: a call e o retorno (um de cada, no máximo).
    function pendentes() {
        const ts = ((leadAberto && leadAberto.tarefas) || []).filter(t => t.status === 'pendente');
        return {
            call: ts.find(t => t.tipo === 'call') || null,
            retorno: ts.find(t => t.tipo !== 'call') || null,
        };
    }

    function renderCabecalho() {
        const l = leadAberto.lead;
        $('#ml-nome').textContent = l.nome || 'Sem nome';
        const sub = [l.whatsapp_display, l.empresa_segmento, rotuloOrigem(l),
            'entrou em ' + fmtData(l.created_at)].filter(Boolean).map(esc);
        if (l.submissions_count > 1) sub.push(`<b>${l.submissions_count}x cadastrou</b>`);
        if (l.arquivado_em) sub.push('<b>📦 arquivado</b>');
        $('#ml-sub').innerHTML = sub.join(' · ');
        $('#ml-whats').href = linkWhats(l);
        $('#btn-arquivar').textContent = l.arquivado_em ? '📦 Desarquivar' : '📦 Arquivar';
    }

    function renderTrilha() {
        const l = leadAberto.lead;
        const atual = ETAPAS.indexOf(l.etapa);
        const fora = l.status !== 'ativo';
        $('#ml-trilha').innerHTML = ETAPAS.map((e, i) => `
            <button type="button" class="trilha-passo ${i < atual ? 'feito' : ''} ${i === atual ? 'atual' : ''}"
                    ${i === atual ? 'disabled' : `title="Mover para ${esc(CFG.etapaLabels[e] || e)}"`}
                    onclick="CRM.moverEtapa('${e}')">${esc(CFG.etapaLabels[e] || e)}</button>`).join('')
            + (fora ? `<span class="trilha-fora">${esc(l.status_label)}</span>` : '');
    }

    // ── O que fazer agora ───────────────────────────────────────
    const b = (rotulo, acao, classe = '') =>
        `<button type="button" class="crm-btn ${classe}" onclick="CRM.${acao}">${rotulo}</button>`;

    // O bloco muda conforme a etapa E o que já aconteceu nela: "call
    // agendada" não é uma tela só — antes da hora, depois da hora, feita e
    // no-show pedem perguntas diferentes.
    function estadoAcao() {
        const l = leadAberto.lead;
        const pend = pendentes();
        // Saídas do funil ficam à direita, separadas do que faz o lead andar.
        const direita = (html) => `<span class="acao-saida">${html}</span>`;
        const saida = direita(b('⏸ Retomar depois', "painel('espera')")
            + b('✖ Não vai fechar', "painel('perdido')", 'danger'));

        if (l.status === 'perdido') {
            return {
                titulo: 'Perdido' + (l.motivo_perda_label ? ' · ' + l.motivo_perda_label : ''),
                texto: l.motivo_saida || 'Sem anotação.',
                botoes: b('↩ Reabrir', 'reabrir()'),
            };
        }
        if (l.status === 'timing_errado') {
            return {
                titulo: 'Em espera',
                texto: (pend.retorno ? `Retomar ${fmtQuando(pend.retorno.due_at)}.` : 'Sem data para retomar.')
                    + (l.motivo_saida ? ' ' + l.motivo_saida : ''),
                botoes: b('↩ Retomar agora', 'reabrir()', 'primary')
                    + b('📅 Mudar a data', "painel('retorno')")
                    + direita(b('✖ Não vai fechar', "painel('perdido')", 'danger')),
                semProximo: true,
            };
        }
        if (l.captura_parcial) {
            return {
                titulo: 'Abandonou o formulário',
                texto: 'Digitou o WhatsApp e saiu sem enviar. Se você abordar, ele entra no funil como lead.',
                botoes: b('📨 Marquei a 1ª mensagem', `primeiraMensagem('${l.id}', this)`, 'primary')
                    + b('📞 Outro contato…', "painel('contato')"),
                semProximo: true,
            };
        }
        if (l.etapa === 'fechado') {
            return {
                titulo: 'Fechado 🏆',
                texto: l.valor_fechado
                    ? fmtMoeda(l.valor_fechado) + (l.data_fechamento ? ' · ' + fmtData(l.data_fechamento, false) : '')
                    : 'Falta o valor fechado: é ele que vira receita nas métricas.',
                botoes: l.valor_fechado ? '' : b('Informar o valor', "painel('fechou')", 'primary'),
                semProximo: true,
            };
        }
        if (l.contato_estado === 'nao_abordado') {
            return {
                titulo: 'Fale com ele agora',
                texto: `Esperando há ${fmtDuracao(l.aguardando_min)}. A meta é abordar em até ${SLA_META} min.`,
                botoes: b('📨 Marquei a 1ª mensagem', `primeiraMensagem('${l.id}', this)`, 'primary')
                    + b('📞 Outro contato…', "painel('contato')")
                    + saida,
                semProximo: true,
            };
        }
        if (l.etapa === 'proposta') {
            return {
                titulo: 'Proposta enviada' + (l.valor_proposta ? ' · ' + fmtMoeda(l.valor_proposta) : ''),
                texto: 'Cobre o retorno até ter uma resposta.',
                botoes: b('🏆 Fechou', "painel('fechou')", 'primary')
                    + b('📨 Cobrei retorno', "painel('contato')")
                    + b(pend.call ? '📅 Remarcar call' : '📅 Marcar call', "painel('call')")
                    + saida,
            };
        }
        if (l.etapa === 'call_agendada') {
            if (pend.call) {
                const passou = new Date(pend.call.due_at) < agoraDb;
                return {
                    titulo: passou ? 'A call aconteceu?' : `Call ${fmtQuando(pend.call.due_at)}`,
                    texto: passou ? `Estava marcada para ${fmtQuando(pend.call.due_at)}.`
                        : 'Depois da call, marque aqui como foi.',
                    botoes: b('✅ Aconteceu', 'callAconteceu()', passou ? 'primary' : '')
                        + b('🚫 Não apareceu', 'callNaoApareceu()')
                        + b('📅 Remarcar', "painel('call')")
                        + saida,
                };
            }
            if (l.call_estado === 'call_realizada') {
                return {
                    titulo: 'Call feita. Qual o próximo passo?',
                    texto: 'Mandou a proposta, fechou na hora ou ficou de falar de novo?',
                    botoes: b('📄 Enviei a proposta', "painel('proposta')", 'primary')
                        + b('🏆 Fechou', "painel('fechou')")
                        + b('📅 Outra call', "painel('call')")
                        + saida,
                };
            }
            if (l.call_estado === 'no_show') {
                return {
                    titulo: 'Não apareceu na call',
                    texto: 'Remarque, ou registre a tentativa de falar com ele.',
                    botoes: b('📅 Remarcar', "painel('call')", 'primary')
                        + b('📨 Tentei contato', "painel('contato')")
                        + saida,
                };
            }
            return {
                titulo: 'Call sem horário',
                texto: 'Defina o dia e a hora: é o que põe a call na fila do dia.',
                botoes: b('📅 Definir horário', "painel('call')", 'primary')
                    + b('✅ Já aconteceu', 'callAconteceu()')
                    + b('🚫 Não apareceu', 'callNaoApareceu()')
                    + saida,
            };
        }
        if (l.contato_estado === 'respondeu') {
            return {
                titulo: 'Em conversa',
                texto: 'O objetivo agora é marcar a call.',
                botoes: b('📅 Agendar call', "painel('call')", 'primary')
                    + b('📄 Enviei a proposta', "painel('proposta')")
                    + b('📨 Registrar contato', "painel('contato')")
                    + saida,
            };
        }
        const n = l.tentativas || 1;
        return {
            titulo: `Sem resposta · ${plural(n, 'tentativa', 'tentativas')}`,
            texto: n >= 3
                ? 'Já foram várias tentativas. Vale uma última — ou encerrar como “Sumiu”.'
                : 'Ele ainda não respondeu.',
            botoes: b('💬 Respondeu', 'respondeu()', 'primary')
                + b('📨 Tentei de novo', "painel('contato')")
                + b('📅 Agendar call', "painel('call')")
                + saida,
        };
    }

    // Linha do próximo passo, logo abaixo dos botões.
    function linhaProximo(estado) {
        const l = leadAberto.lead;
        if (estado.semProximo || l.status !== 'ativo') return '';
        const pend = pendentes();
        const partes = [];
        if (pend.call && l.etapa !== 'call_agendada') {
            partes.push(`<div class="acao-prox px-${classeData(pend.call.due_at)}">
                <span>📅 Call ${esc(fmtQuando(pend.call.due_at))}</span>
                <button type="button" class="crm-link" onclick="CRM.painel('call')">remarcar</button></div>`);
        }
        if (pend.retorno) {
            const t = pend.retorno;
            partes.push(`<div class="acao-prox px-${classeData(t.due_at)}">
                <span>↩ ${esc(t.titulo || t.motivo || 'Retorno')} — ${esc(fmtQuando(t.due_at))}</span>
                <button type="button" class="crm-link" onclick="CRM.concluirTarefa('${t.id}')">✓ feito</button>
                <button type="button" class="crm-link" onclick="CRM.painel('retorno')">alterar</button>
                <button type="button" class="crm-link" onclick="CRM.limparRetorno()">remover</button></div>`);
        } else if (!pend.call && !painelAberto) {
            // Com um formulário aberto o prazo já é perguntado nele.
            partes.push(`<div class="acao-prox px-nenhum">
                <span>⚠ Sem próximo passo. Voltar a falar com ele:</span>
                <button type="button" class="crm-chip" onclick="CRM.retornoRapido(1)">amanhã</button>
                <button type="button" class="crm-chip" onclick="CRM.retornoRapido(3)">em 3 dias</button>
                <button type="button" class="crm-chip" onclick="CRM.retornoRapido(7)">em 1 semana</button>
                <button type="button" class="crm-chip" onclick="CRM.painel('retorno')">outra data…</button></div>`);
        }
        return partes.join('');
    }

    function classeData(iso) {
        const dd = diasAte(iso);
        return dd < 0 ? 'atrasado' : (dd === 0 ? 'hoje' : 'futuro');
    }

    function renderAcao() {
        const e = estadoAcao();
        $('#ml-acao').innerHTML = `
            <div class="acao-titulo">${esc(e.titulo)}</div>
            <div class="acao-texto">${esc(e.texto)}</div>
            ${e.botoes ? `<div class="acao-botoes">${e.botoes}</div>` : ''}
            ${linhaProximo(e)}
            ${painelAberto ? `<div class="painel" id="ml-painel">${htmlPainel(painelAberto)}</div>` : ''}`;
        if (painelAberto === 'contato') ajustarRetornoContato(true);
        alternarData();
    }

    // ── Formulários que abrem dentro do bloco de ação ───────────
    function seg(nome, opcoes, atual) {
        return `<div class="crm-seg" data-seg="${nome}">` + opcoes.map(([v, r]) =>
            `<button type="button" data-v="${esc(v)}" class="${String(v) === String(atual) ? 'ativo' : ''}"
                     onclick="CRM.segClique(this)">${esc(r)}</button>`).join('') + '</div>';
    }

    function segValor(nome) {
        const el = $(`#ml-painel [data-seg="${nome}"] .ativo`);
        return el ? el.dataset.v : null;
    }

    function segMarcar(nome, valor) {
        document.querySelectorAll(`#ml-painel [data-seg="${nome}"] button`).forEach(x =>
            x.classList.toggle('ativo', x.dataset.v === String(valor)));
    }

    function segClique(btn) {
        const grupo = btn.parentElement;
        grupo.querySelectorAll('button').forEach(x => x.classList.toggle('ativo', x === btn));
        if (grupo.dataset.seg === 'resultado') ajustarRetornoContato(false);
        if (grupo.dataset.seg === 'prazo') alternarData();
    }

    // "Outra data" mostra o campo de data; qualquer outro prazo esconde.
    function alternarData() {
        const campo = $('#pn-data-wrap');
        if (!campo) return;
        campo.hidden = segValor('prazo') !== 'data';
        if (!campo.hidden) $('#pn-data').focus();
    }

    // Cadência de insistência: 1ª tentativa → amanhã; 2ª → 2 dias; depois, 1 semana.
    function prazoSugerido() {
        const n = (leadAberto && leadAberto.lead.tentativas) || 0;
        return n === 0 ? 1 : (n === 1 ? 2 : 7);
    }

    function ajustarRetornoContato(inicial) {
        const res = segValor('resultado');
        const linha = $('#pn-prazo-linha');
        if (!linha) return;
        linha.hidden = res === 'errado';
        $('#pn-prazo-rot').textContent = res === 'sim' ? 'Próximo retorno' : 'Tentar de novo';
        if (!inicial) segMarcar('prazo', res === 'sim' ? 'nao' : prazoSugerido());
        alternarData();
    }

    const linhaPainel = (rotulo, conteudo, id = '') =>
        `<div class="painel-linha" ${id ? `id="${id}"` : ''}><span class="painel-rot" ${id ? `id="${id.replace('-linha', '-rot')}"` : ''}>${rotulo}</span>${conteudo}</div>`;

    const campoData = (valor) => `
        <div class="painel-linha" id="pn-data-wrap" hidden>
            <span class="painel-rot">Quando</span>
            <input class="crm-input" id="pn-data" type="datetime-local" value="${valor}">
            <span class="hint">horário de Brasília</span>
        </div>`;

    const botoesPainel = (rotulo, acao, classe = 'primary') => `
        <div class="painel-botoes">
            <button type="button" class="crm-btn ${classe}" onclick="CRM.${acao}">${rotulo}</button>
            <button type="button" class="crm-btn" onclick="CRM.painel(null)">Cancelar</button>
        </div>`;

    function htmlPainel(qual) {
        const l = leadAberto.lead;
        const pend = pendentes();
        if (qual === 'contato') {
            return `
                <div class="painel-titulo">Registrar contato</div>
                ${linhaPainel('Canal', seg('canal', [['whatsapp', 'WhatsApp'], ['ligacao', 'Ligação'],
                    ['email', 'E-mail'], ['outro', 'Outro']], 'whatsapp'))}
                ${linhaPainel('Resultado', seg('resultado', [['nao', 'Não respondeu'], ['sim', 'Respondeu'],
                    ['errado', 'Número errado']], 'nao'))}
                ${linhaPainel('Tentar de novo', seg('prazo', [[1, 'Amanhã'], [2, 'Em 2 dias'], [7, 'Em 1 semana'],
                    ['data', 'Outra data'], ['nao', 'Não marcar']], prazoSugerido()), 'pn-prazo-linha')}
                ${campoData(inputEmDias(1, '09:00'))}
                <input class="crm-input" id="pn-obs" placeholder="Observação (opcional)" maxlength="500">
                ${botoesPainel('Registrar', 'confirmarContato()')}`;
        }
        if (qual === 'call') {
            const valor = pend.call ? '' : inputEmDias(1, '10:00');
            return `
                <div class="painel-titulo">${pend.call ? 'Remarcar a call' : 'Agendar a call'}</div>
                ${pend.call ? `<div class="hint">Hoje está marcada para ${esc(fmtQuando(pend.call.due_at))}.</div>` : ''}
                <div class="painel-linha">
                    <span class="painel-rot">Dia e hora</span>
                    <input class="crm-input" id="pn-quando" type="datetime-local" value="${valor}">
                    <span class="hint">horário de Brasília</span>
                </div>
                ${botoesPainel(pend.call ? 'Remarcar' : 'Agendar', 'confirmarCall()')}`;
        }
        if (qual === 'proposta') {
            return `
                <div class="painel-titulo">Proposta enviada</div>
                <div class="painel-linha">
                    <span class="painel-rot">Valor (R$)</span>
                    <input class="crm-input" id="pn-valor" inputmode="decimal" placeholder="opcional"
                           value="${l.valor_proposta == null ? '' : esc(l.valor_proposta)}">
                </div>
                ${linhaPainel('Cobrar retorno', seg('prazo', [[2, 'Em 2 dias'], [3, 'Em 3 dias'], [7, 'Em 1 semana'],
                    ['data', 'Outra data'], ['nao', 'Não marcar']], 2))}
                ${campoData(inputEmDias(2, '09:00'))}
                ${botoesPainel('Confirmar', 'confirmarProposta()')}`;
        }
        if (qual === 'fechou') {
            const v = l.valor_fechado != null ? l.valor_fechado : l.valor_proposta;
            return `
                <div class="painel-titulo">Negócio fechado 🏆</div>
                <div class="painel-linha">
                    <span class="painel-rot">Valor fechado (R$)</span>
                    <input class="crm-input" id="pn-valor" inputmode="decimal" value="${v == null ? '' : esc(v)}">
                </div>
                <div class="hint">É este valor que vira receita e ticket médio nas métricas.</div>
                ${botoesPainel('Confirmar fechamento', 'confirmarFechou()')}`;
        }
        if (qual === 'espera') {
            return `
                <div class="painel-titulo">Retomar depois</div>
                <div class="hint">O lead sai da fila e volta sozinho na data marcada.</div>
                ${linhaPainel('Retomar em', seg('prazo', [[15, '15 dias'], [30, '30 dias'], [60, '60 dias'],
                    ['data', 'Outra data']], 30))}
                ${campoData(inputEmDias(30, '09:00'))}
                <input class="crm-input" id="pn-obs" placeholder="Por quê? (opcional)" maxlength="500">
                ${botoesPainel('Colocar em espera', 'confirmarEspera()')}`;
        }
        if (qual === 'perdido') {
            const sumiu = l.contato_estado === 'sem_resposta' && (l.tentativas || 0) >= 3;
            return `
                <div class="painel-titulo">Não vai fechar</div>
                ${linhaPainel('Motivo', seg('motivo', Object.entries(CFG.motivosPerda || {}), sumiu ? 'sumiu' : ''))}
                <input class="crm-input" id="pn-obs" placeholder="Detalhe (opcional)" maxlength="500">
                ${botoesPainel('Marcar como perdido', 'confirmarPerdido()', 'danger')}`;
        }
        if (qual === 'retorno') {
            const t = pend.retorno;
            return `
                <div class="painel-titulo">${t ? 'Alterar o retorno' : 'Marcar retorno'}</div>
                ${linhaPainel('Quando', seg('prazo', [[0, 'Hoje'], [1, 'Amanhã'], [3, 'Em 3 dias'], [7, 'Em 1 semana'],
                    ['data', 'Outra data']], 1))}
                ${campoData(inputEmDias(1, '09:00'))}
                <input class="crm-input" id="pn-obs" placeholder="O que fazer (opcional)" maxlength="200"
                       value="${t && t.titulo && l.status === 'ativo' ? esc(t.titulo) : ''}">
                ${botoesPainel('Marcar', 'confirmarRetorno()')}`;
        }
        return '';
    }

    function painel(qual) {
        if (!leadAberto) return;
        painelAberto = qual || null;
        renderAcao();
        if (painelAberto) focarPainel();
    }

    function focarPainel() {
        const p = $('#ml-painel');
        if (!p) return;
        p.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
        const campo = p.querySelector('input:not([type=hidden]):not([hidden])');
        if (campo && !campo.closest('[hidden]')) setTimeout(() => campo.focus(), 60);
    }

    // { dias } | { quando } | {} — ou null quando falta a data.
    function lerPrazo(chaveDias, chaveData) {
        const v = segValor('prazo');
        if (v === 'data') {
            const d = $('#pn-data').value;
            if (!d) { mostrarToast('Informe a data'); return null; }
            return { [chaveData]: d };
        }
        if (v == null || v === 'nao') return {};
        return { [chaveDias]: Number(v) };
    }

    // Toda ação da ficha passa por aqui: grava, atualiza o card e redesenha
    // a ficha com o estado novo (que já traz a pergunta seguinte).
    async function enviar(caminho, corpo, msgOk) {
        if (!leadAberto || ocupado) return null;
        const id = leadAberto.lead.id;
        ocupado = true;
        try {
            const data = await api(`/api/crm/leads/${id}${caminho}`, {
                method: 'POST', body: JSON.stringify(corpo || {}),
            });
            painelAberto = null;
            if (data.lead) substituirLead(data.lead);
            await recarregarFicha(id);
            render();
            if (msgOk) mostrarToast(msgOk);
            return data;
        } catch (e) {
            mostrarToast('❌ ' + e.message);
            return null;
        } finally {
            ocupado = false;
        }
    }

    function confirmarContato() {
        const canal = segValor('canal') || 'whatsapp';
        const res = segValor('resultado');
        const resultado = res === 'errado' ? 'numero_errado'
            : (res === 'sim' ? (canal === 'ligacao' ? 'atendeu' : 'respondeu')
                : (canal === 'ligacao' ? 'nao_atendeu' : 'sem_resposta'));
        const prazo = res === 'errado' ? {} : lerPrazo('proximo_dias', 'proximo_em');
        if (prazo === null) return;
        enviar('/contato', { canal, resultado, observacao: $('#pn-obs').value.trim(), ...prazo },
            '✅ Contato registrado');
    }

    const respondeu = () => enviar('/contato', { canal: 'whatsapp', resultado: 'respondeu' },
        '💬 Respondeu — hora de marcar a call');

    function confirmarCall() {
        const quando = $('#pn-quando').value;
        if (!quando) { mostrarToast('Informe o dia e a hora da call'); return; }
        enviar('/call', { quando }, '📅 Call marcada');
    }

    const callAconteceu = () => enviar('/call-realizada', {}, '✅ Call realizada');
    const callNaoApareceu = () => enviar('/no-show', {}, '🚫 Não apareceu — remarque ou tente contato');

    function confirmarProposta() {
        const prazo = lerPrazo('retorno_dias', 'retorno_em');
        if (prazo === null) return;
        enviar('/mover', { etapa: 'proposta', valor_proposta: $('#pn-valor').value.trim(), ...prazo },
            '📄 Proposta registrada');
    }

    function confirmarFechou() {
        enviar('/mover', { etapa: 'fechado', valor_fechado: $('#pn-valor').value.trim() }, '🏆 Fechado!');
    }

    function confirmarEspera() {
        const prazo = lerPrazo('retorno_dias', 'retorno_em');
        if (prazo === null) return;
        enviar('/mover', { status: 'timing_errado', motivo: $('#pn-obs').value.trim(), ...prazo },
            '⏸ Em espera — ele volta para a fila na data marcada');
    }

    function confirmarPerdido() {
        const motivo = segValor('motivo');
        if (!motivo) { mostrarToast('Escolha o motivo'); return; }
        enviar('/mover', { status: 'perdido', motivo_perda: motivo, motivo: $('#pn-obs').value.trim() },
            'Lead marcado como perdido');
    }

    function confirmarRetorno() {
        const prazo = lerPrazo('dias', 'quando');
        if (prazo === null) return;
        enviar('/proximo-passo', { titulo: $('#pn-obs').value.trim(), ...prazo }, '↩ Retorno marcado');
    }

    const retornoRapido = (dias) => enviar('/proximo-passo', { dias }, '↩ Retorno marcado');
    const limparRetorno = () => enviar('/proximo-passo', {}, 'Retorno removido');
    const reabrir = () => enviar('/mover', { status: 'ativo' }, '↩ De volta ao andamento');

    // Clique na trilha. Etapa que pede informação abre o formulário dela.
    function moverEtapa(etapa) {
        if (!leadAberto || leadAberto.lead.etapa === etapa) return;
        if (PAINEL_DA_ETAPA[etapa]) { painel(PAINEL_DA_ETAPA[etapa]); return; }
        enviar('/mover', { etapa }, '✅ Lead movido');
    }

    async function concluirTarefa(tarefaId) {
        if (!leadAberto || ocupado) return;
        const id = leadAberto.lead.id;
        ocupado = true;
        try {
            await api(`/api/crm/tarefas/${tarefaId}/concluir`, { method: 'POST', body: '{}' });
            await recarregarFicha(id);
            render();
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        } finally {
            ocupado = false;
        }
    }

    async function arquivar() {
        if (!leadAberto) return;
        const arquivando = !leadAberto.lead.arquivado_em;
        const data = await enviar('/arquivar', { arquivar: arquivando },
            arquivando ? '📦 Arquivado' : '📦 De volta ao quadro');
        // Arquivado some do quadro (a não ser que o filtro esteja ligado).
        if (data && arquivando) fecharLead();
    }

    async function salvarNota() {
        if (!leadAberto) return;
        const texto = $('#n-texto').value.trim();
        if (!texto) { $('#n-texto').focus(); return; }
        const id = leadAberto.lead.id;
        try {
            await api(`/api/crm/leads/${id}/notas`, { method: 'POST', body: JSON.stringify({ texto }) });
            $('#n-texto').value = '';
            await recarregarFicha(id);
        } catch (e) { mostrarToast('❌ ' + e.message); }
    }

    // ── Atividade: notas e eventos numa linha do tempo só ───────
    const CANAL = { whatsapp: 'WhatsApp', ligacao: 'Ligação', email: 'E-mail', outro: 'Outro canal' };
    const RESULTADO = {
        respondeu: 'respondeu', atendeu: 'atendeu', nao_atendeu: 'não atendeu',
        sem_resposta: 'sem resposta', numero_errado: 'número errado',
    };
    const CAMPO = {
        nome: 'Nome', email: 'E-mail', empresa_segmento: 'Empresa/segmento',
        faturamento_anual: 'Faturamento apurado', investimento_midia: 'Investimento em mídia',
        ja_fez_trafego: 'Já fez tráfego', urgencia: 'Urgência', qualificado: 'Tem perfil',
        valor_proposta: 'Valor da proposta', valor_fechado: 'Valor fechado', owner_id: 'Responsável',
    };
    const URGENCIA = { imediata: 'imediata', '30_dias': '30 dias', sem_pressa: 'sem pressa' };
    const TIPO_TAREFA = { recontato: 'Retorno', follow_up: 'Retorno', call: 'Call', outro: 'Tarefa' };
    const DINHEIRO = new Set(['valor_proposta', 'valor_fechado', 'faturamento_anual', 'investimento_midia']);

    function valorCampo(campo, v) {
        if (v == null || v === '' || v === 'None') return 'vazio';
        if (DINHEIRO.has(campo)) return fmtMoeda(v);
        if (v === 'True' || v === true) return 'sim';
        if (v === 'False' || v === false) return 'não';
        if (campo === 'urgencia') return URGENCIA[v] || v;
        return String(v);
    }

    // Evento → { icone, titulo, detalhe } ou null (ruído: já contado por outro
    // evento do mesmo gesto, ou controle interno).
    function itemEvento(e) {
        const p = e.payload || {};
        const et = (k) => CFG.etapaLabels[k] || k;
        switch (e.tipo) {
            case 'lead_criado':
                return p.manual
                    ? { icone: '✍️', titulo: 'Cadastrado à mão', detalhe: p.origem }
                    : { icone: '🆕', titulo: 'Cadastrou-se', detalhe: [p.utm_source, p.utm_campaign].filter(Boolean).join(' · ') };
            case 'lead_parcial':
                return { icone: '✏️', titulo: 'Começou o formulário e não enviou' };
            case 'lead_completado':
                return { icone: '🆕', titulo: 'Voltou e completou o cadastro' };
            case 'recadastro':
                return { icone: '🔁', titulo: `Cadastrou-se de novo${p.vez ? ` (${p.vez}ª vez)` : ''}`,
                    detalhe: [p.utm_source, p.utm_campaign].filter(Boolean).join(' · ') };
            case 'etapa_mudou':
                // Call, proposta e fechamento têm evento próprio logo em seguida;
                // a saída de Novo por tentativa aparece como o contato.
                if (['call_agendada', 'proposta', 'fechado'].includes(e.para_etapa)) return null;
                if (p.origem) return null;
                return { icone: '➡️', titulo: `${et(e.de_etapa)} → ${et(e.para_etapa)}`, detalhe: p.motivo };
            case 'status_mudou':
                if (p.arquivado === true) return { icone: '📦', titulo: 'Arquivado' };
                if (p.arquivado === false) return { icone: '📦', titulo: 'Desarquivado' };
                if (e.para_status === 'perdido') return null;
                if (e.para_status === 'timing_errado') return { icone: '⏸', titulo: 'Colocado em espera', detalhe: p.motivo };
                return { icone: '↩', titulo: 'Voltou ao andamento' };
            case 'contato_tentado':
                return {
                    icone: p.canal === 'ligacao' ? '📞' : '📨',
                    titulo: `${CANAL[p.canal] || 'Contato'} — ${RESULTADO[p.resultado] || p.resultado || ''}`,
                    detalhe: p.observacao,
                };
            case 'contato_efetivo':
                return null;
            case 'call_agendada':
                return {
                    icone: '📅',
                    titulo: p.quando ? `Call ${p.reagendada ? 'remarcada' : 'agendada'} para ${fmtData(p.quando)}` : 'Call agendada',
                    detalhe: p.observacao,
                };
            case 'no_show':
                return { icone: '🚫', titulo: 'Não apareceu na call', detalhe: p.observacao };
            case 'call_realizada':
                return { icone: '🎙️', titulo: 'Call realizada', detalhe: p.observacao };
            case 'proposta_enviada':
                return { icone: '📄', titulo: 'Proposta enviada' + (p.valor != null ? ' · ' + fmtMoeda(p.valor) : '') };
            case 'ganho':
                return { icone: '🏆', titulo: 'Fechou' + (p.valor != null ? ' · ' + fmtMoeda(p.valor) : ''), destaque: true };
            case 'perdido':
                return { icone: '✖', titulo: 'Perdido' + (p.motivo_perda ? ' · ' + ((CFG.motivosPerda || {})[p.motivo_perda] || p.motivo_perda) : ''),
                    detalhe: p.motivo, destaque: true };
            case 'qualificacao_atualizada': {
                const chaves = Object.keys(p);
                // Registro antigo: a ficha era gravada inteira a cada "Salvar",
                // então o evento lista todos os campos e não diz o que mudou.
                if (chaves.length > 4) return { icone: '✏️', titulo: 'Ficha salva' };
                const mud = chaves.map(k => `${CAMPO[k] || k}: ${valorCampo(k, p[k])}`);
                return mud.length ? { icone: '✏️', titulo: 'Ficha atualizada', detalhe: mud.join(' · ') } : null;
            }
            case 'nota_adicionada':
                return null;      // a nota aparece inteira, como item próprio
            case 'tarefa_criada':
                return {
                    icone: '⏰',
                    titulo: `${TIPO_TAREFA[p.tipo] || 'Tarefa'} marcado para ${p.due_at ? fmtData(String(p.due_at).replace(' ', 'T')) : '—'}`
                        .replace('Call marcado', 'Call marcada').replace('Tarefa marcado', 'Tarefa marcada'),
                    // "Retorno" é o título padrão: repetir não informa nada.
                    detalhe: [p.titulo, p.motivo].find(x => x && x !== 'Retorno'),
                };
            case 'tarefa_concluida':
                // Fechada pela própria ação (contato, call, perda): a ação já está na linha do tempo.
                if (p.automatico || p.cancelada) return null;
                return { icone: '☑️', titulo: 'Retorno feito' };
            default:
                return { icone: '•', titulo: e.tipo };
        }
    }

    function renderAtividade() {
        const itens = [];
        (leadAberto.notas || []).forEach(n => itens.push({
            quando: n.created_at, ordem: 0, autor: n.autor_email, icone: '📝', nota: n.texto,
        }));
        (leadAberto.eventos || []).forEach(e => {
            const it = itemEvento(e);
            if (it) itens.push({ quando: e.created_at, ordem: Number(e.id) || 0, autor: e.autor_email, ...it });
        });
        // Eventos do mesmo gesto têm a mesma hora (uma transação só): o id
        // desempata, senão "proposta" e "retorno marcado" trocam de lugar.
        itens.sort((a, b) => (new Date(b.quando) - new Date(a.quando)) || (b.ordem - a.ordem));
        $('#ml-atividade').innerHTML = itens.map(i => `
            <li class="${i.destaque ? 'destaque' : ''} ${i.nota ? 'nota' : ''}">
                <span class="tl-icone">${i.icone}</span>
                <div class="tl-corpo">
                    ${i.nota
                        ? `<div class="oque" style="white-space:pre-wrap">${esc(i.nota)}</div>`
                        : `<div class="oque">${esc(i.titulo)}</div>`}
                    ${i.detalhe ? `<div class="detalhe">${esc(i.detalhe)}</div>` : ''}
                    <div class="quando">${fmtData(i.quando)}${i.autor ? ' · ' + esc(i.autor) : ''}</div>
                </div>
            </li>`).join('') || '<li class="kanban-empty">Nada registrado ainda.</li>';
    }

    // ── Coluna da direita: quem ele é ───────────────────────────
    const CAMPOS_FICHA = ['nome', 'email', 'empresa_segmento', 'faturamento_anual',
        'investimento_midia', 'valor_proposta', 'valor_fechado', 'urgencia'];

    function renderLado() {
        const l = leadAberto.lead;
        const subs = leadAberto.submissions || [];

        CAMPOS_FICHA.forEach(c => { $('#f-' + c).value = l[c] == null ? '' : l[c]; });
        $('#f-ja_fez_trafego').value = l.ja_fez_trafego == null ? '' : String(l.ja_fez_trafego);
        $('#f-qualificado').value = l.qualificado == null ? '' : String(l.qualificado);
        $('#ml-fone').textContent = l.whatsapp_display || '—';
        $('#ml-salvo').textContent = '';

        // Esconder campo VAZIO fora da etapa é o certo; esconder campo já
        // PREENCHIDO é sumir com dado. Então, se tem valor, aparece sempre.
        const temValor = (...campos) => campos.some(c => l[c] !== null && l[c] !== undefined && l[c] !== '');
        $('#grupo-negocio').hidden = ETAPAS.indexOf(l.etapa) < ETAPAS.indexOf('proposta')
            && !temValor('valor_proposta', 'valor_fechado');
        $('#grupo-apuracao').open = temValor('faturamento_anual', 'investimento_midia',
            'ja_fez_trafego', 'urgencia', 'qualificado');

        // O que ELE respondeu: junta todos os cadastros, o mais novo por cima.
        const respostas = Object.assign({}, ...subs.slice().reverse().map(s => s.payload || {}));
        const pares = paresDeRespostas(respostas);
        $('#ml-respostas-wrap').hidden = !pares.length;
        $('#ml-respostas').innerHTML = pares.map(([rot, v]) =>
            `<dt>${esc(rot)}</dt><dd>${esc(v)}</dd>`).join('');
        const declarado = respostas.faturamento_faixa;
        $('#f-faturamento-declarado-hint').textContent = declarado
            ? `No formulário ele marcou: ${declarado}` : '';

        // Origem, em linguagem de gente; o rastreio cru fica recolhido.
        const s0 = subs[0] || {};
        const origem = [];
        if (l.form_name) origem.push(['Formulário', l.form_name]);
        if (l.manual) origem.push(['Cadastro', 'feito à mão · ' + (l.origem_manual || '')]);
        const anuncio = l.manual ? '' : [s0.utm_source, s0.utm_campaign].filter(Boolean).join(' · ');
        if (anuncio) origem.push(['Campanha', anuncio]);
        const criativo = l.manual ? '' : [s0.utm_medium, s0.utm_content].filter(Boolean).join(' · ');
        if (criativo) origem.push(['Anúncio', criativo]);
        if (!origem.length) origem.push(['Origem', 'Direto (sem rastreio)']);
        origem.push(['Entrou em', fmtData(l.created_at)]);
        if (l.sla_min != null) {
            origem.push(['1ª abordagem', `em ${fmtDuracao(l.sla_min)}` + (l.sla_ok ? ' ✓' : ` (meta: ${SLA_META} min)`)]);
        }
        $('#ml-origem').innerHTML = origem.map(([rot, v]) => `<dt>${esc(rot)}</dt><dd>${esc(v)}</dd>`).join('');

        $('#ml-subs-count').textContent = subs.length > 1 ? `(${subs.length})` : '';
        $('#ml-subs').innerHTML = subs.map((s, i) => {
            const vez = subs.length - i;
            // O rótulo pode vir do NOME de um campo enviado à captura pública:
            // escapar os dois, senão um campo "<img onerror=...>" roda aqui.
            const linha = (rotulo, valor) => valor
                ? `<div><b>${esc(rotulo)}</b><br>${esc(valor)}</div>` : '';
            return `
            <div class="crm-sub">
                <div class="crm-sub-head">
                    <span class="crm-sub-vez">${s.payload && s.payload.parcial ? 'Formulário não enviado' : 'Cadastro #' + vez}</span>
                    <span class="crm-sub-when">${fmtData(s.created_at)}</span>
                </div>
                <div class="crm-sub-grid">
                    ${paresDeRespostas(s.payload).map(([rot, v]) => linha(rot, v)).join('')}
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
    }

    function renderFicha() {
        if (!leadAberto) return;
        renderCabecalho();
        renderTrilha();
        renderAcao();
        renderAtividade();
        renderLado();
    }

    // Cada campo salva sozinho ao sair dele. Antes havia um "Salvar ficha" no
    // rodapé que valia para a aba inteira — e era o passo que se esquecia.
    async function salvarCampo(el) {
        if (!leadAberto) return;
        const id = leadAberto.lead.id;
        const campo = el.dataset.campo;
        let valor = el.value;
        if (el.dataset.tri) valor = valor === '' ? null : valor === 'true';
        const marca = $('#ml-salvo');
        marca.textContent = 'salvando…';
        marca.classList.remove('erro');
        try {
            const data = await api(`/api/crm/leads/${id}`, {
                method: 'PATCH', body: JSON.stringify({ [campo]: valor }),
            });
            substituirLead(data.lead);
            render();
            if (!leadAberto || leadAberto.lead.id !== id) return;
            // Atualiza o que depende do dado SEM redesenhar os campos: quem
            // está tabulando de um para o outro não pode perder o foco.
            const det = await api(`/api/crm/leads/${id}`);
            if (!leadAberto || leadAberto.lead.id !== id) return;
            leadAberto = det;
            renderCabecalho();
            if (!painelAberto) renderAcao();
            renderAtividade();
            marca.textContent = '✓ salvo';
            setTimeout(() => { if (marca.textContent === '✓ salvo') marca.textContent = ''; }, 2000);
        } catch (e) {
            marca.textContent = '❌ ' + e.message;
            marca.classList.add('erro');
        }
    }

    // ───────────────────────────────────────────────────────────
    // Novo lead (cadastro à mão)
    // ───────────────────────────────────────────────────────────
    function abrirNovo() {
        $('#form-novo').reset();
        $('#modal-novo').classList.add('open');
        setTimeout(() => $('#nv-nome').focus(), 80);
    }

    function fecharNovo() { $('#modal-novo').classList.remove('open'); }

    async function salvarNovo() {
        const nome = $('#nv-nome').value.trim();
        const whatsapp = $('#nv-whats').value.trim();
        if (!nome) { mostrarToast('Informe o nome'); $('#nv-nome').focus(); return; }
        if (!whatsapp) { mostrarToast('Informe o WhatsApp'); $('#nv-whats').focus(); return; }
        const btn = $('#nv-salvar');
        btn.disabled = true;
        try {
            const data = await api('/api/crm/leads', {
                method: 'POST',
                body: JSON.stringify({
                    nome, whatsapp,
                    email: $('#nv-email').value.trim(),
                    empresa_segmento: $('#nv-empresa').value.trim(),
                    origem: $('#nv-origem').value,
                    observacao: $('#nv-obs').value.trim(),
                    ja_em_contato: $('#nv-contato').checked,
                }),
            });
            substituirLead(data.lead);
            calcularPrefixo();
            montarOrigens();
            render();
            fecharNovo();
            mostrarToast(data.ja_existia
                ? 'Esse WhatsApp já é de um lead — abri a ficha dele'
                : '✅ Lead criado');
            abrirLead(data.lead.id);
        } catch (e) {
            mostrarToast('❌ ' + e.message);
        } finally {
            btn.disabled = false;
        }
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
        const linha = (qtd, singular, varios) =>
            qtd > 0 ? `<li>${qtd} ${qtd === 1 ? singular : varios}</li>` : '';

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
            mostrarToast('❌ ' + e.message);
        } finally {
            btn.disabled = false;
            btn.textContent = 'Excluir para sempre';
        }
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
            $('#crm-status-poll').textContent = '● ' + fHora.format(new Date());
            $('#crm-status-poll').classList.remove('fora');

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
            } else if (++pollsSemRecarregar >= POLLS_ATE_RECARREGAR
                       && !leadAberto && !document.hidden
                       && !document.querySelector('.lead-card.dragging, .crm-modal-overlay.open')) {
                // Sem ninguém mexendo: recarrega para a fila do dia virar com o
                // relógio e para refletir o que foi feito em outra aba.
                await carregar();
            }
        } catch (e) {
            $('#crm-status-poll').textContent = '○ sem conexão';
            $('#crm-status-poll').classList.add('fora');
        }
    }

    // ───────────────────────────────────────────────────────────
    // Init
    // ───────────────────────────────────────────────────────────
    function fecharOQueEstiverAberto() {
        if ($('#modal-excluir').classList.contains('open')) return fecharExclusao();
        if ($('#modal-envio').classList.contains('open')) return fecharEnvio();
        if ($('#modal-msgs').classList.contains('open')) return fecharMensagens();
        if ($('#modal-novo').classList.contains('open')) return fecharNovo();
        if (painelAberto) return painel(null);
        if (leadAberto) return fecharLead();
        if (foco) return focar(null);
    }

    function init() {
        tituloOriginal = document.title;
        lastSeen = new Date().toISOString();

        // Período e arquivados mudam o que o servidor manda; o resto é filtro de tela.
        ['filtro-periodo', 'filtro-arquivados'].forEach(id => $('#' + id).addEventListener('change', carregar));
        ['filtro-visao', 'filtro-origem', 'filtro-parciais'].forEach(id => $('#' + id).addEventListener('change', render));
        $('#filtro-busca').addEventListener('input', render);

        document.querySelectorAll('#crm-lista th').forEach(th =>
            th.addEventListener('click', () => ordenarLista(th.dataset.col)));

        // Ficha: cada campo salva ao sair dele.
        ligarConversa();
        $('#modal-lead').addEventListener('change', e => {
            if (e.target.dataset && e.target.dataset.campo) salvarCampo(e.target);
        });
        // Enter confirma o formulário aberto no bloco de ação.
        $('#ml-acao').addEventListener('keydown', e => {
            if (e.key !== 'Enter' || e.target.tagName !== 'INPUT') return;
            const btn = $('#ml-painel .painel-botoes .crm-btn');
            if (btn) { e.preventDefault(); btn.click(); }
        });
        // Ctrl+Enter salva a nota.
        $('#n-texto').addEventListener('keydown', e => {
            if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) { e.preventDefault(); salvarNota(); }
        });

        document.addEventListener('keydown', e => {
            if (e.key === 'Escape') fecharOQueEstiverAberto();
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

        ligarDragDrop();

        // /crm?lead=<id> abre direto a ficha (link do aviso, link compartilhado).
        const pedido = new URLSearchParams(location.search).get('lead');
        carregar().then(() => {
            if (pedido && /^[0-9a-f-]{36}$/i.test(pedido)) abrirLead(pedido);
        });
        poll();
        pollTimer = setInterval(poll, POLL_MS);
        setInterval(() => { if (leadAberto && !document.hidden) carregarConversa(); }, CONVERSA_MS);
    }

    document.addEventListener('DOMContentLoaded', init);

    return {
        carregar, abrirLead, fecharLead, focar, modo, exportar, verTudo,
        primeiraMensagem, painel, segClique,
        confirmarContato, respondeu, confirmarCall, callAconteceu, callNaoApareceu,
        confirmarProposta, confirmarFechou, confirmarEspera, confirmarPerdido,
        confirmarRetorno, retornoRapido, limparRetorno, reabrir, moverEtapa,
        concluirTarefa, arquivar, salvarNota,
        abrirEnvio, fecharEnvio, confirmarEnvio, enviarNaConversa, conversaAnteriores,
        cliqueWhats, copiarFone, abrirMensagens, fecharMensagens, salvarMensagens, restaurarMensagens,
        abrirNovo, fecharNovo, salvarNovo,
        abrirExclusao, fecharExclusao, validarExclusao, confirmarExclusao,
        ativarAlertas, atender, dispensarChamada,
        _teste: () => ({ pollTimer }),
    };
})();
