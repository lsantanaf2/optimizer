/* Tela /whatsapp. Todo texto que vem de fora (nome do contato, mensagem,
   erro da Meta) passa por esc() antes de virar HTML. */
(function () {
    'use strict';

    const $ = (s, r) => (r || document).querySelector(s);
    const $$ = (s, r) => Array.from((r || document).querySelectorAll(s));
    const esc = window._escHtml;
    const FUSO = 'America/Sao_Paulo';
    const ETAPAS = [['novo', 'Novo'], ['contatado', 'Contatado'], ['call_agendada', 'Call agendada'],
                    ['proposta', 'Proposta'], ['fechado', 'Fechado']];
    const SITUACAO_MODELO = {
        APPROVED: ['Aprovado', 'ok'], PENDING: ['Em análise', 'alerta'], REJECTED: ['Reprovado', 'ruim'],
        PAUSED: ['Pausado pela Meta', 'alerta'], DISABLED: ['Desativado pela Meta', 'ruim'],
        IN_APPEAL: ['Em recurso', 'alerta'], FLAGGED: ['Em risco de pausa', 'alerta'],
        LIMIT_EXCEEDED: ['Limite de modelos', 'ruim'], ARCHIVED: ['Arquivado', ''],
    };
    const SITUACAO_DISPARO = {
        rascunho: ['Rascunho', ''], enviando: ['Enviando', 'alerta'], pausada: ['Pausado', 'alerta'],
        concluida: ['Concluído', 'ok'], cancelada: ['Cancelado', 'ruim'],
    };
    const CATEGORIA = { MARKETING: 'Marketing', UTILITY: 'Utilidade', AUTHENTICATION: 'Autenticação' };

    const E = { estado: null, conta: null, aba: null, conversas: [], contato: null, modelos: [],
                disparo: null, tokenConferido: null, relogio: null };

    // ── Utilidades ──────────────────────────────────────────────────────────

    async function api(caminho, corpo, metodo) {
        const opcoes = { headers: { 'X-Requested-With': 'XMLHttpRequest' } };
        if (corpo !== undefined) {
            opcoes.method = metodo || 'POST';
            opcoes.headers['Content-Type'] = 'application/json';
            opcoes.body = JSON.stringify(Object.assign({ conta: E.conta }, corpo));
        } else if (E.conta && caminho.indexOf('conta=') < 0 && !/\/api\/wa\/(estado|midia)/.test(caminho)) {
            caminho += (caminho.indexOf('?') < 0 ? '?' : '&') + 'conta=' + encodeURIComponent(E.conta);
        }
        let resp;
        try {
            resp = await fetch(caminho, opcoes);
        } catch (e) {
            throw new Error('Sem conexão com o servidor.');
        }
        let dados = {};
        try { dados = await resp.json(); } catch (e) { /* corpo vazio */ }
        if (!resp.ok) throw new Error(dados.error || ('Erro ' + resp.status));
        return dados;
    }

    function erro(id, e) {
        const el = document.getElementById(id);
        if (el) el.textContent = e ? (e.message || String(e)) : '';
    }

    function ocupado(botao, sim) {
        if (!botao) return;
        botao.disabled = !!sim;
    }

    const reais = (v) => 'R$ ' + Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const reaisFino = (v) => 'R$ ' + Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 4 });
    const inteiro = (v) => Number(v || 0).toLocaleString('pt-BR');

    function hora(iso) {
        return iso ? new Date(iso).toLocaleTimeString('pt-BR', { timeZone: FUSO, hour: '2-digit', minute: '2-digit' }) : '';
    }
    function dia(iso) {
        return iso ? new Date(iso).toLocaleDateString('pt-BR', { timeZone: FUSO, day: '2-digit', month: '2-digit', year: 'numeric' }) : '';
    }
    function quando(iso) {
        if (!iso) return '';
        return dia(iso) === dia(new Date().toISOString()) ? hora(iso) : dia(iso).slice(0, 5);
    }
    function dataHora(iso) { return iso ? dia(iso) + ' ' + hora(iso) : '—'; }

    function telefone(wa) {
        const d = String(wa || '');
        const m = d.match(/^55(\d{2})(\d{4,5})(\d{4})$/);
        return m ? '+55 (' + m[1] + ') ' + m[2] + '-' + m[3] : (d ? '+' + d : '');
    }
    function nomeDe(c) { return c.nome || c.nome_perfil || (c.username ? '@' + c.username : '') || telefone(c.wa_id) || 'Sem nome'; }

    function variaveis(texto) {
        const achadas = new Set();
        String(texto || '').replace(/\{\{\s*(\d+)\s*\}\}/g, (_, n) => { achadas.add(Number(n)); return ''; });
        return Array.from(achadas).sort((a, b) => a - b);
    }
    function parte(modelo, tipo) {
        return (modelo.componentes || []).find((c) => String(c.type).toUpperCase() === tipo) || null;
    }
    function renderizar(modelo, valores, cabecalho) {
        const linhas = [];
        const h = parte(modelo, 'HEADER'), b = parte(modelo, 'BODY'), f = parte(modelo, 'FOOTER'), bt = parte(modelo, 'BUTTONS');
        if (h && h.text) linhas.push(h.text.replace(/\{\{\s*\d+\s*\}\}/g, cabecalho || '{{1}}'));
        if (b) linhas.push(String(b.text || '').replace(/\{\{\s*(\d+)\s*\}\}/g, (m, n) => (valores || [])[n - 1] || m));
        if (f && f.text) linhas.push(f.text);
        if (bt) (bt.buttons || []).forEach((x) => linhas.push('[ ' + x.text + ' ]'));
        return linhas.join('\n');
    }

    // ── Abas e estado ───────────────────────────────────────────────────────

    function abrirAba(nome) {
        E.aba = nome;
        $$('.wa-aba').forEach((b) => b.classList.toggle('ativa', b.dataset.aba === nome));
        ['conversas', 'modelos', 'disparos', 'conexao', 'conta'].forEach((a) => {
            document.getElementById('aba-' + a).hidden = a !== nome;
        });
        erro('wa-erro-geral');
        if (nome === 'conexao') { desenharConexao(); return; }
        if (nome === 'conta') { carregarConta().catch((e) => erro('wa-erro-geral', e)); return; }
        if (!E.conta) return;
        const carregar = { conversas: carregarConversas, modelos: carregarModelos, disparos: carregarDisparos }[nome];
        carregar().catch((e) => erro('wa-erro-geral', e));
    }

    async function carregarEstado() {
        E.estado = await api('/api/wa/estado');
        const ativas = E.estado.contas.filter((c) => c.ativo);
        if (!ativas.some((c) => c.id === E.conta)) E.conta = ativas.length ? ativas[0].id : null;
        const sel = $('#wa-conta');
        sel.hidden = ativas.length < 2;
        sel.innerHTML = ativas.map((c) => '<option value="' + esc(c.id) + '"' + (c.id === E.conta ? ' selected' : '') + '>' +
            esc(c.nome) + ' · ' + esc(c.numero || '') + '</option>').join('');
        desenharPapelEAvisos();
    }

    // Atendente só conversa; o servidor recusa o resto de qualquer jeito.
    function desenharPapelEAvisos() {
        const est = E.estado, dono = est.papel === 'dono';
        $$('.wa-aba[data-aba="disparos"], .wa-aba[data-aba="conexao"]').forEach((b) => { b.hidden = !dono; });
        $('#wa-link-clientes').hidden = !est.gere;
        const sup = $('#wa-faixa-suporte');
        sup.hidden = !est.suporte;
        if (est.suporte) {
            sup.innerHTML = '<span>Você está no painel de <b>' + esc(est.conta.nome) + '</b>, em modo suporte.</span>' +
                '<button class="wa-btn" data-acao="sair-suporte">Voltar para o meu painel</button>';
        }
        const faixa = $('#wa-faixa'), acesso = est.conta.acesso;
        faixa.hidden = !acesso.aviso;
        faixa.classList.toggle('ruim', !acesso.envia);
        if (acesso.aviso) {
            faixa.innerHTML = '<span>' + esc(acesso.aviso) + '</span>' +
                (est.conta.link_pagamento && dono ? '<a class="wa-btn" target="_blank" rel="noopener" href="' + esc(est.conta.link_pagamento) + '">Pagar ↗</a>' : '');
        }
    }

    // ── Conta: plano, uso, equipe e senha ───────────────────────────────────

    const SITUACAO_CONTA = { teste: ['Teste grátis', 'alerta'], ativa: ['Ativa', 'ok'], bloqueada: ['Bloqueada', 'ruim'], cancelada: ['Cancelada', 'ruim'] };
    const NOME_CATEGORIA = { marketing: 'Marketing', utility: 'Utilidade', service: 'Atendimento', authentication: 'Autenticação',
                             referral_conversion: 'Veio de anúncio', 'sem categoria': 'Ainda sem categoria' };

    function de(usado, limite) { return inteiro(usado) + (limite == null ? '' : ' de ' + inteiro(limite)); }

    async function carregarConta() {
        const d = await api('/api/wa/conta');
        const c = d.conta, u = d.uso, sit = SITUACAO_CONTA[c.situacao] || [c.situacao, ''];
        let h = '<div class="wa-linha wa-entre"><b style="font-size:15px">' + esc(c.nome) + '</b>' +
            (c.interna ? '' : '<span class="wa-chip ' + sit[1] + '">' + esc(sit[0]) + '</span>') + '</div>' +
            '<p class="wa-dica" style="margin:4px 0 0">Plano ' + esc(c.plano_nome) +
            (c.interna || c.plano === 'parceiro' ? '' : ' · ' + reais(c.limites.valor) + ' por mês') +
            (c.valido_ate ? ' · válido até ' + esc(dia(c.valido_ate)) : '') + '</p>' +
            '<div class="wa-medida"><div><b>' + de(u.numeros, c.plano === 'parceiro' ? null : c.limites.numeros) + '</b>números</div>' +
            (c.interna ? '' : '<div><b>' + de(u.usuarios, c.plano === 'parceiro' ? null : c.limites.usuarios) + '</b>pessoas</div>') +
            '<div><b>' + inteiro(u.enviadas) + '</b>enviadas no mês</div><div><b>' + inteiro(u.recebidas) + '</b>recebidas no mês</div></div>';
        if (u.categorias.length) {
            h += '<table class="wa-tab"><tr><th>Tipo</th><th>Enviadas</th><th>Cobradas pela Meta</th></tr>' +
                u.categorias.map((x) => '<tr><td>' + esc(NOME_CATEGORIA[x.categoria] || x.categoria) + '</td><td>' + inteiro(x.enviadas) +
                    '</td><td>' + inteiro(x.cobradas) + '</td></tr>').join('') + '</table>';
        }
        if (!c.interna) h += '<p class="wa-dica" style="margin:10px 0 0">A Meta cobra as mensagens direto no cartão da conta do WhatsApp. Isso não entra na assinatura.</p>';
        if (c.link_pagamento && d.papel === 'dono') {
            h += '<p style="margin:12px 0 0"><a class="wa-btn forte" style="text-decoration:none" target="_blank" rel="noopener" href="' + esc(c.link_pagamento) + '">Pagar a assinatura ↗</a></p>';
        }
        if (d.planos) {
            h += '<div class="card-title" style="margin-top:18px">Planos</div><table class="wa-tab">' +
                d.planos.filter((p) => p.chave !== 'teste').map((p) => '<tr><td><b>' + esc(p.nome) + '</b>' + (p.chave === c.plano ? ' <span class="wa-chip ok">o seu</span>' : '') +
                    '</td><td>' + (p.numeros == null ? 'números sem limite' : inteiro(p.numeros) + ' número(s)') + '</td><td>' +
                    (p.usuarios == null ? 'pessoas sem limite' : inteiro(p.usuarios) + ' pessoas') + '</td><td style="white-space:nowrap">' + reais(p.valor) + '/mês</td></tr>').join('') +
                '</table><p class="wa-dica" style="margin:8px 0 0">Para mudar de plano, fale com o suporte.</p>';
        }
        if (d.pagamentos && d.pagamentos.length) {
            h += '<div class="card-title" style="margin-top:18px">Últimos pagamentos</div><table class="wa-tab">' +
                d.pagamentos.map((p) => '<tr><td>' + esc(dia(p.criado_em)) + '</td><td>' + reais(p.valor) + '</td><td>válido até ' + esc(dia(p.valido_ate)) + '</td></tr>').join('') + '</table>';
        }
        $('#ct-plano').innerHTML = h;
        $('#ct-seguranca').hidden = !!E.estado.da_casa;
        $('#ct-equipe-caixa').hidden = !d.equipe;
        if (d.equipe) { E.eu = d.eu; desenharEquipe(d.equipe); }
    }

    function desenharEquipe(eq) {
        $('#ct-equipe').innerHTML =
            eq.membros.map((m) => '<div class="wa-pessoa"><div>' + esc(m.email) + '<div class="wa-dica">' + (m.papel === 'dono' ? 'Dono' : 'Atendente') + '</div></div>' +
                (m.user_id === E.eu ? '<span class="wa-dica">você</span>' :
                    '<button class="wa-btn perigo" data-acao="remover-membro" data-id="' + esc(m.user_id) + '" data-email="' + esc(m.email) + '">Remover</button>') + '</div>').join('') +
            eq.convites.map((c) => '<div class="wa-pessoa"><div>' + esc(c.email) + '<div class="wa-dica">Convite em aberto até ' + esc(dia(c.expira_em)) + '</div></div>' +
                '<button class="wa-btn" data-acao="cancelar-convite" data-id="' + esc(c.id) + '">Cancelar</button></div>').join('') ||
            '<p class="wa-dica" style="margin:0">Ninguém na equipe ainda.</p>';
    }

    async function convidar(ev) {
        ev.preventDefault();
        erro('ct-erro-equipe');
        const botao = $('#ct-convidar button');
        ocupado(botao, true);
        try {
            const r = await api('/api/wa/equipe/convidar', { email: $('#ct-email').value.trim(), papel: $('#ct-papel').value });
            $('#ct-link').hidden = false;
            $('#ct-link-valor').value = r.link;
            $('#ct-email').value = '';
            desenharEquipe(r.equipe);
        } catch (e) { erro('ct-erro-equipe', e); }
        ocupado(botao, false);
    }

    async function trocarSenha(ev) {
        ev.preventDefault();
        erro('ct-erro-senha');
        try {
            await api('/auth/change-password', { current_password: $('#ct-senha-atual').value, new_password: $('#ct-senha-nova').value });
            $('#ct-senha').reset();
            window.mostrarToast('Senha trocada.');
        } catch (e) { erro('ct-erro-senha', e); }
    }

    // ── Conversas ───────────────────────────────────────────────────────────

    async function carregarConversas() {
        const dados = await api('/api/wa/conversas?q=' + encodeURIComponent($('#wa-busca').value.trim()));
        E.conversas = dados.conversas;
        const bolha = $('#wa-nao-lidas');
        bolha.hidden = !dados.nao_lidas;
        bolha.textContent = dados.nao_lidas;
        const itens = $('#wa-itens');
        if (!E.conversas.length) {
            itens.innerHTML = '<div class="wa-vazio">Nenhuma conversa ainda.</div>';
            return;
        }
        itens.innerHTML = E.conversas.map((c) =>
            '<div class="wa-item' + (E.contato && E.contato.id === c.id ? ' ativa' : '') + '" data-acao="abrir-conversa" data-id="' + esc(c.id) + '">' +
            '<div class="wa-item-nome"><span>' + esc(nomeDe(c)) + '</span><span class="wa-item-hora">' + esc(quando(c.ultima_msg_em)) + '</span></div>' +
            '<div class="wa-item-previa"><span>' + (c.ultima_msg_direcao === 'saida' ? 'Você: ' : '') + esc(c.ultima_msg_previa || '') + '</span>' +
            (c.nao_lidas ? '<span class="wa-bolha-n">' + c.nao_lidas + '</span>' : '') + '</div></div>').join('');
    }

    function janelaTexto(c) {
        if (!c.janela_aberta) return '<span class="wa-chip alerta">Janela fechada</span>';
        const h = Math.floor(c.janela_segundos / 3600), m = Math.floor((c.janela_segundos % 3600) / 60);
        return '<span class="wa-chip ok">Janela aberta · ' + (h ? h + 'h ' : '') + m + 'min</span>';
    }

    function tiques(m) {
        if (m.direcao !== 'saida') return '';
        if (m.status === 'enviando') return ' · enviando…';
        if (m.status === 'enviada') return ' ✓';
        if (m.status === 'entregue') return ' ✓✓';
        if (m.status === 'lida') return ' <span class="lida">✓✓</span>';
        return '';
    }

    function corpoDaMensagem(m) {
        let html = '';
        if (m.tem_midia) {
            const url = '/api/wa/midia/' + encodeURIComponent(m.id);
            const mime = String(m.midia_mime || '');
            if (m.tipo === 'image' || m.tipo === 'sticker') html += '<a href="' + url + '" target="_blank" rel="noopener"><img src="' + url + '" loading="lazy" alt="Imagem recebida"></a>';
            else if (m.tipo === 'audio') html += '<audio controls preload="none" src="' + url + '"></audio>';
            else if (m.tipo === 'video') html += '<video controls preload="none" src="' + url + '"></video>';
            else html += '<a href="' + url + '" target="_blank" rel="noopener">Baixar arquivo' + (mime ? ' (' + esc(mime.split('/').pop()) + ')' : '') + '</a>\n';
        }
        return html + esc(m.corpo || '');
    }

    function desenharFio(dados, manterRolagem) {
        const c = dados.contato;
        E.contato = c;
        $('#wa-fio-vazio').hidden = true;
        ['wa-fio-topo', 'wa-msgs', 'wa-escrever'].forEach((id) => { document.getElementById(id).hidden = false; });
        const lead = dados.lead;
        $('#wa-fio-topo').innerHTML =
            '<div class="wa-linha wa-entre"><div><div class="wa-fio-nome">' + esc(nomeDe(c)) + '</div>' +
            '<div class="wa-dica">' + esc(telefone(c.wa_id)) + (c.nome && c.nome_perfil && c.nome !== c.nome_perfil ? ' · no WhatsApp: ' + esc(c.nome_perfil) : '') + '</div></div>' +
            '<div class="wa-linha">' + janelaTexto(c) +
            (lead ? '<a class="wa-chip" href="/crm" title="Lead do CRM">CRM: ' + esc((ETAPAS.find((e) => e[0] === lead.etapa) || [0, lead.etapa])[1]) + (lead.status !== 'ativo' ? ' · ' + esc(lead.status) : '') + '</a>' : '') +
            (c.optout_em ? '<span class="wa-chip ruim">Não quer promoções</span>' : '') +
            '<button class="wa-btn" data-acao="optout" data-saiu="' + (c.optout_em ? '0' : '1') + '">' + (c.optout_em ? 'Voltar a enviar promoções' : 'Marcar: não quer promoções') + '</button>' +
            '</div></div>';

        const caixa = $('#wa-msgs');
        const noFim = caixa.scrollHeight - caixa.scrollTop - caixa.clientHeight < 80;
        let ultimoDia = '';
        caixa.innerHTML = dados.mensagens.map((m) => {
            let html = '';
            const d = dia(m.criado_em);
            if (d !== ultimoDia) { ultimoDia = d; html += '<div class="wa-dia">' + esc(d) + '</div>'; }
            html += '<div class="wa-msg ' + (m.direcao === 'entrada' ? 'entrada' : 'saida') + (m.status === 'falhou' ? ' falhou' : '') + '">' + corpoDaMensagem(m) +
                '<div class="wa-msg-pe">' + (m.template_nome ? 'modelo ' + esc(m.template_nome) + ' · ' : '') + esc(hora(m.criado_em)) + tiques(m) +
                (m.status === 'falhou' ? '<br>Não foi: ' + esc(m.erro_texto || 'sem detalhe') : '') + '</div></div>';
            return html;
        }).join('') || '<div class="wa-vazio">Nenhuma mensagem ainda. Mande um modelo para começar.</div>';
        if (!manterRolagem || noFim) caixa.scrollTop = caixa.scrollHeight;

        $('#wa-fechada').hidden = c.janela_aberta;
        $('#wa-texto').disabled = !c.janela_aberta;
        $('#wa-enviar').disabled = !c.janela_aberta;
        $('#wa-texto').placeholder = c.janela_aberta ? 'Escreva e aperte Enter' : 'Fora da janela: use um modelo';
    }

    async function abrirConversa(id, silencioso) {
        const dados = await api('/api/wa/conversas/' + encodeURIComponent(id));
        const mesma = E.contato && E.contato.id === id;
        desenharFio(dados, silencioso && mesma);
        if (!silencioso) { $('#wa-painel-modelo').hidden = true; erro('wa-erro-envio'); }
        if (dados.contato.nao_lidas) {
            api('/api/wa/conversas/' + encodeURIComponent(id) + '/lida', {}).then(carregarConversas).catch(() => {});
        } else if (!silencioso) {
            $$('.wa-item').forEach((el) => el.classList.toggle('ativa', el.dataset.id === id));
        }
    }

    async function enviarTexto(botao) {
        const campo = $('#wa-texto');
        const texto = campo.value.trim();
        if (!texto || !E.contato) return;
        ocupado(botao, true);
        erro('wa-erro-envio');
        try {
            await api('/api/wa/conversas/' + encodeURIComponent(E.contato.id) + '/texto', { texto: texto });
            campo.value = '';
        } catch (e) {
            erro('wa-erro-envio', e);
        }
        ocupado(botao, false);
        await abrirConversa(E.contato.id, true).catch(() => {});
        carregarConversas().catch(() => {});
        campo.focus();
    }

    function camposDeVariaveis(modelo, prefixo, comNome) {
        const corpo = parte(modelo, 'BODY'), cab = parte(modelo, 'HEADER');
        let html = '';
        if (cab && variaveis(cab.text).length) {
            html += '<label class="wa-campo">Cabeçalho · {{1}}<input class="wa-in" data-var="cabecalho" id="' + prefixo + '-cab"></label>';
        }
        variaveis(corpo ? corpo.text : '').forEach((n) => {
            html += '<label class="wa-campo">Texto · {{' + n + '}}<input class="wa-in" data-var="corpo" data-n="' + n + '"' +
                (comNome && n === 1 ? ' value="{primeiro_nome}"' : '') + '></label>';
        });
        return html;
    }
    function lerVariaveis(raiz) {
        const corpo = $$('[data-var="corpo"]', raiz).sort((a, b) => a.dataset.n - b.dataset.n).map((i) => i.value.trim());
        const cab = $('[data-var="cabecalho"]', raiz);
        return { valores_corpo: corpo, valor_cabecalho: cab ? cab.value.trim() : null };
    }

    async function abrirPainelModelo() {
        const painel = $('#wa-painel-modelo');
        if (!painel.hidden) { painel.hidden = true; return; }
        if (!E.modelos.length) await carregarModelos(true);
        const aprovados = E.modelos.filter((m) => m.status === 'APPROVED');
        painel.hidden = false;
        if (!aprovados.length) {
            painel.innerHTML = '<span class="wa-dica">Nenhum modelo aprovado neste número. Crie um na aba Modelos.</span>';
            return;
        }
        painel.innerHTML = '<label class="wa-campo">Modelo<select class="wa-sel" id="pm-modelo">' +
            aprovados.map((m) => '<option value="' + esc(m.id) + '">' + esc(m.nome) + ' · ' + esc(CATEGORIA[m.categoria] || m.categoria || '') + '</option>').join('') +
            '</select></label><div id="pm-vars"></div><div class="wa-campo">Vai chegar assim<div class="wa-previa" id="pm-previa"></div></div>' +
            '<button class="wa-btn forte" data-acao="enviar-modelo">Enviar modelo</button>';
        const atualizar = () => {
            const m = aprovados.find((x) => x.id === $('#pm-modelo').value);
            const v = lerVariaveis(painel);
            $('#pm-previa').textContent = renderizar(m, v.valores_corpo, v.valor_cabecalho);
        };
        const trocar = () => {
            const m = aprovados.find((x) => x.id === $('#pm-modelo').value);
            $('#pm-vars').innerHTML = camposDeVariaveis(m, 'pm', false);
            const primeiro = $('[data-var="corpo"][data-n="1"]', painel);
            if (primeiro && E.contato) primeiro.value = (E.contato.nome || E.contato.nome_perfil || '').split(' ')[0];
            atualizar();
        };
        $('#pm-modelo').addEventListener('change', trocar);
        painel.addEventListener('input', atualizar);
        trocar();
    }

    async function enviarModelo(botao) {
        const painel = $('#wa-painel-modelo');
        ocupado(botao, true);
        erro('wa-erro-envio');
        try {
            await api('/api/wa/conversas/' + encodeURIComponent(E.contato.id) + '/modelo',
                Object.assign({ template_id: $('#pm-modelo').value }, lerVariaveis(painel)));
            painel.hidden = true;
        } catch (e) {
            erro('wa-erro-envio', e);
        }
        ocupado(botao, false);
        await abrirConversa(E.contato.id, true).catch(() => {});
        carregarConversas().catch(() => {});
    }

    async function novaConversa() {
        const numero = window.prompt('WhatsApp da pessoa, com DDD:');
        if (!numero) return;
        try {
            const dados = await api('/api/wa/conversas/nova', { telefone: numero });
            await abrirConversa(dados.contato.id);
        } catch (e) {
            erro('wa-erro-geral', e);
        }
    }

    // ── Modelos ─────────────────────────────────────────────────────────────

    function desenharModelos() {
        const corpo = $('#wa-modelos');
        if (!E.modelos.length) {
            corpo.innerHTML = '<div class="wa-vazio">Nenhum modelo. Crie o primeiro ao lado.</div>';
            return;
        }
        corpo.innerHTML = E.modelos.map((m) => {
            const s = SITUACAO_MODELO[m.status] || [m.status, ''];
            return '<div class="wa-modelo"><div class="wa-modelo-topo"><b>' + esc(m.nome) + '</b>' +
                '<span class="wa-chip">' + esc(CATEGORIA[m.categoria] || m.categoria || '—') + '</span>' +
                '<span class="wa-chip ' + s[1] + '">' + esc(s[0]) + '</span>' +
                '<span class="wa-dica">' + esc(m.idioma) + '</span></div>' +
                (m.motivo ? '<div class="wa-dica" style="margin-bottom:8px">Motivo: ' + esc(m.motivo) + '</div>' : '') +
                '<div class="wa-previa">' + esc(renderizar(m)) + '</div></div>';
        }).join('');
    }

    async function carregarModelos(semDesenhar) {
        E.modelos = (await api('/api/wa/modelos')).modelos;
        if (!semDesenhar) { desenharModelos(); previaDoNovoModelo(); }
    }

    function botoesDoFormulario() {
        return $('#m-botoes').value.split('\n').map((l) => l.trim()).filter(Boolean).map((l) => {
            const i = l.indexOf('|');
            return i < 0 ? { tipo: 'resposta', texto: l } : { tipo: 'link', texto: l.slice(0, i).trim(), url: l.slice(i + 1).trim() };
        });
    }

    function previaDoNovoModelo() {
        const corpo = $('#m-corpo').value;
        const nums = variaveis(corpo);
        const caixa = $('#m-exemplos');
        const antigos = {};
        $$('input', caixa).forEach((i) => { antigos[i.dataset.n] = i.value; });
        if (nums.join() !== $$('input', caixa).map((i) => i.dataset.n).join()) {
            caixa.innerHTML = nums.map((n) => '<label class="wa-campo">Exemplo de {{' + n + '}} (a Meta exige)<input class="wa-in" data-n="' + n + '" value="' + esc(antigos[n] || '') + '"></label>').join('');
        }
        const exemplos = $$('input', caixa).map((i) => i.value.trim());
        const linhas = [];
        if ($('#m-cabecalho').value.trim()) linhas.push($('#m-cabecalho').value.trim());
        linhas.push(corpo.replace(/\{\{\s*(\d+)\s*\}\}/g, (m, n) => exemplos[nums.indexOf(Number(n))] || m));
        if ($('#m-rodape').value.trim()) linhas.push($('#m-rodape').value.trim());
        botoesDoFormulario().forEach((b) => linhas.push('[ ' + b.texto + ' ]'));
        $('#m-previa').textContent = linhas.join('\n') || '…';
        const p = E.estado ? E.estado.precos : null;
        if (p) {
            const cat = $('#m-categoria').value === 'MARKETING' ? 'marketing' : 'utility';
            $('#m-preco').textContent = 'Referência: ' + reaisFino(p[cat]) + ' por mensagem entregue.';
        }
    }

    async function criarModelo(botao) {
        ocupado(botao, true);
        erro('m-erro');
        try {
            const r = await api('/api/wa/modelos', {
                nome: $('#m-nome').value.trim(), categoria: $('#m-categoria').value, corpo: $('#m-corpo').value,
                exemplos_corpo: $$('#m-exemplos input').map((i) => i.value.trim()),
                cabecalho: $('#m-cabecalho').value, rodape: $('#m-rodape').value, botoes: botoesDoFormulario(),
            });
            E.modelos = r.modelos;
            desenharModelos();
            ['m-nome', 'm-cabecalho', 'm-corpo', 'm-rodape', 'm-botoes'].forEach((id) => { document.getElementById(id).value = ''; });
            previaDoNovoModelo();
            window.mostrarToast('Modelo enviado para análise da Meta' + (r.categoria !== $('#m-categoria').value ? ' — ela classificou como ' + (CATEGORIA[r.categoria] || r.categoria) : ''));
        } catch (e) {
            erro('m-erro', e);
        }
        ocupado(botao, false);
    }

    // ── Disparos ────────────────────────────────────────────────────────────

    function desenharCustos(c) {
        const caixa = $('#d-custos');
        if (!c.categorias.length) { caixa.innerHTML = '<p class="wa-dica" style="margin:0">Nada enviado ainda.</p>'; return; }
        caixa.innerHTML = '<table class="wa-tab"><thead><tr><th>Categoria</th><th>Enviadas</th><th>Entregues</th><th>Cobradas</th><th>Custo Meta</th></tr></thead><tbody>' +
            c.categorias.map((l) => '<tr><td>' + esc(CATEGORIA[String(l.categoria).toUpperCase()] || (l.categoria === 'service' ? 'Atendimento' : l.categoria)) + '</td><td>' + inteiro(l.enviadas) + '</td><td>' + inteiro(l.entregues) + '</td><td>' + inteiro(l.cobradas) + '</td><td>' + reais(l.custo_meta) + '</td></tr>').join('') +
            '</tbody></table><p class="wa-dica" style="margin:10px 0 0">Total: <b>' + reais(c.custo_meta) + '</b>' +
            (c.margem_pct ? ' · com a margem de ' + esc(c.margem_pct) + '%: <b>' + reais(c.com_margem) + '</b>' : '') +
            '. "Cobradas" é o que a Meta marcou como cobrado na confirmação de entrega; o valor usa a tabela de referência, não a fatura.</p>';
    }

    function desenharListaDisparos(lista) {
        const corpo = $('#d-lista-disparos');
        if (!lista.length) { corpo.innerHTML = '<tr><td colspan="4" class="wa-vazio">Nenhum disparo ainda.</td></tr>'; return; }
        corpo.innerHTML = lista.map((d) => {
            const s = SITUACAO_DISPARO[d.status] || [d.status, ''];
            return '<tr class="clicavel" data-acao="abrir-disparo" data-id="' + esc(d.id) + '"><td>' + esc(d.nome) + '<div class="wa-dica">' + esc(dataHora(d.criado_em)) + '</div></td>' +
                '<td>' + esc(d.template_nome) + '</td><td><span class="wa-chip ' + s[1] + '">' + esc(s[0]) + '</span></td><td>' + inteiro(d.enviados) + ' / ' + inteiro(d.total) + '</td></tr>';
        }).join('');
    }

    function prepararFormularioDisparo() {
        const aprovados = E.modelos.filter((m) => m.status === 'APPROVED');
        const sel = $('#d-modelo');
        const atual = sel.value;
        sel.innerHTML = aprovados.length
            ? aprovados.map((m) => '<option value="' + esc(m.id) + '">' + esc(m.nome) + ' · ' + esc(CATEGORIA[m.categoria] || m.categoria || '') + '</option>').join('')
            : '<option value="">Nenhum modelo aprovado</option>';
        if (aprovados.some((m) => m.id === atual)) sel.value = atual;
        variaveisDoDisparo();
        const temCrm = E.estado && E.estado.crm;
        $('#d-crm').hidden = !temCrm || $('input[name="d-origem"]:checked').value !== 'crm';
        if (!temCrm) { $('input[name="d-origem"][value="lista"]').checked = true; $('input[name="d-origem"][value="crm"]').disabled = true; }
        $('#d-lista-campo').hidden = $('input[name="d-origem"]:checked').value !== 'lista';
        if (!$('#d-etapas').innerHTML) {
            $('#d-etapas').innerHTML = ETAPAS.map((e) => '<label><input type="checkbox" value="' + e[0] + '"' + (e[0] !== 'fechado' ? ' checked' : '') + '> ' + e[1] + '</label>').join('') +
                '<label><input type="checkbox" id="d-abandono"> Incluir abandono de formulário</label>';
        }
        contarPublico();
    }

    function variaveisDoDisparo() {
        const m = E.modelos.find((x) => x.id === $('#d-modelo').value);
        const caixa = $('#d-variaveis');
        if (!m) { caixa.innerHTML = ''; return; }
        const campos = camposDeVariaveis(m, 'd', true);
        caixa.innerHTML = campos + (campos
            ? '<label class="wa-campo">Se a pessoa não tiver nome, usar<input class="wa-in" id="d-nome-padrao" placeholder="deixe vazio para pular quem não tem nome"></label>' +
              '<p class="wa-dica" style="margin:-4px 0 12px">Escreva <code>{primeiro_nome}</code> ou <code>{nome}</code> onde entra o nome de cada pessoa; o resto vai igual para todos.</p>'
            : '');
    }

    function etapasMarcadas() {
        return $$('#d-etapas input[type="checkbox"]:checked').filter((i) => i.id !== 'd-abandono').map((i) => i.value);
    }

    async function contarPublico() {
        if (!E.estado || !E.estado.crm || $('#d-crm').hidden) return;
        const abandono = $('#d-abandono') && $('#d-abandono').checked;
        try {
            const r = await api('/api/wa/disparos/publico?etapas=' + encodeURIComponent(etapasMarcadas().join(',')) + '&abandono=' + (abandono ? '1' : '0'));
            $('#d-crm-total').textContent = inteiro(r.total) + ' lead(s) ativo(s) com esse filtro.';
        } catch (e) { /* contagem é só apoio */ }
    }

    async function carregarDisparos() {
        if (!E.modelos.length) await carregarModelos(true);
        prepararFormularioDisparo();
        const r = await api('/api/wa/disparos');
        desenharListaDisparos(r.disparos);
        desenharCustos(r.custos);
    }

    function desenharDisparo(d) {
        E.disparo = d;
        const caixa = $('#d-detalhe');
        caixa.hidden = false;
        const s = SITUACAO_DISPARO[d.status] || [d.status, ''];
        const f = d.fila;
        const num = (v, rotulo) => '<div class="wa-num"><b>' + inteiro(v) + '</b><span>' + rotulo + '</span></div>';
        let acoes = '';
        if (d.status === 'rascunho' || d.status === 'pausada') {
            acoes += '<div class="wa-linha" style="margin-bottom:10px"><input class="wa-in" id="d-teste-numero" placeholder="Seu WhatsApp, para o teste" style="max-width:240px">' +
                '<button class="wa-btn" data-acao="disparo-teste">Mandar teste</button></div>' +
                '<div class="wa-linha"><button class="wa-btn forte" data-acao="disparo-iniciar"' + (d.testado && f.pendente ? '' : ' disabled') + '>' +
                (d.status === 'pausada' ? 'Retomar envio' : 'Liberar envio') + ' para ' + inteiro(f.pendente) + '</button>' +
                '<button class="wa-btn perigo" data-acao="disparo-cancelar">Cancelar disparo</button></div>' +
                (d.testado ? '' : '<p class="wa-dica" style="margin:8px 0 0">O envio só libera depois de um teste que a Meta aceite.</p>');
        } else if (d.status === 'enviando') {
            acoes += '<div class="wa-linha"><button class="wa-btn" data-acao="disparo-pausar">Pausar</button><button class="wa-btn perigo" data-acao="disparo-cancelar">Cancelar o que falta</button></div>';
        }
        const motivos = (lista, titulo) => lista.length
            ? '<p class="wa-dica" style="margin:10px 0 0"><b>' + titulo + '</b><br>' + lista.map((m) => inteiro(m.n) + '× ' + esc(m.motivo)).join('<br>') + '</p>' : '';
        caixa.innerHTML =
            '<div class="wa-linha wa-entre"><div class="card-title" style="margin:0">' + esc(d.nome) + '</div><span class="wa-chip ' + s[1] + '">' + esc(s[0]) + '</span></div>' +
            (d.pausa_motivo ? '<p class="wa-erro">' + esc(d.pausa_motivo) + '</p>' : '') +
            '<div class="wa-nums">' + num(f.pendente, 'na fila') + num(f.enviado, 'aceitas pela Meta') + num(d.entregues, 'entregues') + num(d.lidas, 'lidas') +
            num(d.respostas, 'responderam') + num(f.falhou + d.falharam_depois, 'não chegaram') + num(f.pulado, 'puladas') + (f.incerto ? num(f.incerto, 'incertas') : '') + '</div>' +
            '<div class="wa-linha" style="align-items:flex-start"><div class="wa-previa">' + esc(d.previa) + '</div>' +
            '<div class="wa-dica" style="flex:1;min-width:200px">Modelo <b>' + esc(d.template_nome) + '</b> · ' + esc(CATEGORIA[d.categoria] || d.categoria || '') + '<br>' +
            'Referência: ' + reaisFino(d.preco_unitario) + ' por entregue<br>' +
            (f.pendente ? 'Falta enviar: até <b>' + reais(d.custo_previsto) + '</b> na Meta' +
                (d.custo_previsto_com_margem !== d.custo_previsto ? ' (' + reais(d.custo_previsto_com_margem) + ' com a sua margem)' : '') + '<br>' : '') +
            'Já cobrado pela Meta: <b>' + reais(d.custo_cobrado) + '</b> (' + inteiro(d.cobradas) + ' mensagens)</div></div>' +
            motivos(d.motivos_recusa, 'Por que não chegaram') + motivos(d.motivos_pulo, 'Puladas e incertas') +
            (f.incerto ? '<p class="wa-dica" style="margin:8px 0 0">Incertas: o envio caiu no meio e não dá para saber se chegou. Não são reenviadas sozinhas para ninguém receber (e você pagar) duas vezes.</p>' : '') +
            '<div style="margin-top:14px">' + acoes + '</div><p class="wa-erro" id="d-erro-detalhe" role="alert"></p>';
    }

    async function abrirDisparo(id) {
        desenharDisparo(await api('/api/wa/disparos/' + encodeURIComponent(id)));
        $('#d-detalhe').scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }

    async function montarDisparo(botao) {
        ocupado(botao, true);
        erro('d-erro');
        try {
            const origem = $('input[name="d-origem"]:checked').value;
            const padrao = $('#d-nome-padrao');
            const r = await api('/api/wa/disparos', Object.assign({
                nome: $('#d-nome').value.trim(), template_id: $('#d-modelo').value, origem: origem,
                etapas: etapasMarcadas(), abandono: !!($('#d-abandono') && $('#d-abandono').checked),
                lista: $('#d-lista').value, nome_padrao: padrao ? padrao.value.trim() : '',
            }, lerVariaveis($('#d-variaveis'))));
            desenharDisparo(r.resumo);
            const avisos = [];
            if (r.repetidos) avisos.push(r.repetidos + ' repetido(s) juntado(s)');
            if (r.invalidos_total) avisos.push(r.invalidos_total + ' telefone(s) inválido(s): ' + r.invalidos.slice(0, 5).join(', '));
            if (avisos.length) erro('d-erro-detalhe', new Error(avisos.join(' · ')));
            carregarDisparos().catch(() => {});
            $('#d-detalhe').scrollIntoView({ behavior: 'smooth', block: 'nearest' });
        } catch (e) {
            erro('d-erro', e);
        }
        ocupado(botao, false);
    }

    async function acaoDoDisparo(acao, botao) {
        if (!E.disparo) return;
        const corpo = {};
        if (acao === 'teste') corpo.telefone = $('#d-teste-numero').value.trim();
        if (acao === 'cancelar' && !window.confirm('Cancelar este disparo? O que já saiu não volta.')) return;
        if (acao === 'iniciar' && !window.confirm('Enviar para ' + inteiro(E.disparo.fila.pendente) + ' pessoa(s)? Custo de até ' + reais(E.disparo.custo_previsto) + ' na Meta.')) return;
        ocupado(botao, true);
        try {
            desenharDisparo(await api('/api/wa/disparos/' + encodeURIComponent(E.disparo.id) + '/' + acao, corpo));
            if (acao === 'teste') window.mostrarToast('Teste aceito pela Meta. Confira no seu WhatsApp antes de liberar.');
            carregarDisparos().catch(() => {});
        } catch (e) {
            erro('d-erro-detalhe', e);
            ocupado(botao, false);
        }
    }

    // ── Conexão ─────────────────────────────────────────────────────────────

    function desenharConexao() {
        const est = E.estado;
        if (!est) return;
        const caixa = $('#c-contas');
        if (!est.app_configurado) {
            caixa.innerHTML = '<p class="wa-erro">APP_ID e APP_SECRET não estão configurados no servidor.</p>';
        } else if (!est.contas.length) {
            caixa.innerHTML = '<p class="wa-dica" style="margin:0">Nenhum número conectado ainda.</p>';
        } else {
            caixa.innerHTML = est.contas.map((c) =>
                '<div style="padding:10px 0" data-conta="' + esc(c.id) + '">' +
                '<div class="wa-linha wa-entre"><div><b>' + esc(c.nome) + '</b> · ' + esc(c.numero || '') +
                '<div class="wa-dica">' + (c.qualidade ? 'Qualidade ' + esc(c.qualidade) + ' · ' : '') +
                'token ' + (c.token_vencido ? '<span style="color:var(--danger)">vencido</span>' : (c.token_expira_em ? 'vence em ' + esc(dia(c.token_expira_em)) : 'não vence')) + '</div></div>' +
                '<div class="wa-linha">' + (c.ativo
                    ? '<button class="wa-btn" data-acao="ver-situacao">Conferir de novo</button><button class="wa-btn" data-acao="alternar-conta" data-ativo="0">Desativar</button>'
                    : '<span class="wa-chip ruim">Desativado</span><button class="wa-btn" data-acao="alternar-conta" data-ativo="1">Reativar</button>') + '</div></div>' +
                (c.ativo ? '<div data-situacao style="margin-top:10px"><p class="wa-dica" style="margin:0">Conferindo na Meta…</p></div>' : '') + '</div>').join('');
            est.contas.filter((c) => c.ativo).forEach((c) => carregarSituacao(c.id));
        }
        $('#c-salvo').hidden = !est.contas.some((c) => c.ativo);
        $$('#aba-conexao [data-link]').forEach((a) => { a.href = est.links[a.dataset.link]; });
        // O passo a passo usa o nosso portfólio na Meta: só serve para a casa.
        $$('#aba-conexao details.wa-passo').forEach((d) => { d.hidden = !est.da_casa; });
        $('#c-suporte').hidden = !!est.da_casa;
        $('#aba-conexao .wa-passo-titulo span').hidden = !est.da_casa;      // sem os passos 1 a 4, não é "5"
        const p = est.precos;
        $('#c-precos').innerHTML = '<table class="wa-tab"><tbody>' +
            '<tr><td>Marketing</td><td style="white-space:nowrap">' + reaisFino(p.marketing) + '</td><td class="wa-dica">modelo de oferta, novidade, reativação</td></tr>' +
            '<tr><td>Utilidade</td><td style="white-space:nowrap">' + reaisFino(p.utility) + '</td><td class="wa-dica">modelo de aviso sobre algo que a pessoa já fez</td></tr>' +
            '<tr><td>Atendimento</td><td style="white-space:nowrap">' + reaisFino(p.service) + '</td><td class="wa-dica">texto livre na janela de 24h; as primeiras ' + inteiro(est.servico_gratis_mes) + ' do mês por número são grátis</td></tr>' +
            '<tr><td>Veio de anúncio</td><td>grátis</td><td class="wa-dica">conversa que começa por anúncio "clique para o WhatsApp"</td></tr>' +
            '</tbody></table><p class="wa-dica" style="margin:10px 0 0">Tabela de referência (vigência ' + esc(est.precos_vigencia.split('-').reverse().join('/')) + '), ainda não conferida na tabela oficial em reais. Mensagem que a pessoa manda nunca é cobrada.</p>';
    }

    const MARCA = { ok: '✓', alerta: '!', ruim: '✕', manual: '?' };
    const NOME_DO_LINK = { numero: 'Abrir na Meta', mensagens: 'Conferir na Meta', sistema: 'Gerar outro token', gerenciador: 'Abrir na Meta', app: 'Abrir o app' };

    function desenharPasso(p) {
        let botao = '';
        if (p.acao === 'registrar-numero') {
            botao = '<form class="wa-linha" data-pin style="margin-top:8px"><input class="wa-in" style="width:150px" type="password" inputmode="numeric" maxlength="6" autocomplete="new-password" aria-label="PIN de 6 dígitos" placeholder="PIN de 6 dígitos">' +
                '<button class="wa-btn" type="submit">Ligar na API</button></form>' +
                '<p class="wa-dica" style="margin:6px 0 0">Guarde o PIN: a Meta pede para mudar o número de lugar. O Optimizer não guarda.</p>';
        } else if (p.acao === 'ligar-webhook') {
            botao = '<div style="margin-top:8px"><button class="wa-btn" data-acao="ligar-webhook">' + (p.estado === 'ruim' ? 'Ligar recebimento' : 'Ligar de novo') + '</button></div>';
        } else if (p.link && E.estado.links[p.link]) {
            botao = '<div style="margin-top:8px"><a class="wa-btn" target="_blank" rel="noopener noreferrer" href="' + esc(E.estado.links[p.link]) + '">' + NOME_DO_LINK[p.link] + ' ↗</a></div>';
        }
        return '<div class="wa-check ' + esc(p.estado) + '"><i>' + (MARCA[p.estado] || '') + '</i><div><b>' + esc(p.titulo) + '</b><div class="wa-dica">' + esc(p.detalhe) + '</div>' + botao + '</div></div>';
    }

    async function carregarSituacao(id) {
        const achar = () => $('[data-conta="' + id + '"] [data-situacao]');
        let html;
        try {
            const r = await api('/api/wa/conexao/' + encodeURIComponent(id) + '/situacao');
            html = r.passos.map(desenharPasso).join('');
        } catch (e) {
            html = '<p class="wa-erro" style="margin:0">' + esc(e.message) + '</p>';
        }
        const caixa = achar();               // a lista pode ter sido redesenhada no meio
        if (caixa) caixa.innerHTML = html;
    }

    async function conferirToken(botao, usarSalvo) {
        ocupado(botao, true);
        erro('c-erro');
        $('#c-opcoes').innerHTML = '';
        try {
            const token = $('#c-token').value.trim();
            const pedido = usarSalvo ? { usar_salvo: true } : { token: token };
            const r = await api('/api/wa/conexao/conferir', pedido);
            E.tokenConferido = pedido;
            let html = r.avisos.length
                ? r.avisos.map((t) => '<p class="wa-aviso" style="margin:0 0 10px">' + esc(t) + '</p>').join('')
                : '<p class="wa-dica" style="margin:0 0 10px;color:var(--success)">✓ Token válido, do usuário do sistema e só com as permissões do WhatsApp.</p>';
            let quantos = 0;
            r.opcoes.forEach((o) => {
                if (!o.numeros.length) html += '<p class="wa-dica">' + esc(o.nome) + ': nenhum número nesta conta.</p>';
                o.numeros.forEach((n) => {
                    quantos += 1;
                    html += '<label class="wa-opcao"><input type="radio" name="c-numero" value="' + esc(o.waba_id) + '|' + esc(n.phone_number_id) + '">' +
                        '<span><b>' + esc(n.numero || n.phone_number_id) + '</b> · ' + esc(n.nome_verificado || 'sem nome verificado') +
                        '<br><span class="wa-dica">Conta ' + esc(o.nome) + (n.plataforma === 'CLOUD_API' ? ' · na API oficial' : (n.confirmado ? ' · falta ligar na API, depois de conectar' : ' · falta confirmar o código na Meta')) + '</span></span></label>';
                });
            });
            $('#c-opcoes').innerHTML = html + (quantos ? '<button class="wa-btn forte" data-acao="salvar-conexao">Conectar o número marcado</button>' : '');
            if (quantos === 1) $('input[name="c-numero"]').checked = true;
        } catch (e) {
            erro('c-erro', e);
        }
        ocupado(botao, false);
    }

    async function salvarConexao(botao) {
        const marcado = $('input[name="c-numero"]:checked');
        if (!marcado) return erro('c-erro', new Error('Marque um número.'));
        ocupado(botao, true);
        erro('c-erro');
        try {
            const partes = marcado.value.split('|');
            const r = await api('/api/wa/conexao/salvar', Object.assign({ waba_id: partes[0], phone_number_id: partes[1] }, E.tokenConferido));
            E.tokenConferido = null;
            $('#c-token').value = '';
            $('#c-opcoes').innerHTML = '';
            E.conta = r.conta.id;
            await carregarEstado();
            desenharConexao();
            window.mostrarToast('Número conectado. Veja ao lado o que ainda falta.');
            ocupado(botao, false);
            if (r.aviso) erro('c-erro', new Error(r.aviso));
        } catch (e) {
            erro('c-erro', e);
            ocupado(botao, false);
        }
    }

    async function acaoDaConta(acao, botao, pin) {
        const id = botao.closest('[data-conta]').dataset.conta;
        const pedido = {
            'ligar-webhook': ['/webhook', {}, 'Recebimento ligado. Mande uma mensagem para o número para conferir.'],
            'registrar-numero': ['/registrar', { pin: pin }, 'Número ligado na API.'],
            'alternar-conta': ['/ativo', { ativo: botao.dataset.ativo === '1' }, ''],
        }[acao];
        ocupado(botao, true);
        erro('c-erro-conta');
        try {
            await api('/api/wa/conexao/' + encodeURIComponent(id) + pedido[0], pedido[1]);
            await carregarEstado();
            desenharConexao();
            if (pedido[2]) window.mostrarToast(pedido[2]);
        } catch (e) {
            erro('c-erro-conta', e);
            ocupado(botao, false);
        }
    }

    // ── Eventos ─────────────────────────────────────────────────────────────

    const ACOES = {
        'abrir-conversa': (el) => abrirConversa(el.dataset.id),
        'nova-conversa': novaConversa,
        'enviar-texto': enviarTexto,
        'abrir-modelo': abrirPainelModelo,
        'enviar-modelo': enviarModelo,
        'optout': async (el) => {
            await api('/api/wa/conversas/' + encodeURIComponent(E.contato.id) + '/optout', { saiu: el.dataset.saiu === '1' });
            await abrirConversa(E.contato.id, true);
        },
        'sincronizar-modelos': async (el) => {
            ocupado(el, true);
            try { E.modelos = (await api('/api/wa/modelos/sincronizar', {})).modelos; desenharModelos(); }
            finally { ocupado(el, false); }
        },
        'criar-modelo': criarModelo,
        'montar-disparo': montarDisparo,
        'abrir-disparo': (el) => abrirDisparo(el.dataset.id),
        'disparo-teste': (el) => acaoDoDisparo('teste', el),
        'disparo-iniciar': (el) => acaoDoDisparo('iniciar', el),
        'disparo-pausar': (el) => acaoDoDisparo('pausar', el),
        'disparo-cancelar': (el) => acaoDoDisparo('cancelar', el),
        'conferir-token': (el) => conferirToken(el),
        'conferir-salvo': (el) => conferirToken(el, true),
        'ver-situacao': (el) => { erro('c-erro-conta'); return carregarSituacao(el.closest('[data-conta]').dataset.conta); },
        'salvar-conexao': salvarConexao,
        'remover-membro': async (el) => {
            if (el.dataset.certeza !== '1') { el.dataset.certeza = '1'; el.textContent = 'Confirmar remoção'; return; }
            try { desenharEquipe((await api('/api/wa/equipe/' + encodeURIComponent(el.dataset.id) + '/remover', {})).equipe); }
            catch (e) { erro('ct-erro-equipe', e); }
        },
        'cancelar-convite': async (el) => {
            try { desenharEquipe((await api('/api/wa/equipe/convite/' + encodeURIComponent(el.dataset.id) + '/cancelar', {})).equipe); }
            catch (e) { erro('ct-erro-equipe', e); }
        },
        'copiar-link': async () => {
            const campo = $('#ct-link-valor');
            campo.select();
            try { await navigator.clipboard.writeText(campo.value); window.mostrarToast('Link copiado.'); } catch (e) { document.execCommand('copy'); }
        },
        'encerrar-sessoes': async () => {
            try { await api('/auth/encerrar-sessoes', {}); window.mostrarToast('Os outros aparelhos foram desconectados.'); }
            catch (e) { erro('ct-erro-senha', e); }
        },
        'sair-suporte': async () => { await api('/api/wa/clientes/sair', {}); location.href = '/whatsapp/clientes'; },
        'ligar-webhook': (el) => acaoDaConta('ligar-webhook', el),
        'alternar-conta': (el) => acaoDaConta('alternar-conta', el),
    };

    document.getElementById('wa').addEventListener('click', (ev) => {
        const aba = ev.target.closest('.wa-aba');
        if (aba) { abrirAba(aba.dataset.aba); return; }
        const el = ev.target.closest('[data-acao]');
        if (!el || el.disabled) return;
        Promise.resolve(ACOES[el.dataset.acao](el)).catch((e) => erro('wa-erro-geral', e));
    });

    document.getElementById('wa').addEventListener('submit', (ev) => {
        const form = ev.target.closest('[data-pin]');
        if (!form) return;
        ev.preventDefault();
        acaoDaConta('registrar-numero', $('button', form), $('input', form).value.trim());
    });

    $('#ct-convidar').addEventListener('submit', convidar);
    $('#ct-senha').addEventListener('submit', trocarSenha);

    $('#wa-texto').addEventListener('keydown', (ev) => {
        if (ev.key === 'Enter' && !ev.shiftKey) { ev.preventDefault(); enviarTexto($('#wa-enviar')); }
    });
    let esperaBusca = null;
    $('#wa-busca').addEventListener('input', () => {
        clearTimeout(esperaBusca);
        esperaBusca = setTimeout(() => carregarConversas().catch(() => {}), 300);
    });
    $('#wa-conta').addEventListener('change', (ev) => {
        E.conta = ev.target.value; E.contato = null; E.modelos = []; E.disparo = null;
        $('#d-detalhe').hidden = true;
        abrirAba(E.aba);
    });
    ['m-corpo', 'm-cabecalho', 'm-rodape', 'm-botoes', 'm-categoria'].forEach((id) => {
        document.getElementById(id).addEventListener('input', previaDoNovoModelo);
    });
    $('#m-exemplos').addEventListener('input', previaDoNovoModelo);
    $('#d-modelo').addEventListener('change', variaveisDoDisparo);
    $('#aba-disparos').addEventListener('change', (ev) => {
        if (ev.target.name === 'd-origem' || ev.target.closest('#d-etapas')) prepararFormularioDisparo();
    });

    // Atualização sozinha: só com a aba do navegador visível, para não gastar
    // requisição (e conexão de banco) com a tela esquecida aberta.
    function tique() {
        if (document.hidden || !E.conta) return;
        if (E.aba === 'conversas') {
            carregarConversas().catch(() => {});
            if (E.contato) abrirConversa(E.contato.id, true).catch(() => {});
        } else if (E.aba === 'disparos' && E.disparo && E.disparo.status !== 'rascunho') {
            // Entrega, leitura e resposta continuam chegando depois que o envio termina.
            api('/api/wa/disparos/' + encodeURIComponent(E.disparo.id)).then(desenharDisparo).catch(() => {});
        }
    }

    (async function iniciar() {
        try {
            await carregarEstado();
        } catch (e) {
            erro('wa-erro-geral', e);
            return;
        }
        abrirAba(E.conta || E.estado.papel !== 'dono' ? 'conversas' : 'conexao');
        E.relogio = setInterval(tique, 6000);
    })();
})();
