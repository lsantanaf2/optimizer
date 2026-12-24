/* Tela /whatsapp/clientes: a casa vê todos os clientes e parceiros; o parceiro
   vê só os dele. Todo texto que vem do banco passa por esc(). */
(function () {
    'use strict';

    const $ = (s, r) => (r || document).querySelector(s);
    const esc = window._escHtml;
    const FUSO = 'America/Sao_Paulo';
    const SITUACAO = { teste: ['Teste', 'alerta'], ativa: ['Ativa', 'ok'], bloqueada: ['Bloqueada', 'ruim'], cancelada: ['Cancelada', 'ruim'] };
    const E = { lista: [], planos: [], daCasa: false, aberto: null };

    async function api(caminho, corpo) {
        const opcoes = { headers: { 'X-Requested-With': 'XMLHttpRequest' } };
        if (corpo !== undefined) {
            opcoes.method = 'POST';
            opcoes.headers['Content-Type'] = 'application/json';
            opcoes.body = JSON.stringify(corpo);
        }
        let resp;
        try { resp = await fetch(caminho, opcoes); } catch (e) { throw new Error('Sem conexão com o servidor.'); }
        let dados = {};
        try { dados = await resp.json(); } catch (e) { /* corpo vazio */ }
        if (!resp.ok) throw new Error(dados.error || ('Erro ' + resp.status));
        return dados;
    }
    function erro(id, e) { const el = document.getElementById(id); if (el) el.textContent = e ? (e.message || String(e)) : ''; }
    const inteiro = (v) => Number(v || 0).toLocaleString('pt-BR');
    const reais = (v) => 'R$ ' + Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const dia = (iso) => iso ? new Date(iso).toLocaleDateString('pt-BR', { timeZone: FUSO, day: '2-digit', month: '2-digit', year: 'numeric' }) : '';
    const diaDoCampo = (iso) => iso ? new Date(iso).toLocaleDateString('sv-SE', { timeZone: FUSO }) : '';
    const de = (usado, limite) => inteiro(usado) + (limite == null ? '' : ' / ' + inteiro(limite));
    function chip(c) {
        const s = SITUACAO[c.situacao] || [c.situacao, ''];
        const parado = !c.acesso.envia && (c.situacao === 'ativa' || c.situacao === 'teste');
        return '<span class="wc-chip ' + (parado ? 'ruim' : s[1]) + '">' + esc(parado ? 'Vencida' : s[0]) + '</span>';
    }

    // ── Lista ───────────────────────────────────────────────────────────────

    async function carregar() {
        const d = await api('/api/wa/clientes');
        E.lista = d.clientes; E.planos = d.planos; E.daCasa = d.da_casa;
        $('#n-da-casa').hidden = !E.daCasa;
        $('#n-plano').innerHTML = E.planos.map((p) => '<option value="' + esc(p.chave) + '">' + esc(p.nome) + ' · ' + reais(p.valor) + '</option>').join('');
        const numeros = E.lista.reduce((s, c) => s + c.numeros, 0);
        $('#wc-resumo').textContent = E.daCasa
            ? inteiro(E.lista.length) + ' conta(s) · ' + inteiro(numeros) + ' número(s) ligados'
            : 'Seu plano: ' + d.base.plano_nome + ' · ' + inteiro(numeros) + ' número(s) nos clientes' + (d.base.limites.numeros == null ? '' : ' · limite de ' + inteiro(d.base.limites.numeros) + ' no total');
        desenharLista();
    }

    function desenharLista() {
        const t = $('#wc-tabela');
        if (!E.lista.length) {
            t.innerHTML = '<tr><td class="wc-dica">Nenhum cliente ainda. Crie o primeiro ao lado.</td></tr>';
            return;
        }
        t.innerHTML = '<tr><th>Cliente</th>' + (E.daCasa ? '<th>Plano</th>' : '') + '<th>Situação</th>' + (E.daCasa ? '<th>Válido até</th>' : '') +
            '<th>Números</th><th>Pessoas</th><th>Enviadas no mês</th></tr>' +
            E.lista.map((c) => '<tr class="clicavel' + (c.parceiro_id && E.daCasa ? ' wc-filho' : '') + (E.aberto === c.id ? ' aberta' : '') + '" data-acao="abrir" data-id="' + esc(c.id) + '">' +
                '<td><b>' + esc(c.nome) + '</b>' + (c.tipo === 'parceiro' ? ' <span class="wc-chip">Parceiro · ' + inteiro(c.clientes) + ' cliente(s)</span>' : '') +
                (c.parceiro_nome && E.daCasa ? '<div class="wc-dica">de ' + esc(c.parceiro_nome) + '</div>' : '') + '</td>' +
                (E.daCasa ? '<td>' + esc(c.plano_nome) + '</td>' : '') + '<td>' + chip(c) + '</td>' +
                (E.daCasa ? '<td>' + (c.valido_ate ? esc(dia(c.valido_ate)) : '—') + '</td>' : '') +
                '<td class="n">' + de(c.numeros, c.parceiro_id ? null : c.limites.numeros) + '</td>' +
                '<td class="n">' + de(c.usuarios, c.parceiro_id ? null : c.limites.usuarios) + '</td>' +
                '<td class="n">' + inteiro(c.enviadas_mes) + '</td></tr>').join('');
    }

    // ── Detalhe ─────────────────────────────────────────────────────────────

    function campo(rotulo, html) { return '<label class="wc-campo">' + rotulo + html + '</label>'; }
    function entrada(id, valor, extra) { return '<input class="wc-in" id="' + id + '" value="' + esc(valor == null ? '' : valor) + '" ' + (extra || '') + '>'; }

    async function abrir(id) {
        E.aberto = id;
        desenharLista();
        const d = await api('/api/wa/clientes/' + encodeURIComponent(id));
        const c = d.cliente, caixa = $('#wc-detalhe'), doParceiro = !!c.parceiro_id;
        const situacoes = (E.daCasa && !doParceiro ? ['teste', 'ativa', 'bloqueada', 'cancelada'] : ['ativa', 'bloqueada', 'cancelada']);
        let h = '<div class="wc-linha wc-entre"><div class="card-title" style="margin:0">' + esc(c.nome) + '</div>' + chip(c) + '</div>' +
            (c.acesso.aviso ? '<p class="wc-dica" style="margin:6px 0 0">' + esc(c.acesso.aviso) + '</p>' : '') +
            '<p style="margin:12px 0"><button class="wc-btn forte" data-acao="entrar" data-id="' + esc(c.id) + '">Abrir o painel deste cliente</button></p>' +
            '<p class="wc-dica" style="margin:0 0 14px">Você entra como suporte: vê as conversas e pode conectar o número por ele. O acesso fica registrado.</p>' +
            '<form id="wc-editar" data-id="' + esc(c.id) + '"><div class="wc-grade">' +
            campo('Nome', entrada('e-nome', c.nome, 'required maxlength="120"')) +
            campo('Situação', '<select class="wc-sel" id="e-situacao">' + situacoes.map((s) => '<option value="' + s + '"' + (s === c.situacao ? ' selected' : '') + '>' + SITUACAO[s][0] + '</option>').join('') + '</select>');
        if (E.daCasa && !doParceiro) {
            h += campo('Tipo', '<select class="wc-sel" id="e-tipo"><option value="cliente">Cliente final</option><option value="parceiro"' + (c.tipo === 'parceiro' ? ' selected' : '') + '>Parceiro</option></select>') +
                campo('Plano', '<select class="wc-sel" id="e-plano">' + E.planos.map((p) => '<option value="' + esc(p.chave) + '"' + (p.chave === c.plano ? ' selected' : '') + '>' + esc(p.nome) + '</option>').join('') + '</select>') +
                campo('Válido até', entrada('e-valido', diaDoCampo(c.valido_ate), 'type="date"')) +
                campo('Mensalidade (vazio = a do plano)', entrada('e-valor', c.valor_mensal, 'inputmode="decimal" placeholder="' + esc(c.limites.valor) + '"')) +
                campo('Números (vazio = o do plano)', entrada('e-numeros', c.max_numeros, 'inputmode="numeric" placeholder="' + esc(c.limites.numeros == null ? 'sem limite' : c.limites.numeros) + '"')) +
                campo('Pessoas (vazio = o do plano)', entrada('e-usuarios', c.max_usuarios, 'inputmode="numeric" placeholder="' + esc(c.limites.usuarios == null ? 'sem limite' : c.limites.usuarios) + '"'));
        }
        h += campo('Contato', entrada('e-contato', c.contato_nome, 'maxlength="200"')) +
            campo('E-mail', entrada('e-email', c.contato_email, 'maxlength="200"')) +
            campo('WhatsApp', entrada('e-fone', c.contato_fone, 'maxlength="40"')) +
            campo('CPF ou CNPJ', entrada('e-doc', c.documento, 'maxlength="40"')) + '</div>';
        if (E.daCasa && !doParceiro) {
            h += campo('Link de pagamento (aparece para o cliente como botão Pagar)', entrada('e-link', c.link_pagamento, 'placeholder="https://"')) +
                campo('Atendimento por IA' + (c.tipo === 'parceiro' ? ' (vale para os clientes dele)' : ''),
                      '<select class="wc-sel" id="e-ia"><option value="0">Não liberado</option><option value="1"' + (c.ia_liberada ? ' selected' : '') + '>Liberado</option></select>');
        }
        h += campo('Anotações (só você vê)', '<textarea class="wc-ta" id="e-obs" maxlength="2000">' + esc(c.obs || '') + '</textarea>') +
            '<button class="wc-btn forte" type="submit">Salvar</button><p class="wc-erro" id="e-erro" role="alert"></p></form>';

        if (E.daCasa && !doParceiro) {
            h += '<div class="wc-sub">Lançar pagamento recebido</div><form id="wc-pagar" data-id="' + esc(c.id) + '"><div class="wc-grade">' +
                campo('Valor recebido', entrada('p-valor', c.limites.valor, 'inputmode="decimal" required')) +
                campo('Meses pagos', entrada('p-meses', 1, 'type="number" min="1" max="24" required')) +
                campo('Forma', '<select class="wc-sel" id="p-forma"><option>Pix</option><option>Boleto</option><option>Cartão</option><option>Outro</option></select>') + '</div>' +
                '<button class="wc-btn" type="submit">Lançar e liberar</button><p class="wc-erro" id="p-erro" role="alert"></p></form>' +
                (d.pagamentos.length ? '<table class="wc-tab" style="margin-top:10px">' + d.pagamentos.map((p) => '<tr><td>' + esc(dia(p.criado_em)) + '</td><td>' + reais(p.valor) + '</td><td>' + esc(p.forma || '') + '</td><td>até ' + esc(dia(p.valido_ate)) + '</td></tr>').join('') + '</table>' : '');
        }

        h += '<div class="wc-sub">Quem entra neste painel</div><div id="wc-equipe">' + equipeHtml(d.equipe, c.id) + '</div>' +
            '<form id="wc-convidar" data-id="' + esc(c.id) + '" style="margin-top:10px"><div class="wc-linha" style="flex-wrap:nowrap">' +
            '<input class="wc-in" id="c-email" type="email" required placeholder="E-mail de outro dono">' +
            '<button class="wc-btn" type="submit">Gerar convite</button></div><p class="wc-erro" id="c-erro" role="alert"></p></form>' +
            '<div class="wc-link" id="c-link" hidden><p class="wc-dica" style="margin:0 0 6px">Link do convite (vale 7 dias, só aparece agora):</p>' +
            '<div class="wc-linha" style="flex-wrap:nowrap"><input class="wc-in" id="c-link-valor" readonly><button class="wc-btn" type="button" data-acao="copiar" data-de="c-link-valor">Copiar</button></div></div>' +
            '<div class="wc-sub">Uso neste mês</div><p class="wc-dica" style="margin:0">' + inteiro(d.uso.enviadas) + ' enviadas · ' + inteiro(d.uso.recebidas) + ' recebidas · ' +
            inteiro(d.uso.numeros) + ' número(s) · ' + inteiro(d.uso.usuarios) + ' pessoa(s)</p>';
        caixa.innerHTML = h;
        caixa.hidden = false;
        caixa.scrollIntoView({ block: 'nearest' });
    }

    function equipeHtml(eq, orgId) {
        return eq.membros.map((m) => '<div class="wc-pessoa"><div>' + esc(m.email) + '<div class="wc-dica">' + (m.papel === 'dono' ? 'Dono' : 'Atendente') + '</div></div>' +
                '<div class="wc-linha" style="flex-wrap:nowrap"><button class="wc-btn" data-acao="reacesso" data-org="' + esc(orgId) + '" data-id="' + esc(m.user_id) + '" title="Para quem esqueceu a senha ou perdeu o celular do código">Novo link de acesso</button>' +
                '<button class="wc-btn perigo" data-acao="remover" data-org="' + esc(orgId) + '" data-id="' + esc(m.user_id) + '">Remover</button></div></div>').join('') +
            eq.convites.map((c) => '<div class="wc-pessoa"><div>' + esc(c.email) + '<div class="wc-dica">Convite em aberto até ' + esc(dia(c.expira_em)) + '</div></div></div>').join('') ||
            '<p class="wc-dica" style="margin:0">Ninguém ainda. Gere um convite para o dono.</p>';
    }

    function valor(id) { const el = document.getElementById(id); return el ? el.value.trim() : undefined; }

    async function salvar(form) {
        erro('e-erro');
        const corpo = { nome: valor('e-nome'), situacao: valor('e-situacao'), contato_nome: valor('e-contato'), contato_email: valor('e-email'),
                        contato_fone: valor('e-fone'), documento: valor('e-doc'), obs: valor('e-obs') };
        [['tipo', 'e-tipo'], ['plano', 'e-plano'], ['valido_ate', 'e-valido'], ['valor_mensal', 'e-valor'], ['max_numeros', 'e-numeros'],
         ['max_usuarios', 'e-usuarios'], ['link_pagamento', 'e-link']].forEach((par) => { const v = valor(par[1]); if (v !== undefined) corpo[par[0]] = v; });
        if (valor('e-ia') !== undefined) corpo.ia_liberada = valor('e-ia') === '1';
        try {
            await api('/api/wa/clientes/' + encodeURIComponent(form.dataset.id), corpo);
            window.mostrarToast('Salvo.');
            await carregar();
            await abrir(form.dataset.id);
        } catch (e) { erro('e-erro', e); }
    }

    // ── Eventos ─────────────────────────────────────────────────────────────

    const raiz = document.getElementById('wc');

    raiz.addEventListener('click', async (ev) => {
        const el = ev.target.closest('[data-acao]');
        if (!el || el.disabled) return;
        const acao = el.dataset.acao;
        try {
            if (acao === 'abrir') await abrir(el.dataset.id);
            else if (acao === 'copiar') {
                const c = document.getElementById(el.dataset.de);
                c.select();
                try { await navigator.clipboard.writeText(c.value); } catch (e) { document.execCommand('copy'); }
                window.mostrarToast('Link copiado.');
            } else if (acao === 'entrar') {
                await api('/api/wa/clientes/' + encodeURIComponent(el.dataset.id) + '/entrar', {});
                location.href = '/whatsapp';
            } else if (acao === 'reacesso') {
                if (el.dataset.certeza !== '1') { el.dataset.certeza = '1'; el.textContent = 'Confirmar: a senha atual deixa de valer'; return; }
                const r = await api('/api/wa/clientes/' + encodeURIComponent(el.dataset.org) + '/membro/' + encodeURIComponent(el.dataset.id) + '/reacesso', {});
                $('#wc-equipe').innerHTML = equipeHtml(r.equipe, el.dataset.org);
                $('#c-link').hidden = false;
                $('#c-link-valor').value = r.link;
                window.mostrarToast('Link novo gerado. Mande para a pessoa.');
            } else if (acao === 'remover') {
                if (el.dataset.certeza !== '1') { el.dataset.certeza = '1'; el.textContent = 'Confirmar remoção'; return; }
                const r = await api('/api/wa/clientes/' + encodeURIComponent(el.dataset.org) + '/membro/' + encodeURIComponent(el.dataset.id) + '/remover', {});
                $('#wc-equipe').innerHTML = equipeHtml(r.equipe, el.dataset.org);
                carregar().catch(() => {});
            }
        } catch (e) { erro('wc-erro', e); }
    });

    raiz.addEventListener('submit', async (ev) => {
        ev.preventDefault();
        const form = ev.target, botao = $('button[type=submit]', form);
        botao.disabled = true;
        try {
            if (form.id === 'wc-novo') {
                erro('n-erro');
                try {
                    const r = await api('/api/wa/clientes', { nome: valor('n-nome'), email: valor('n-email'), contato_fone: valor('n-fone'),
                                                             tipo: valor('n-tipo'), plano: valor('n-plano') });
                    form.reset();
                    $('#n-link').hidden = !r.link;
                    $('#n-link-valor').value = r.link || '';
                    await carregar();
                } catch (e) { erro('n-erro', e); }
            } else if (form.id === 'wc-editar') {
                await salvar(form);
            } else if (form.id === 'wc-pagar') {
                erro('p-erro');
                try {
                    await api('/api/wa/clientes/' + encodeURIComponent(form.dataset.id) + '/pagamento',
                              { valor: valor('p-valor'), meses: valor('p-meses'), forma: valor('p-forma') });
                    window.mostrarToast('Pagamento lançado.');
                    await carregar();
                    await abrir(form.dataset.id);
                } catch (e) { erro('p-erro', e); }
            } else if (form.id === 'wc-convidar') {
                erro('c-erro');
                try {
                    const r = await api('/api/wa/clientes/' + encodeURIComponent(form.dataset.id) + '/convite', { email: valor('c-email'), papel: 'dono' });
                    $('#c-link').hidden = false;
                    $('#c-link-valor').value = r.link;
                    $('#wc-equipe').innerHTML = equipeHtml(r.equipe, form.dataset.id);
                    $('#c-email').value = '';
                } catch (e) { erro('c-erro', e); }
            }
        } finally { botao.disabled = false; }
    });

    carregar().catch((e) => erro('wc-erro', e));
})();
