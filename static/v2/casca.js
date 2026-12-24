// Casca da versão nova: menu, busca, troca de conta e avisos. As funções em
// window são as que as telas antigas esperam encontrar no base.html.
(function () {
    const $ = s => document.querySelector(s), cima = $('#v2-cima');
    const ic = window.ic = (nome, cls = '') => `<svg class="i ${cls}" aria-hidden="true"><use href="#i-${nome}"/></svg>`;

    // ---------- avisos ----------
    const TIPOS = { '✅': ['check', 'bom'], '❌': ['circle-alert', 'ruim'], '⚠️': ['triangle-alert', 'alerta'], '⚠': ['triangle-alert', 'alerta'] };
    let some;
    window.mostrarToast = msg => {
        const t = $('#toast'), texto = String(msg), chave = Object.keys(TIPOS).find(k => texto.startsWith(k));
        const [icone, cor] = TIPOS[chave] || [];
        // o texto pode trazer nome da Meta: entra como texto, nunca como HTML
        t.innerHTML = icone ? `<span class="${cor}">${ic(icone)}</span>` : '';
        t.append(texto.replace(/^[\p{Extended_Pictographic}\uFE0F\u200D\s]+/u, ''));
        t.classList.add('show');
        clearTimeout(some);
        some = setTimeout(() => t.classList.remove('show'), 4000);
    };

    // ---------- janela de busca e de contas ----------
    // Telas que dependem da conta: onde cada uma abre
    const TELAS_DA_CONTA = {
        criativos: id => `/conta/${id}`, otimizar: id => `/account/${id}/otimizar`,
        turbinada: id => `/account/${id}/turbinada`, anuncios: id => `/account/${id}/anuncios`,
    };
    const normal = s => String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '');
    let contas = [], buscando = false, pedido = null, soContas = false, foco = null;

    async function lerContas(redesenha) {
        if (buscando) return;
        buscando = true;
        const ler = async url => {
            const r = await fetch(url);
            // Sem Meta conectada: a página de contas leva ao login
            if (r.status === 401 && pedido) { location.href = pedido.href; return []; }
            return r.ok ? (await r.json()).accounts || [] : [];
        };
        try {
            if (!contas.length) { contas = await ler('/api/accounts/saved'); redesenha(); }
            // A do banco guarda o nome antigo; a da Meta manda
            const meta = await ler('/api/accounts/json'), ids = new Set(meta.map(c => String(c.account_id)));
            contas = [...contas.filter(c => !ids.has(String(c.account_id))), ...meta]
                .sort((a, b) => String(a.name || '').localeCompare(b.name || '', 'pt-BR', { numeric: true }));
        } catch (e) { /* fica com o que já tem */ }
        buscando = false;
        redesenha();
    }

    function abrirJanela(link, comTelas) {
        pedido = link && link.dataset ? link : null;
        soContas = !comTelas;
        foco = document.activeElement;
        cima.innerHTML = `<button type="button" class="v2-veu" data-v2="fechar" aria-label="Fechar"></button>
            <div class="v2-jan" role="dialog" aria-modal="true" aria-label="${comTelas ? 'Buscar' : 'Escolher conta'}">
            <input id="v2-q" autocomplete="off" aria-label="Buscar" placeholder="${comTelas ? 'Buscar tela ou conta' : pedido ? 'Escolha a conta para abrir ' + _escHtml(pedido.dataset.nome) : 'Buscar conta por nome ou número'}">
            <ul id="v2-res"></ul></div>`;
        const q = $('#v2-q');
        const desenhar = () => {
            const res = $('#v2-res');
            if (!res) return;
            const termo = normal(q.value).trim(), itens = [];
            if (!soContas) document.querySelectorAll('.v2-menu [data-tela]').forEach(a => {
                if (normal(a.dataset.tela).includes(termo)) itens.push(`<li><a href="${_escHtml(a.getAttribute('href'))}" ${a.dataset.pedeConta ? `data-pede-conta="${a.dataset.pedeConta}" data-nome="${_escHtml(a.dataset.nome)}"` : ''}>${ic(a.dataset.icone)}<span>${_escHtml(a.dataset.tela)}</span></a></li>`);
            });
            contas.filter(c => normal(c.name).includes(termo) || String(c.account_id).includes(termo)).forEach(c => {
                const id = String(c.account_id).replace(/\D/g, '');
                itens.push(`<li><button type="button" data-conta="${id}">${ic('briefcase')}<span>${_escHtml(c.name)}</span><small>${_escHtml(c.business_name || id)}</small></button></li>`);
            });
            res.innerHTML = itens.join('') || `<li class="v2-nada">${buscando ? 'Buscando contas…' : 'Nada com esse nome.'}</li>`;
        };
        q.addEventListener('input', desenhar);
        q.addEventListener('keydown', e => {
            if (e.key === 'Enter') { e.preventDefault(); $('#v2-res a, #v2-res button')?.click(); }
        });
        $('.v2-jan').addEventListener('keydown', e => {
            if (e.key !== 'ArrowDown' && e.key !== 'ArrowUp') return;
            e.preventDefault();
            const l = [q, ...document.querySelectorAll('#v2-res a, #v2-res button')], i = l.indexOf(document.activeElement);
            l[(i + (e.key === 'ArrowDown' ? 1 : -1) + l.length) % l.length].focus();
        });
        document.body.classList.add('v2-parado');
        lerContas(desenhar);
        desenhar();
        q.focus();
    }
    function fechar() {
        cima.innerHTML = '';
        document.body.classList.remove('v2-parado');
        document.documentElement.classList.remove('v2-aberto');
        foco?.focus?.({ preventScroll: true });
        foco = null;
    }
    window.openAccountModal = link => abrirJanela(link, false);
    window.closeAccountModal = fechar;

    window.selectAccount = async (id, el) => {
        if (el) el.disabled = true;
        const cheio = 'act_' + String(id).replace(/\D/g, '');
        try {
            const r = await fetch(`/set_account/${cheio.slice(4)}`, { headers: { 'X-Requested-With': 'XMLHttpRequest' } });
            if (!(await r.json()).success) throw new Error();
        } catch (e) {
            if (el) el.disabled = false;
            window.mostrarToast('❌ Não deu para trocar de conta');
            return;
        }
        const aqui = location.pathname;
        const tela = pedido ? pedido.dataset.pedeConta
            : (aqui.match(/^\/account\/[^/]+\/(turbinada|otimizar|anuncios)/) || [])[1] || (aqui.startsWith('/conta/') ? 'criativos' : '');
        if (tela) location.href = TELAS_DA_CONTA[tela](cheio); else location.reload();
    };

    // ---------- cliques ----------
    const ACOES = {
        busca: () => abrirJanela(null, true), contas: () => abrirJanela(null, false), fechar,
        menu: () => {
            document.documentElement.classList.add('v2-aberto');
            cima.innerHTML = '<button type="button" class="v2-veu" data-v2="fechar" aria-label="Fechar o menu"></button>';
        },
        recolher: () => {
            const fino = document.documentElement.classList.toggle('v2-fino');
            try { localStorage.setItem('v2-menu', fino ? 'fino' : 'largo'); } catch (e) { }
        },
    };
    document.addEventListener('click', e => {
        const a = e.target.closest('[data-v2]');
        if (a) { ACOES[a.dataset.v2]?.(); return; }
        const conta = e.target.closest('#v2-res [data-conta]');
        if (conta) { window.selectAccount(conta.dataset.conta, conta); return; }
        // Sem conta escolhida, o menu pede a conta aqui mesmo em vez de trocar de página
        const link = e.target.closest('[data-pede-conta]');
        if (link && !e.ctrlKey && !e.metaKey && !e.shiftKey) { e.preventDefault(); abrirJanela(link, false); }
    });
    document.addEventListener('keydown', e => {
        if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
            if (document.body.classList.contains('v2-so-wa')) return;      // cliente do WhatsApp não tem outras telas nem contas
            e.preventDefault(); abrirJanela(null, true);
        }
        else if (e.key === 'Escape' && cima.innerHTML) fechar();
    });
})();
