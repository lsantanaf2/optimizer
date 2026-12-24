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
            if (!contas.length || contas.every(c => c.source === 'saved')) { contas = await ler('/api/accounts/saved'); redesenha(); }
            // A do banco guarda o nome antigo; a da Meta manda
            const meta = await ler('/api/accounts/json'), ids = new Set(meta.map(c => String(c.account_id)));
            contas = [...contas.filter(c => !ids.has(String(c.account_id))), ...meta]
                .sort((a, b) => String(a.name || '').localeCompare(b.name || '', 'pt-BR', { numeric: true }));
        } catch (e) { /* fica com o que já tem */ }
        buscando = false;
        naAba('v3-contas', contas);
        redesenha();
    }

    // ---------- sequências ----------
    // Contas de um cliente na ordem em que a pessoa otimiza (/api/sequencias)
    const naAba = (k, v) => { try { if (v === undefined) return JSON.parse(sessionStorage.getItem(k)); sessionStorage.setItem(k, JSON.stringify(v)); } catch (e) { } };
    let sequencias = naAba('v3-sequencias') || [];
    const cont = $('#v2-cont'), contaAtual = cont ? cont.dataset.conta : '';
    const telaAqui = () => (location.pathname.match(/^\/account\/[^/]+\/(turbinada|otimizar|anuncios)/) || [])[1] || (location.pathname.startsWith('/conta/') ? 'criativos' : '');
    const nomeDaConta = id => (contas.find(c => String(c.account_id) === id) || {}).name || id;
    const sequenciaDaqui = () => sequencias.find(s => s.contas.includes(contaAtual));

    function desenharProxima() {
        if (!cont) return;
        cont.querySelector('a')?.remove();
        const s = sequenciaDaqui();
        if (!s || s.contas.length < 2) return;
        const n = s.contas.indexOf(contaAtual), ultima = n === s.contas.length - 1, id = s.contas[ultima ? 0 : n + 1];
        cont.insertAdjacentHTML('beforeend', `<a href="${TELAS_DA_CONTA[telaAqui()]('act_' + id)}" title="Conta ${n + 1} de ${s.contas.length} de ${_escHtml(s.nome)}">${ultima ? 'Voltar para' : 'Próxima:'} <b>${_escHtml(nomeDaConta(id))}</b>${ic(ultima ? 'undo-2' : 'arrow-right', 'p')}</a>`);
    }
    async function lerSequencias() {
        try {
            const r = await fetch('/api/sequencias');
            if (!r.ok) return;
            sequencias = (await r.json()).sequencias;
            naAba('v3-sequencias', sequencias);
        } catch (e) { /* fica com o que já tem */ }
    }

    // Últimas contas abertas neste navegador, da mais nova para a mais velha
    const recentes = () => { try { return JSON.parse(localStorage.getItem('v3-recentes')) || []; } catch (e) { return []; } };
    if (contaAtual) try { localStorage.setItem('v3-recentes', JSON.stringify([contaAtual, ...recentes().filter(c => c !== contaAtual)].slice(0, 8))); } catch (e) { }

    function abrirJanela(link, comTelas) {
        pedido = link && link.dataset ? link : null;
        soContas = !comTelas;
        foco = document.activeElement;
        cima.innerHTML = `<button type="button" class="v2-veu" data-v2="fechar" aria-label="Fechar"></button>
            <div class="v2-jan" role="dialog" aria-modal="true" aria-label="${comTelas ? 'Buscar' : 'Escolher conta'}">
            <input id="v2-q" autocomplete="off" aria-label="Buscar" placeholder="${comTelas ? 'Buscar tela ou conta' : pedido ? 'Escolha a conta para abrir ' + _escHtml(pedido.dataset.nome) : 'Buscar conta por nome ou número'}">
            <ul id="v2-res"></ul></div>`;
        const q = $('#v2-q');
        const linha = (id, ordem) => {
            const c = contas.find(x => String(x.account_id) === id);
            return `<li><button type="button" data-conta="${id}"${id === contaAtual ? ' class="aqui"' : ''}>${ordem ? `<i class="ord" style="font-style:normal">${ordem}</i>` : ic('building-2')}<span>${_escHtml(nomeDaConta(id))}</span><small>${id === contaAtual ? 'Em uso' : _escHtml((c && c.business_name) || id)}</small></button></li>`;
        };
        const desenhar = () => {
            const res = $('#v2-res');
            if (!res) return;
            const termo = normal(q.value).trim(), itens = [];
            if (!soContas) document.querySelectorAll('.v2-menu [data-tela]').forEach(a => {
                if (normal(a.dataset.tela).includes(termo)) itens.push(`<li><a href="${_escHtml(a.getAttribute('href'))}" ${a.dataset.pedeConta ? `data-pede-conta="${a.dataset.pedeConta}" data-nome="${_escHtml(a.dataset.nome)}"` : ''}>${ic(a.dataset.icone)}<span>${_escHtml(a.dataset.tela)}</span></a></li>`);
            });
            if (termo) {
                // O nome do cliente também acha as contas da sequência dele
                sequencias.forEach(s => { if (normal(s.nome).includes(termo)) itens.push(grupo(s), ...s.contas.map((id, i) => linha(id, i + 1))); });
                const ja = new Set(sequencias.filter(s => normal(s.nome).includes(termo)).flatMap(s => s.contas));
                contas.forEach(c => { const id = String(c.account_id); if (!ja.has(id) && (normal(c.name).includes(termo) || id.includes(termo))) itens.push(linha(id)); });
            } else {
                // Sem busca: primeiro o cliente da conta em uso, na ordem dele
                const daqui = sequenciaDaqui(), vistas = new Set(), poe = (id, n) => { if (!vistas.has(id)) { vistas.add(id); itens.push(linha(id, n)); } };
                if (daqui) { itens.push(grupo(daqui)); daqui.contas.forEach((id, i) => poe(id, i + 1)); }
                const outras = recentes().filter(id => !vistas.has(id) && id !== contaAtual).slice(0, 5);
                if (outras.length) { itens.push('<li class="grupo">Usadas por último</li>'); outras.forEach(id => poe(id)); }
                sequencias.filter(s => s !== daqui).forEach(s => { itens.push(grupo(s)); s.contas.forEach((id, i) => itens.push(linha(id, i + 1))); });
                if (!daqui && !outras.length && !sequencias.length) contas.forEach(c => itens.push(linha(String(c.account_id))));
                else if (contas.length) itens.push('<li class="v2-nada">Para ver outra conta, digite o nome ou o número dela.</li>');
                if (soContas) itens.push(`<li><button type="button" data-seq="nova">${ic('plus')}<span>Montar sequência de um cliente</span></button></li>`);
            }
            res.innerHTML = itens.join('') || `<li class="v2-nada">${buscando ? 'Buscando contas…' : 'Nada com esse nome.'}</li>`;
        };
        const grupo = s => `<li class="grupo">${_escHtml(s.nome)}<button type="button" class="txt" data-seq="${sequencias.indexOf(s)}">Editar</button></li>`;
        q.addEventListener('input', desenhar);
        q.addEventListener('keydown', e => {
            if (e.key === 'Enter') { e.preventDefault(); $('#v2-res a, #v2-res li>button:not(.txt)')?.click(); }
        });
        $('.v2-jan').addEventListener('keydown', e => {
            if (e.key !== 'ArrowDown' && e.key !== 'ArrowUp') return;
            e.preventDefault();
            const l = [q, ...document.querySelectorAll('#v2-res a, #v2-res li>button')], i = l.indexOf(document.activeElement);
            l[(i + (e.key === 'ArrowDown' ? 1 : -1) + l.length) % l.length].focus();
        });
        $('.v2-jan').addEventListener('click', e => {
            const b = e.target.closest('[data-seq]');
            if (b) editarSequencia(b.dataset.seq === 'nova' ? -1 : +b.dataset.seq);
        });
        document.body.classList.add('v2-parado');
        lerContas(desenhar);
        lerSequencias().then(desenhar);
        desenhar();
        q.focus();
    }

    // Monta ou muda a sequência de um cliente dentro da mesma janela
    function editarSequencia(indice) {
        const s = sequencias[indice] ? { ...sequencias[indice], contas: [...sequencias[indice].contas] } : { nome: '', contas: contaAtual ? [contaAtual] : [] };
        const jan = $('.v2-jan').cloneNode(false);
        $('.v2-jan').replaceWith(jan);          // solta os ouvintes da busca
        jan.setAttribute('aria-label', 'Sequência de contas');
        jan.innerHTML = `<input id="v2-seq-nome" maxlength="60" autocomplete="off" aria-label="Nome do cliente" placeholder="Nome do cliente" value="${_escHtml(s.nome)}">
            <ul id="v2-seq"></ul><input id="v2-seq-q" autocomplete="off" aria-label="Buscar conta para adicionar" placeholder="Buscar conta para adicionar" style="border-top:1px solid var(--linha)"><ul id="v2-seq-res"></ul>
            <div class="v2-jan-pe">${indice >= 0 ? '<button type="button" class="txt" data-f="apagar">Apagar sequência</button>' : ''}<button type="button" class="salva" data-f="salvar">Salvar sequência</button></div>`;
        const nome = $('#v2-seq-nome'), busca = $('#v2-seq-q');
        const desenhar = () => {
            if (!$('#v2-seq')) return;
            $('#v2-seq').innerHTML = s.contas.map((id, i) => `<li class="linha-seq"><i class="ord" style="font-style:normal">${i + 1}</i><span>${_escHtml(nomeDaConta(id))}</span>
                <button type="button" data-f="sobe" data-i="${i}" aria-label="Subir" title="Subir"${i ? '' : ' disabled'}>${ic('arrow-up', 'p')}</button><button type="button" data-f="desce" data-i="${i}" aria-label="Descer" title="Descer"${i < s.contas.length - 1 ? '' : ' disabled'}>${ic('arrow-down', 'p')}</button><button type="button" data-f="tira" data-i="${i}" aria-label="Tirar" title="Tirar">${ic('x', 'p')}</button></li>`).join('') || '<li class="v2-nada">Adicione as contas na ordem em que você otimiza.</li>';
            const termo = normal(busca.value).trim();
            $('#v2-seq-res').innerHTML = !termo ? '' : contas.filter(c => !s.contas.includes(String(c.account_id)) && (normal(c.name).includes(termo) || String(c.account_id).includes(termo))).slice(0, 8)
                .map(c => `<li><button type="button" data-f="poe" data-i="${String(c.account_id).replace(/\D/g, '')}">${ic('plus')}<span>${_escHtml(c.name)}</span><small>${_escHtml(c.business_name || c.account_id)}</small></button></li>`).join('') || '<li class="v2-nada">Nada com esse nome.</li>';
            jan.querySelector('[data-f="salvar"]').disabled = !nome.value.trim() || !s.contas.length;
        };
        const gravar = async lista => {
            try {
                const r = await fetch('/api/sequencias', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sequencias: lista }) });
                if (!r.ok) throw new Error();
                sequencias = (await r.json()).sequencias;
                naAba('v3-sequencias', sequencias);
                desenharProxima();
                const link = pedido;
                fechar();
                abrirJanela(link, false);
            } catch (e) { window.mostrarToast('❌ Não deu para salvar a sequência'); }
        };
        jan.addEventListener('click', e => {
            const b = e.target.closest('[data-f]');
            if (!b) return;
            const i = +b.dataset.i, f = b.dataset.f, troca = (a, c) => { [s.contas[a], s.contas[c]] = [s.contas[c], s.contas[a]]; };
            if (f === 'sobe') troca(i, i - 1);
            else if (f === 'desce') troca(i, i + 1);
            else if (f === 'tira') s.contas.splice(i, 1);
            else if (f === 'poe') { s.contas.push(b.dataset.i); busca.value = ''; busca.focus(); }
            else {
                s.nome = nome.value.trim();
                const lista = [...sequencias];
                if (f === 'apagar') { if (!confirm(`Apagar a sequência ${s.nome}? As contas continuam na busca.`)) return; lista.splice(indice, 1); }
                else if (indice >= 0) lista[indice] = s; else lista.push(s);
                gravar(lista);
                return;
            }
            desenhar();
        });
        nome.addEventListener('input', desenhar);
        busca.addEventListener('input', desenhar);
        desenhar();
        (s.nome ? busca : nome).focus();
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
        const tela = pedido ? pedido.dataset.pedeConta : telaAqui();
        if (tela) location.href = TELAS_DA_CONTA[tela](cheio); else location.reload();
    };

    // O nome das contas já lidas nesta aba evita mostrar só o número na próxima
    if (cont) {
        contas = naAba('v3-contas') || [];
        desenharProxima();
        lerSequencias().then(() => {
            desenharProxima();
            const s = sequenciaDaqui();
            if (s && !s.contas.every(id => nomeDaConta(id) !== id)) lerContas(desenharProxima);
        });
    }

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
