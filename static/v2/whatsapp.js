/* WhatsApp na versão nova (templates/v2/whatsapp.html). Usa as mesmas APIs de
   static/whatsapp.js; o que muda é o desenho e o caminho de quem usa.
   Todo texto que vem de fora (nome do contato, mensagem, erro da Meta) passa
   por esc() antes de virar HTML. */
(function () {
    'use strict';

    const $ = (s, r) => (r || document).querySelector(s);
    const $$ = (s, r) => Array.from((r || document).querySelectorAll(s));
    const esc = window._escHtml, ic = window.ic;
    const raiz = $('#wa'), cima = $('#wa-cima');
    const CLIENTE = raiz.dataset.cliente === '1';
    const FUSO = 'America/Sao_Paulo';
    const ABAS = ['conversas', 'modelos', 'listas', 'disparos', 'ia', 'conexao', 'conta'];
    const ETAPAS = [['novo', 'Novo'], ['contatado', 'Contatado'], ['call_agendada', 'Call agendada'],
                    ['proposta', 'Proposta'], ['fechado', 'Fechado']];
    const SITUACAO_MODELO = {
        APPROVED: ['Aprovado', 'ok'], PENDING: ['Em análise', 'at'], REJECTED: ['Reprovado', 'mal'],
        PAUSED: ['Pausado pela Meta', 'at'], DISABLED: ['Desativado pela Meta', 'mal'],
        IN_APPEAL: ['Em recurso', 'at'], FLAGGED: ['Em risco de pausa', 'at'],
        LIMIT_EXCEEDED: ['Limite de modelos', 'mal'], ARCHIVED: ['Arquivado', ''],
    };
    const SITUACAO_DISPARO = {
        rascunho: ['Rascunho', ''], enviando: ['Enviando', 'at'], pausada: ['Pausado', 'at'],
        concluida: ['Concluído', 'ok'], cancelada: ['Cancelado', 'mal'],
    };
    const SITUACAO_CONTA = { teste: ['Teste grátis', 'at'], ativa: ['Ativa', 'ok'], bloqueada: ['Bloqueada', 'mal'], cancelada: ['Cancelada', 'mal'] };
    const CATEGORIA = { MARKETING: 'Marketing', UTILITY: 'Utilidade', AUTHENTICATION: 'Autenticação' };
    const NOME_CATEGORIA = { marketing: 'Marketing', utility: 'Utilidade', service: 'Atendimento', authentication: 'Autenticação',
                             referral_conversion: 'Veio de anúncio', 'sem categoria': 'Ainda sem categoria' };
    const MODOS_IA = [
        ['desligado', 'Desligada', 'A IA não participa das conversas deste número.', 'pause'],
        ['rascunho', 'Sugere a resposta', 'A IA escreve e você decide: usa, edita ou descarta. Nada sai sem alguém apertar Enviar.', 'sparkles'],
        ['automatico', 'Responde sozinha', 'A IA responde quem escreve e passa para a equipe na hora certa. Se alguém do time escrever, ela sai da conversa.', 'bot'],
    ];

    const guardado = (k, padrao) => { try { return localStorage.getItem(k) || padrao; } catch (e) { return padrao; } };
    const guardar = (k, v) => { try { localStorage.setItem(k, v); } catch (e) { /* sem armazenamento */ } };

    const E = {
        estado: null, conta: null, aba: null, relogio: null,
        conversas: null, filtro: 'todas', contato: null, assinatura: '', entradas: 0, rascunho: '',
        ficha: guardado('wa-ficha', '1') === '1', fichaMovel: false, fio: null,
        modelos: [], modelosOk: false, visMod: 'lista', filtroMod: 'todos',
        disparos: [], custos: null, visDis: 'lista', passo: 1, disparo: null, publico: null,
        listas: null, listasMax: 20000, visLis: 'lista', lista: null,
        ia: null, iaModelos: null, iaTeste: [], iaOcupada: false, eu: null,
        tokenConferido: null,
    };

    // ── Utilidades ──────────────────────────────────────────────────────────

    async function api(caminho, corpo) {
        const opcoes = { headers: { 'X-Requested-With': 'XMLHttpRequest' } };
        if (corpo instanceof FormData) {                     // arquivo: o navegador monta o cabeçalho
            opcoes.method = 'POST';
            if (E.conta) corpo.append('conta', E.conta);
            opcoes.body = corpo;
        } else if (corpo !== undefined) {
            opcoes.method = 'POST';
            opcoes.headers['Content-Type'] = 'application/json';
            opcoes.body = JSON.stringify(Object.assign({ conta: E.conta }, corpo));
        } else if (E.conta && caminho.indexOf('conta=') < 0 && !/\/api\/wa\/(estado|midia)/.test(caminho)) {
            caminho += (caminho.indexOf('?') < 0 ? '?' : '&') + 'conta=' + encodeURIComponent(E.conta);
        }
        let resp;
        try {
            resp = await fetch(caminho, opcoes);
        } catch (e) {
            throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.');
        }
        let dados = {};
        try { dados = await resp.json(); } catch (e) { /* corpo vazio */ }
        if (resp.status === 401) { location.href = '/auth/login'; throw new Error('Sua sessão terminou. Entre de novo.'); }
        if (!resp.ok) throw new Error(dados.error || ('Erro ' + resp.status));
        return dados;
    }

    function erro(id, e) {
        const el = document.getElementById(id);
        if (el) el.textContent = e ? (e.message || String(e)) : '';
    }
    function erroGeral(e) {
        if (!e) return;
        const caixa = $('#wa-avisos');
        const velho = $('.wa-faixa.erro', caixa);
        if (velho) velho.remove();
        caixa.insertAdjacentHTML('beforeend', '<div class="wa-faixa erro" role="alert">' + ic('circle-alert') + '<span>' + esc(e.message || String(e)) +
            '</span><button type="button" class="b ico leve" data-acao="fechar-erro" aria-label="Fechar aviso">' + ic('x', 'p') + '</button></div>');
    }
    function limparErro() { const v = $('#wa-avisos .wa-faixa.erro'); if (v) v.remove(); }
    function ocupado(botao, sim) {
        if (!botao) return;
        botao.disabled = !!sim;
        botao.classList.toggle('indo', !!sim);
    }
    const avisar = (t) => window.mostrarToast(t);

    const reais = (v) => 'R$ ' + Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const reaisFino = (v) => 'R$ ' + Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 4 });
    const inteiro = (v) => Number(v || 0).toLocaleString('pt-BR');
    const pct = (parte, todo) => todo ? Math.round(100 * parte / todo) + '%' : '—';

    function hora(iso) {
        return iso ? new Date(iso).toLocaleTimeString('pt-BR', { timeZone: FUSO, hour: '2-digit', minute: '2-digit' }) : '';
    }
    function dia(iso) {
        return iso ? new Date(iso).toLocaleDateString('pt-BR', { timeZone: FUSO, day: '2-digit', month: '2-digit', year: 'numeric' }) : '';
    }
    function diaFalado(iso) {
        const d = dia(iso), agora = Date.now();
        if (d === dia(new Date(agora).toISOString())) return 'Hoje';
        if (d === dia(new Date(agora - 86400000).toISOString())) return 'Ontem';
        return d;
    }
    function quando(iso) {
        if (!iso) return '';
        const f = diaFalado(iso);
        return f === 'Hoje' ? hora(iso) : (f === 'Ontem' ? 'Ontem' : f.slice(0, 5));
    }
    function dataHora(iso) { return iso ? dia(iso) + ' ' + hora(iso) : '—'; }

    function telefone(wa) {
        const d = String(wa || '');
        const m = d.match(/^55(\d{2})(\d{4,5})(\d{4})$/);
        return m ? '+55 (' + m[1] + ') ' + m[2] + '-' + m[3] : (d ? '+' + d : '');
    }
    function nomeDe(c) { return c.nome || c.nome_perfil || (c.username ? '@' + c.username : '') || telefone(c.wa_id) || 'Sem nome'; }
    function avatar(c, cls) {
        const nome = c.nome || c.nome_perfil || '';
        const letras = nome.trim().split(/\s+/).filter(Boolean).slice(0, 2).map((p) => p[0]).join('').toUpperCase();
        let soma = 0;
        String(c.wa_id || c.id || nome).split('').forEach((ch) => { soma = (soma + ch.charCodeAt(0)) % 6; });
        return '<span class="wa-av av' + soma + ' ' + (cls || '') + '" aria-hidden="true">' + (letras ? esc(letras) : ic('user', 'p')) + '</span>';
    }
    function janelaResta(c) {
        const h = Math.floor(c.janela_segundos / 3600), m = Math.floor((c.janela_segundos % 3600) / 60);
        return (h ? h + 'h ' : '') + m + 'min';
    }

    function variaveis(texto) {
        const achadas = new Set();
        String(texto || '').replace(/\{\{\s*(\d+)\s*\}\}/g, (_, n) => { achadas.add(Number(n)); return ''; });
        return Array.from(achadas).sort((a, b) => a - b);
    }
    function parte(modelo, tipo) {
        return (modelo.componentes || []).find((c) => String(c.type).toUpperCase() === tipo) || null;
    }
    // Um modelo como ele chega no celular: cabeçalho, texto, rodapé e botões.
    function partesDoModelo(modelo, valores, cabecalho) {
        const h = parte(modelo, 'HEADER'), b = parte(modelo, 'BODY'), f = parte(modelo, 'FOOTER'), bt = parte(modelo, 'BUTTONS');
        return {
            cab: h && h.text ? h.text.replace(/\{\{\s*\d+\s*\}\}/g, cabecalho || '{{1}}') : '',
            corpo: b ? String(b.text || '').replace(/\{\{\s*(\d+)\s*\}\}/g, (m, n) => (valores || [])[n - 1] || m) : '',
            rod: f && f.text ? f.text : '',
            botoes: bt ? (bt.buttons || []).map((x) => x.text) : [],
        };
    }
    const realce = (s) => esc(s).replace(/\{\{\s*\d+\s*\}\}|\{(?:primeiro_nome|nome)\}/g, (m) => '<mark>' + m + '</mark>');
    function bolha(p) {
        return '<div class="wa-bolha">' + (p.cab ? '<b>' + realce(p.cab) + '</b>' : '') +
            '<span>' + (realce(p.corpo) || '<i class="fraco">O texto aparece aqui.</i>') + '</span>' +
            (p.rod ? '<small>' + esc(p.rod) + '</small>' : '') + '<time>' + hora(new Date().toISOString()) + '</time></div>' +
            (p.botoes || []).filter(Boolean).map((t) => '<div class="wa-bolha-bt">' + esc(t) + '</div>').join('');
    }
    const aprovados = () => E.modelos.filter((m) => m.status === 'APPROVED');
    const dono = () => E.estado && E.estado.papel === 'dono';

    function vazio(icone, titulo, texto, botoes) {
        return '<div class="wa-vazio"><span class="wa-vazio-ic">' + ic(icone) + '</span><h2>' + titulo + '</h2><p>' + texto + '</p>' +
            (botoes ? '<div class="linha">' + botoes + '</div>' : '') + '</div>';
    }
    function semNumero(oque) {
        return vazio('plug', 'Nenhum número conectado ainda',
            dono() ? 'Conecte o número da empresa para ' + oque + '.' : 'Peça a quem é dono da conta para conectar o número da empresa.',
            dono() ? '<button type="button" class="b vai" data-acao="ir" data-aba="conexao">' + ic('plug', 'p') + 'Conectar um número</button>' : '');
    }

    // ── Janelas (no lugar de prompt e confirm do navegador) ─────────────────

    let janela = null;
    function abrirJanela(html, larg) {
        fecharJanela();
        const foco = document.activeElement;
        cima.innerHTML = '<div class="cx-veu wa-veu"><div class="cx wa-cx" role="dialog" aria-modal="true" style="--larg:' + (larg || 460) + 'px">' + html + '</div></div>';
        document.body.classList.add('v2-parado');
        const cx = $('.cx', cima);
        janela = { cx: cx, foco: foco, aoFechar: null };
        const alvo = $('[data-foco]', cx) || $('input, textarea, select', cx) || $('button', cx);
        if (alvo) alvo.focus();
        return cx;
    }
    function fecharJanela(valor) {
        if (!janela) return;
        const j = janela;
        janela = null;
        cima.innerHTML = '';
        document.body.classList.remove('v2-parado');
        if (j.foco && j.foco.focus && document.contains(j.foco)) j.foco.focus({ preventScroll: true });
        if (j.aoFechar) j.aoFechar(valor);
    }
    function confirmar(titulo, texto, ok, perigo) {
        return new Promise((resolve) => {
            abrirJanela('<h2>' + esc(titulo) + '</h2><p>' + texto + '</p><div class="pe"><button type="button" class="b leve" data-acao="fechar-janela">Agora não</button>' +
                '<button type="button" class="b ' + (perigo ? 'perigo cheio' : 'vai') + '" data-acao="confirmar-janela" data-foco>' + esc(ok) + '</button></div>');
            janela.aoFechar = (v) => resolve(v === true);
        });
    }
    async function copiar(texto, aviso) {
        try { await navigator.clipboard.writeText(texto); avisar(aviso || 'Copiado.'); }
        catch (e) { avisar('Não deu para copiar. Selecione o texto e copie à mão.'); }
    }

    // ── Seções e estado ─────────────────────────────────────────────────────

    const botaoDaAba = (n) => $('#wa-nav [data-aba="' + n + '"]');

    function abrirAba(nome, semHash) {
        if (ABAS.indexOf(nome) < 0 || botaoDaAba(nome).hidden) nome = 'conversas';
        E.aba = nome;
        $$('#wa-nav [data-aba]').forEach((b) => {
            const on = b.dataset.aba === nome;
            b.classList.toggle('on', on);
            if (on) b.setAttribute('aria-current', 'page'); else b.removeAttribute('aria-current');
        });
        $$('.v2-menu [data-wa-aba]').forEach((a) => {
            const on = a.dataset.waAba === nome;
            a.classList.toggle('on', on);
            if (on) a.setAttribute('aria-current', 'page'); else a.removeAttribute('aria-current');
        });
        $('#aba-carregando').hidden = true;
        ABAS.forEach((a) => { document.getElementById('aba-' + a).hidden = a !== nome; });
        raiz.dataset.aba = nome;
        if (!semHash && location.hash.slice(1) !== nome) history.replaceState(null, '', '#' + nome);
        limparErro();
        const entrar = { conversas: entrarConversas, modelos: entrarModelos, listas: entrarListas, disparos: entrarDisparos,
                         ia: carregarIA, conexao: desenharConexao, conta: carregarConta }[nome];
        Promise.resolve().then(entrar).catch(erroGeral);
    }

    async function carregarEstado() {
        E.estado = await api('/api/wa/estado');
        const ativas = E.estado.contas.filter((c) => c.ativo);
        if (!ativas.some((c) => c.id === E.conta)) {
            const lembrada = guardado('wa-numero', '');
            E.conta = ativas.some((c) => c.id === lembrada) ? lembrada : (ativas.length ? ativas[0].id : null);
        }
        const sel = $('#wa-conta');
        $('#wa-numero').hidden = ativas.length < 2;
        sel.innerHTML = ativas.map((c) => '<option value="' + esc(c.id) + '"' + (c.id === E.conta ? ' selected' : '') + '>' +
            esc(c.nome) + ' · ' + esc(c.numero || '') + '</option>').join('');
        desenharPapelEAvisos();
    }

    // Atendente só conversa e vê modelos; o servidor recusa o resto de qualquer jeito.
    function desenharPapelEAvisos() {
        const est = E.estado, souDono = dono();
        const visivel = { listas: souDono, disparos: souDono, conexao: souDono, ia: souDono && est.conta.ia_liberada };
        Object.keys(visivel).forEach((a) => {
            botaoDaAba(a).hidden = !visivel[a];
            $$('.v2-menu [data-wa-aba="' + a + '"]').forEach((el) => { el.hidden = !visivel[a]; });
        });
        $('#wa-link-clientes').hidden = !est.gere;
        const marca = $('.v2-menu [data-wa-empresa]');
        if (marca) marca.textContent = est.conta.nome;
        let h = '';
        if (est.suporte) {
            h += '<div class="wa-faixa suporte">' + ic('shield-check') + '<span>Você está no painel de <b>' + esc(est.conta.nome) + '</b>, em modo suporte.</span>' +
                '<button type="button" class="b" data-acao="sair-suporte">Voltar para o meu painel</button></div>';
        }
        const acesso = est.conta.acesso;
        if (acesso.aviso) {
            h += '<div class="wa-faixa ' + (acesso.envia ? 'alerta' : 'ruim') + '">' + ic('triangle-alert') + '<span>' + esc(acesso.aviso) + '</span>' +
                (est.conta.link_pagamento && souDono ? '<a class="b" target="_blank" rel="noopener" href="' + esc(est.conta.link_pagamento) + '">Pagar ' + ic('external-link', 'p') + '</a>' : '') + '</div>';
        }
        const erroAtual = $('#wa-avisos .wa-faixa.erro');
        $('#wa-avisos').innerHTML = h;
        if (erroAtual) $('#wa-avisos').appendChild(erroAtual);
    }

    // ── Conversas ───────────────────────────────────────────────────────────

    const FILTROS = [['todas', 'Todas'], ['nao_lidas', 'Não lidas'], ['equipe', 'Com a equipe'], ['ia', 'Sugestão da IA']];
    const passaNoFiltro = (c, f) => f === 'todas' || (f === 'nao_lidas' && c.nao_lidas > 0) ||
        (f === 'equipe' && c.ia_estado === 'humano') || (f === 'ia' && c.ia_rascunho);

    function entrarConversas() {
        if (!E.conta) {
            raiz.classList.add('wa-sem-numero');
            $('#wa-fio-vazio').hidden = false;
            $('#wa-fio-vazio').dataset.html = '';
            $('#wa-fio-vazio').innerHTML = semNumero('receber e responder as conversas aqui');
            return null;
        }
        raiz.classList.remove('wa-sem-numero');
        if (E.conversas === null) $('#wa-itens').innerHTML = '<div class="osso" style="padding:12px"><i></i><i></i><i></i><i></i><i></i></div>';
        if (!E.contato) desenharFioVazio();
        return carregarConversas();
    }

    async function carregarConversas() {
        const dados = await api('/api/wa/conversas?q=' + encodeURIComponent($('#wa-busca').value.trim()));
        E.conversas = dados.conversas;
        const bolinha = $('#wa-nao-lidas');
        bolinha.hidden = !dados.nao_lidas;
        bolinha.textContent = dados.nao_lidas > 99 ? '99+' : dados.nao_lidas;
        $$('.v2-menu [data-wa-nao-lidas]').forEach((el) => { el.hidden = !dados.nao_lidas; el.textContent = bolinha.textContent; });
        document.title = (dados.nao_lidas ? '(' + dados.nao_lidas + ') ' : '') + 'WhatsApp';
        desenharLista();
        if (!E.contato) desenharFioVazio();
    }

    function desenharLista() {
        const lista = E.conversas || [];
        const usaIA = lista.some((c) => c.ia_estado || c.ia_rascunho);
        if (!passaAlgum(E.filtro, lista)) E.filtro = 'todas';
        $('#wa-filtros').innerHTML = FILTROS.filter((f) => usaIA || (f[0] !== 'equipe' && f[0] !== 'ia')).map((f) => {
            const n = f[0] === 'todas' ? 0 : lista.filter((c) => passaNoFiltro(c, f[0])).length;
            return '<button type="button" data-acao="filtrar" data-filtro="' + f[0] + '"' + (E.filtro === f[0] ? ' class="on" aria-pressed="true"' : ' aria-pressed="false"') + '>' +
                f[1] + (n ? '<i>' + n + '</i>' : '') + '</button>';
        }).join('');
        const itens = $('#wa-itens');
        const visiveis = lista.filter((c) => passaNoFiltro(c, E.filtro));
        if (!visiveis.length) {
            itens.dataset.html = '';
            itens.innerHTML = '<p class="wa-nada">' + ($('#wa-busca').value.trim() ? 'Ninguém com esse nome ou número.' :
                (lista.length ? 'Nenhuma conversa neste filtro.' : 'Ainda não há conversas.')) + '</p>';
            return;
        }
        const html = visiveis.map((c) => {
            const ativa = E.contato && E.contato.id === c.id;
            return '<button type="button" class="wa-item' + (ativa ? ' on' : '') + (c.nao_lidas ? ' nova' : '') + '" data-acao="abrir-conversa" data-id="' + esc(c.id) + '"' + (ativa ? ' aria-current="true"' : '') + '>' +
                avatar(c) + '<span class="wa-item-m"><span class="wa-item-l1"><b>' + esc(nomeDe(c)) + '</b><time>' + esc(quando(c.ultima_msg_em)) + '</time></span>' +
                '<span class="wa-item-l2"><span>' + (c.ultima_msg_direcao === 'saida' ? '<em>Você:</em> ' : '') + esc(c.ultima_msg_previa || '') + '</span>' +
                (c.ia_rascunho ? '<i class="wa-selo ia" title="A IA deixou uma sugestão de resposta">' + ic('sparkles', 'p') + '</i>' : '') +
                (c.ia_estado === 'humano' && c.nao_lidas ? '<i class="wa-selo at" title="Aguardando alguém da equipe">' + ic('hand', 'p') + '</i>' : '') +
                (c.nao_lidas ? '<i class="wa-conta-n">' + c.nao_lidas + '</i>' : '') + '</span></span></button>';
        }).join('');
        if (itens.dataset.html !== html) { itens.dataset.html = html; itens.innerHTML = html; }      // o tique não tira o foco da lista
    }
    function passaAlgum(f, lista) { return f === 'todas' || lista.some((c) => passaNoFiltro(c, f)); }

    // Sem conversa aberta: primeiros passos (conta nova) ou um convite a escolher.
    function desenharFioVazio() {
        const caixa = $('#wa-fio-vazio');
        caixa.hidden = false;
        ['wa-fio-topo', 'wa-msgs-caixa', 'wa-comp', 'wa-ficha'].forEach((id) => { document.getElementById(id).hidden = true; });
        $('#aba-conversas').classList.remove('no-fio', 'com-ficha');
        const lista = E.conversas || [];
        const por = (h) => { if (caixa.dataset.html !== h) { caixa.dataset.html = h; caixa.innerHTML = h; } };
        if (lista.length || !dono()) {
            por(vazio('message-circle', lista.length ? 'Escolha uma conversa' : 'Nenhuma conversa ainda',
                lista.length ? 'As mensagens aparecem aqui. Quem escreve para o número entra na lista sozinho.'
                             : 'Quando alguém escrever para o número da empresa, a conversa aparece aqui.',
                '<button type="button" class="b" data-acao="nova-conversa">' + ic('message-plus', 'p') + 'Abrir conversa com um número</button>'));
            return;
        }
        const temModelo = E.modelosOk && E.modelos.length > 0;
        const passo = (feito, titulo, texto, botao) => '<li class="' + (feito ? 'feito' : '') + '"><i>' + (feito ? ic('check', 'p') : '') + '</i><div><b>' + titulo + '</b><p>' + texto + '</p>' + (feito ? '' : botao) + '</div></li>';
        por('<div class="wa-comeco"><h2>Tudo pronto para a primeira conversa</h2>' +
            '<p class="fraco">O número está conectado. Falta pouco para atender por aqui.</p><ol>' +
            passo(true, 'Conectar o número', 'Feito. Quem escrever para ele já aparece nesta tela.', '') +
            passo(temModelo, 'Criar um modelo de mensagem', 'A Meta só deixa você falar primeiro com alguém por um modelo aprovado por ela. Leva alguns minutos.',
                '<button type="button" class="b vai" data-acao="novo-modelo">' + ic('plus', 'p') + 'Criar modelo</button>') +
            passo(false, 'Mandar a primeira mensagem', 'Abra uma conversa com o seu próprio WhatsApp para ver como chega.',
                '<button type="button" class="b" data-acao="nova-conversa">' + ic('message-plus', 'p') + 'Abrir conversa</button>') +
            (CLIENTE ? passo(false, 'Chamar a equipe', 'Cada pessoa entra com o próprio e-mail e senha.',
                '<button type="button" class="b" data-acao="ir" data-aba="conta">' + ic('users', 'p') + 'Convidar alguém</button>') : '') +
            (E.estado.conta.ia_liberada ? passo(false, 'Ligar o atendimento por IA', 'A IA responde ou sugere a resposta com base no que você ensinar.',
                '<button type="button" class="b" data-acao="ir" data-aba="ia">' + ic('sparkles', 'p') + 'Configurar a IA</button>') : '') +
            '</ol></div>');
        if (!E.modelosOk) carregarModelos().then(() => { if (!E.contato && E.aba === 'conversas') desenharFioVazio(); }).catch(() => {});
    }

    function tiques(m) {
        if (m.direcao !== 'saida') return '';
        if (m.status === 'enviando') return ic('clock', 'p');
        if (m.status === 'enviada') return ic('check', 'p');
        if (m.status === 'entregue') return ic('check-check', 'p');
        if (m.status === 'lida') return ic('check-check', 'p lida');
        return '';
    }
    const NOME_TIQUE = { enviando: 'Enviando', enviada: 'Enviada', entregue: 'Entregue', lida: 'Lida', falhou: 'Não chegou' };

    function corpoDaMensagem(m) {
        let html = '';
        if (m.tem_midia) {
            const url = '/api/wa/midia/' + encodeURIComponent(m.id);
            const mime = String(m.midia_mime || '');
            if (m.tipo === 'image' || m.tipo === 'sticker') html += '<a href="' + url + '" target="_blank" rel="noopener"><img src="' + url + '" loading="lazy" alt="Imagem recebida"></a>';
            else if (m.tipo === 'audio') html += '<audio controls preload="none" src="' + url + '"></audio>';
            else if (m.tipo === 'video') html += '<video controls preload="none" src="' + url + '"></video>';
            else html += '<a class="wa-arquivo" href="' + url + '" target="_blank" rel="noopener">' + ic('download', 'p') + 'Baixar arquivo' + (mime ? ' (' + esc(mime.split('/').pop()) + ')' : '') + '</a>';
        }
        return html + (m.corpo ? '<span>' + esc(m.corpo) + '</span>' : '');
    }

    function htmlDasMensagens(lista) {
        let ultimoDia = '', anterior = '';
        return lista.map((m) => {
            let html = '';
            const d = dia(m.criado_em), lado = m.direcao === 'entrada' ? 'entrada' : 'saida';
            if (d !== ultimoDia) { ultimoDia = d; anterior = ''; html += '<div class="wa-dia"><span>' + esc(diaFalado(m.criado_em)) + '</span></div>'; }
            html += '<div class="wa-msg ' + lado + (anterior === lado ? ' segue' : '') + (m.status === 'falhou' ? ' falhou' : '') + '">' + corpoDaMensagem(m) +
                '<div class="wa-msg-pe">' + (m.por_ia ? '<span class="ia" title="Escrita pela IA">' + ic('sparkles', 'p') + 'IA</span>' : '') +
                (m.template_nome ? '<span title="Enviada por modelo">' + ic('file-text', 'p') + esc(m.template_nome) + '</span>' : '') +
                '<time>' + esc(hora(m.criado_em)) + '</time><span title="' + (NOME_TIQUE[m.status] || '') + '">' + tiques(m) + '</span></div>' +
                (m.status === 'falhou' ? '<div class="wa-msg-falha">' + ic('circle-alert', 'p') + 'Não chegou: ' + esc(m.erro_texto || 'a Meta não disse o motivo') + '</div>' : '') + '</div>';
            anterior = lado;
            return html;
        }).join('');
    }

    function chipsDaIA(ia) {
        if (!ia || ia.modo === 'desligado') return '';
        if (ia.estado === 'humano') {
            return '<span class="wa-etq at">' + ic('hand', 'p') + 'Com a equipe</span><button type="button" class="b" data-acao="ia-estado" data-estado="ia">Devolver para a IA</button>';
        }
        return '<span class="wa-etq ia">' + ic('sparkles', 'p') + (ia.modo === 'automatico' ? 'IA atendendo' : 'IA sugerindo') + (ia.pensando ? ' · escrevendo…' : '') + '</span>' +
            (ia.modo === 'automatico' ? '<button type="button" class="b" data-acao="ia-estado" data-estado="humano">Assumir a conversa</button>' : '');
    }

    function desenharFio(dados, silencioso) {
        const c = dados.contato, mesma = E.contato && E.contato.id === c.id;
        E.contato = c;
        E.fio = dados;
        $('#wa-fio-vazio').hidden = true;
        ['wa-fio-topo', 'wa-msgs-caixa', 'wa-comp'].forEach((id) => { document.getElementById(id).hidden = false; });
        $('#aba-conversas').classList.add('no-fio');

        $('#wa-fio-topo').innerHTML =
            '<button type="button" class="b ico leve wa-volta" data-acao="voltar-lista" aria-label="Voltar para a lista de conversas">' + ic('arrow-left') + '</button>' +
            avatar(c) + '<div class="wa-fio-quem"><h2>' + esc(nomeDe(c)) + '</h2><p>' + esc(telefone(c.wa_id)) + ' · ' +
            (c.janela_aberta ? '<span class="est ok">Janela aberta por ' + janelaResta(c) + '</span>' : '<span class="est at">Janela de 24h fechada</span>') + '</p></div>' +
            '<div class="wa-fio-acoes">' + chipsDaIA(dados.ia) +
            '<button type="button" class="b ico leve" data-acao="ficha" title="Sobre a pessoa" aria-label="Mostrar ou esconder os dados da pessoa" aria-pressed="false">' + ic('info') + '</button></div>';

        // Só redesenha as mensagens quando algo mudou: não corta áudio tocando nem pisca imagem.
        const caixa = $('#wa-msgs');
        const assinatura = c.id + '|' + dados.mensagens.map((m) => m.id + ':' + m.status).join(',');
        const entradas = dados.mensagens.filter((m) => m.direcao === 'entrada').length;
        if (assinatura !== E.assinatura) {
            const noFim = caixa.scrollHeight - caixa.scrollTop - caixa.clientHeight < 90;
            caixa.innerHTML = htmlDasMensagens(dados.mensagens) ||
                '<div class="wa-msgs-vazio">' + ic('file-text') + '<p>Nenhuma mensagem ainda.<br>Para falar primeiro, envie um modelo aprovado.</p></div>';
            if (!silencioso || !mesma || noFim) { caixa.scrollTop = caixa.scrollHeight; $('#wa-desce').hidden = true; }
            else if (entradas > E.entradas) $('#wa-desce').hidden = false;
            E.assinatura = assinatura;
        }
        E.entradas = entradas;

        desenharCaixaDaIA(dados.ia);
        $('#wa-fechada').hidden = c.janela_aberta;
        $('#wa-escrever').hidden = !c.janela_aberta;
        $('.wa-atalho').hidden = !c.janela_aberta;
        desenharFicha(dados);
    }

    const telaLarga = () => window.matchMedia('(min-width: 1181px)').matches;

    function desenharFicha(dados) {
        const c = dados.contato, lead = dados.lead, ia = dados.ia, ficha = $('#wa-ficha');
        // Em tela estreita a ficha cobre a conversa: só abre quando a pessoa pede.
        const mostra = telaLarga() ? E.ficha : E.fichaMovel;
        ficha.hidden = !mostra;
        $('#aba-conversas').classList.toggle('com-ficha', mostra);
        $$('[data-acao="ficha"][aria-pressed]').forEach((b) => b.setAttribute('aria-pressed', mostra ? 'true' : 'false'));
        if (!mostra) return;
        const etapa = lead ? (ETAPAS.find((e) => e[0] === lead.etapa) || [0, lead.etapa])[1] : '';
        const resta = c.janela_aberta ? Math.max(2, Math.round(100 * c.janela_segundos / 86400)) : 0;
        let h = '<div class="wa-ficha-topo"><button type="button" class="b ico leve" data-acao="ficha" aria-label="Fechar os dados da pessoa">' + ic('x') + '</button>' +
            avatar(c, 'g') + '<h3>' + esc(nomeDe(c)) + '</h3>' +
            '<button type="button" class="wa-copia" data-acao="copiar" data-texto="' + esc(c.wa_id) + '" title="Copiar o número">' + esc(telefone(c.wa_id)) + ic('copy', 'p') + '</button>' +
            (c.nome && c.nome_perfil && c.nome !== c.nome_perfil ? '<p class="fraco">No WhatsApp: ' + esc(c.nome_perfil) + '</p>' : '') + '</div>';
        h += '<section><h4>Janela de 24h</h4><div class="wa-medidor' + (c.janela_aberta ? '' : ' zerado') + '"><i style="width:' + resta + '%"></i></div><p>' +
            (c.janela_aberta ? 'Aberta por mais <b>' + janelaResta(c) + '</b>. Enquanto isso você escreve à vontade, sem custo de modelo.'
                             : 'Fechada. Só um modelo aprovado reabre a conversa; se a pessoa responder, a janela volta por 24h.') + '</p></section>';
        if (lead) {
            h += '<section><h4>No CRM</h4><p><span class="wa-etq">' + esc(etapa) + '</span>' + (lead.status !== 'ativo' ? ' <span class="fraco">' + esc(lead.status) + '</span>' : '') + '</p>' +
                (CLIENTE ? '' : '<a class="b" href="/crm">Abrir o CRM ' + ic('arrow-right', 'p') + '</a>') + '</section>';
        }
        h += '<section><h4>Promoções</h4><label class="chave"><input type="checkbox" data-troca="optout"' + (c.optout_em ? '' : ' checked') + '>Recebe disparos de promoção</label>' +
            '<p>' + (c.optout_em ? 'Pediu para sair em ' + esc(dia(c.optout_em)) + '. Os disparos pulam esta pessoa.' : 'Desligue se a pessoa pedir para não receber ofertas.') + '</p></section>';
        if (ia && ia.modo !== 'desligado') {
            h += '<section><h4>Atendimento por IA</h4>' +
                (ia.motivo ? '<p><b>' + (ia.estado === 'humano' ? 'Passou para a equipe:' : 'Hora de uma pessoa assumir:') + '</b> ' + esc(ia.motivo) + '</p>' : '') +
                (ia.resumo ? '<p><b>Resumo:</b> ' + esc(ia.resumo) + '</p>' : '') +
                (ia.dados && ia.dados.length ? '<dl class="wa-dados">' + ia.dados.map((d) => '<dt>' + esc(d.campo) + '</dt><dd>' + esc(d.valor) + '</dd>').join('') + '</dl>' : '') +
                (!ia.motivo && !ia.resumo && !(ia.dados && ia.dados.length) ? '<p>A IA ainda não anotou nada desta conversa.</p>' : '') + '</section>';
        }
        if (ficha.dataset.html !== h) { ficha.dataset.html = h; ficha.innerHTML = h; }
    }

    function desenharCaixaDaIA(ia) {
        const caixa = $('#wa-ia-caixa');
        let h = '';
        if (ia && ia.rascunho) {
            h = '<div class="wa-ia-t">' + ic('sparkles', 'p') + '<b>Sugestão da IA</b></div><p>' + esc(ia.rascunho) + '</p>' +
                '<div class="linha"><button type="button" class="b vai" data-acao="ia-usar">Usar e editar</button><button type="button" class="b leve" data-acao="ia-descartar">Descartar</button></div>';
        } else if (ia && ia.motivo && ia.estado !== 'humano') {
            h = '<div class="wa-ia-t">' + ic('hand', 'p') + '<b>A IA acha que é hora de uma pessoa assumir</b></div><p>' + esc(ia.motivo) + '</p>';
        }
        caixa.hidden = !h;
        if (caixa.dataset.html !== h) { caixa.dataset.html = h; caixa.innerHTML = h; }   // o tique não pisca a caixa
        E.rascunho = (ia && ia.rascunho) || '';
    }

    async function abrirConversa(id, silencioso) {
        if (!silencioso) {
            $$('.wa-item').forEach((el) => el.classList.toggle('on', el.dataset.id === id));
            if (!E.contato || E.contato.id !== id) { E.assinatura = ''; E.fichaMovel = false; $('#wa-texto').value = ''; ajustarAltura(); }
        }
        const dados = await api('/api/wa/conversas/' + encodeURIComponent(id));
        if (silencioso && (!E.contato || E.contato.id !== id)) return;      // trocou de conversa no meio
        desenharFio(dados, silencioso);
        if (!silencioso) {
            erro('wa-erro-envio');
            if (window.matchMedia('(min-width: 861px)').matches && dados.contato.janela_aberta) $('#wa-texto').focus();
        }
        if (dados.contato.nao_lidas) {
            api('/api/wa/conversas/' + encodeURIComponent(id) + '/lida', {}).then(carregarConversas).catch(() => {});
        }
    }

    function ajustarAltura() {
        const campo = $('#wa-texto');
        campo.style.height = 'auto';
        campo.style.height = Math.min(campo.scrollHeight, 168) + 'px';
        campo.style.overflowY = campo.scrollHeight > 168 ? 'auto' : 'hidden';
    }

    async function enviarTexto() {
        const campo = $('#wa-texto'), botao = $('#wa-enviar');
        const texto = campo.value.trim();
        if (!texto || !E.contato || botao.disabled) return;
        const id = E.contato.id;
        ocupado(botao, true);
        erro('wa-erro-envio');
        // Mostra na hora; a resposta do servidor troca pela mensagem de verdade.
        const caixa = $('#wa-msgs'), sobra = $('.wa-msgs-vazio', caixa);
        if (sobra) sobra.remove();
        caixa.insertAdjacentHTML('beforeend', '<div class="wa-msg saida indo"><span>' + esc(texto) + '</span><div class="wa-msg-pe"><time>agora</time><span>' + ic('clock', 'p') + '</span></div></div>');
        caixa.scrollTop = caixa.scrollHeight;
        campo.value = '';
        ajustarAltura();
        try {
            await api('/api/wa/conversas/' + encodeURIComponent(id) + '/texto', { texto: texto });
        } catch (e) {
            erro('wa-erro-envio', e);
            if (E.contato && E.contato.id === id && !campo.value) { campo.value = texto; ajustarAltura(); }
        }
        ocupado(botao, false);
        E.assinatura = '';
        if (E.contato && E.contato.id === id) await abrirConversa(id, true).catch(() => {});
        carregarConversas().catch(() => {});
        campo.focus();
    }

    function camposDeVariaveis(modelo, comNome) {
        const corpo = parte(modelo, 'BODY'), cab = parte(modelo, 'HEADER');
        let html = '';
        if (cab && variaveis(cab.text).length) {
            html += '<label class="wa-campo">No cabeçalho, {{1}} vira<input data-var="cabecalho"></label>';
        }
        variaveis(corpo ? corpo.text : '').forEach((n) => {
            html += '<label class="wa-campo">No texto, {{' + n + '}} vira<input data-var="corpo" data-n="' + n + '"' +
                (comNome && n === 1 ? ' value="{primeiro_nome}"' : '') + '></label>';
        });
        return html;
    }
    function lerVariaveis(r) {
        const corpo = $$('[data-var="corpo"]', r).sort((a, b) => a.dataset.n - b.dataset.n).map((i) => i.value.trim());
        const cab = $('[data-var="cabecalho"]', r);
        return { valores_corpo: corpo, valor_cabecalho: cab ? cab.value.trim() : null };
    }

    async function abrirModeloNaConversa() {
        if (!E.contato) return;
        if (!E.modelosOk) await carregarModelos();
        const lista = aprovados();
        if (!lista.length) {
            abrirJanela('<h2>Nenhum modelo aprovado</h2><p>Para falar com quem está fora da janela de 24h, a Meta exige um modelo de mensagem aprovado por ela.</p>' +
                '<div class="pe"><button type="button" class="b leve" data-acao="fechar-janela">Fechar</button>' +
                (dono() ? '<button type="button" class="b vai" data-acao="novo-modelo" data-foco>Criar um modelo</button>' : '') + '</div>');
            return;
        }
        const cx = abrirJanela('<h2>Enviar um modelo para ' + esc(nomeDe(E.contato)) + '</h2><div class="wa-2col"><div>' +
            '<label class="wa-campo">Modelo<select id="pm-modelo">' + lista.map((m) => '<option value="' + esc(m.id) + '">' + esc(m.nome) + ' · ' + esc(CATEGORIA[m.categoria] || m.categoria || '') + '</option>').join('') + '</select></label>' +
            '<div id="pm-vars"></div><p class="wa-dica" id="pm-preco"></p></div>' +
            '<div><p class="wa-rot">Vai chegar assim</p><div class="wa-zap" id="pm-previa"></div></div></div>' +
            '<p class="wa-erro" id="pm-erro" role="alert"></p><div class="pe"><button type="button" class="b leve" data-acao="fechar-janela">Cancelar</button>' +
            '<button type="button" class="b vai" data-acao="enviar-modelo">' + ic('send', 'p') + 'Enviar modelo</button></div>', 760);
        const escolhido = () => lista.find((x) => x.id === $('#pm-modelo', cx).value);
        const atualizar = () => {
            const v = lerVariaveis(cx);
            $('#pm-previa', cx).innerHTML = bolha(partesDoModelo(escolhido(), v.valores_corpo, v.valor_cabecalho));
        };
        const trocar = () => {
            const m = escolhido();
            $('#pm-vars', cx).innerHTML = camposDeVariaveis(m, false);
            const primeiro = $('[data-var="corpo"][data-n="1"]', cx);
            if (primeiro) primeiro.value = (E.contato.nome || E.contato.nome_perfil || '').split(' ')[0];
            const p = E.estado.precos[m.categoria === 'MARKETING' ? 'marketing' : 'utility'];
            $('#pm-preco', cx).textContent = p ? 'A Meta cobra cerca de ' + reaisFino(p) + ' se for entregue.' : '';
            atualizar();
        };
        $('#pm-modelo', cx).addEventListener('change', trocar);
        cx.addEventListener('input', atualizar);
        trocar();
    }

    async function enviarModelo(botao) {
        const cx = janela && janela.cx;
        if (!cx || !E.contato) return;
        ocupado(botao, true);
        erro('pm-erro');
        try {
            await api('/api/wa/conversas/' + encodeURIComponent(E.contato.id) + '/modelo',
                Object.assign({ template_id: $('#pm-modelo', cx).value }, lerVariaveis(cx)));
            fecharJanela();
            avisar('Modelo enviado.');
            E.assinatura = '';
            await abrirConversa(E.contato.id, true).catch(() => {});
            carregarConversas().catch(() => {});
        } catch (e) {
            erro('pm-erro', e);
            ocupado(botao, false);
        }
    }

    function novaConversa() {
        if (!E.conta) { abrirAba(dono() ? 'conexao' : 'conversas'); return; }
        abrirJanela('<h2>Abrir conversa com um número</h2><form id="nc-form"><label class="wa-campo">WhatsApp da pessoa, com DDD' +
            '<input id="nc-numero" inputmode="tel" autocomplete="off" placeholder="(13) 97413-5602" required></label>' +
            '<p class="wa-dica">A conversa abre aqui. Se a pessoa nunca escreveu para o número, a primeira mensagem precisa ser um modelo aprovado.</p>' +
            '<p class="wa-erro" id="nc-erro" role="alert"></p><div class="pe"><button type="button" class="b leve" data-acao="fechar-janela">Cancelar</button>' +
            '<button type="submit" class="b vai">Abrir conversa</button></div></form>');
        $('#nc-form').addEventListener('submit', async (ev) => {
            ev.preventDefault();
            const botao = $('button[type="submit"]', ev.target);
            ocupado(botao, true);
            erro('nc-erro');
            try {
                const dados = await api('/api/wa/conversas/nova', { telefone: $('#nc-numero').value });
                fecharJanela();
                if (E.aba !== 'conversas') abrirAba('conversas');
                await abrirConversa(dados.contato.id);
                carregarConversas().catch(() => {});
            } catch (e) {
                erro('nc-erro', e);
                ocupado(botao, false);
            }
        });
    }

    // ── Modelos ─────────────────────────────────────────────────────────────

    async function carregarModelos() {
        E.modelos = (await api('/api/wa/modelos')).modelos;
        E.modelosOk = true;
    }

    async function entrarModelos() {
        if (!E.conta) { $('#mod').innerHTML = semNumero('criar os modelos de mensagem'); return; }
        if (E.visMod === 'novo' && $('#m-form')) return;                    // não apaga o que a pessoa estava escrevendo
        E.visMod = 'lista';
        if (!E.modelosOk) $('#mod').innerHTML = '<div class="osso"><i></i><i></i><i></i></div>';
        await carregarModelos();
        desenharModelos();
    }

    const GRUPO_MODELO = { todos: () => true, aprovados: (m) => m.status === 'APPROVED', analise: (m) => m.status === 'PENDING' || m.status === 'IN_APPEAL',
                           problema: (m) => ['REJECTED', 'PAUSED', 'DISABLED', 'FLAGGED', 'LIMIT_EXCEEDED'].indexOf(m.status) >= 0 };

    function desenharModelos() {
        const todos = E.modelos, souDono = dono();
        let h = '<div class="topo"><h2>Modelos de mensagem</h2><div class="acoes">' +
            '<button type="button" class="b" data-acao="sincronizar-modelos">' + ic('refresh-cw', 'p') + 'Atualizar da Meta</button>' +
            (souDono ? '<button type="button" class="b vai" data-acao="novo-modelo">' + ic('plus', 'p') + 'Novo modelo</button>' : '') + '</div>' +
            '<p>Mensagem pronta que a Meta aprova antes, em geral em minutos. É o único jeito de falar primeiro com alguém ou de retomar depois de 24h sem resposta.</p></div>';
        if (!todos.length) {
            $('#mod').innerHTML = h + vazio('file-text', 'Nenhum modelo ainda', souDono ? 'Crie o primeiro: um convite, um lembrete ou uma oferta. Você vê como fica no celular enquanto escreve.'
                : 'Quando o dono da conta criar modelos, eles aparecem aqui para usar nas conversas.',
                souDono ? '<button type="button" class="b vai" data-acao="novo-modelo">' + ic('plus', 'p') + 'Criar o primeiro modelo</button>' : '');
            return;
        }
        const nomes = [['todos', 'Todos'], ['aprovados', 'Aprovados'], ['analise', 'Em análise'], ['problema', 'Com problema']];
        h += '<div class="filtros"><div class="seg">' + nomes.map((n) => {
            const q = todos.filter(GRUPO_MODELO[n[0]]).length;
            return (n[0] === 'todos' || q) ? '<button type="button" data-acao="filtrar-modelos" data-filtro="' + n[0] + '"' + (E.filtroMod === n[0] ? ' class="on"' : '') + '>' + n[1] + ' <small>' + q + '</small></button>' : '';
        }).join('') + '</div></div>';
        const lista = todos.filter(GRUPO_MODELO[E.filtroMod] || GRUPO_MODELO.todos);
        h += '<div class="wa-grade">' + lista.map((m) => {
            const s = SITUACAO_MODELO[m.status] || [m.status, ''];
            return '<article class="wa-cartao"><div class="wa-zap">' + bolha(partesDoModelo(m)) + '</div><div class="wa-cartao-pe"><b>' + esc(m.nome) + '</b>' +
                '<div class="linha"><span class="est ' + s[1] + '">' + esc(s[0]) + '</span><span class="fraco">' + esc(CATEGORIA[m.categoria] || m.categoria || '—') + ' · ' + esc(m.idioma || '') + '</span></div>' +
                (m.motivo ? '<p class="wa-motivo">' + ic('circle-alert', 'p') + esc(m.motivo) + '</p>' : '') +
                (m.status === 'APPROVED' && souDono ? '<button type="button" class="b" data-acao="disparar-modelo" data-id="' + esc(m.id) + '">' + ic('megaphone', 'p') + 'Usar num disparo</button>' : '') +
                '</div></article>';
        }).join('') + '</div>';
        $('#mod').innerHTML = h;
    }

    function novoModelo() {
        fecharJanela();
        if (!E.conta) { abrirAba('conexao'); return; }
        E.visMod = 'novo';
        if (E.aba !== 'modelos') { E.aba = null; abrirAba('modelos'); }
        const p = E.estado.precos;
        $('#mod').innerHTML = '<div class="topo"><button type="button" class="b leve" data-acao="voltar-modelos">' + ic('arrow-left', 'p') + 'Modelos</button><h2>Novo modelo</h2></div>' +
            '<div class="wa-editor"><form class="wa-painel" id="m-form" autocomplete="off">' +
            '<label class="wa-campo">Nome, só para você achar depois<input id="m-nome" placeholder="promo_dezembro" maxlength="60" required><small>Letras minúsculas, números e _ (a Meta não aceita espaço nem acento).</small></label>' +
            '<fieldset class="wa-campo"><legend>Para que serve</legend><div class="wa-escolhas">' +
            '<label class="wa-escolha"><input type="radio" name="m-categoria" value="MARKETING" checked><span><b>Marketing</b><small>Oferta, novidade, reativação. ' + reaisFino(p.marketing) + ' por entregue.</small></span></label>' +
            '<label class="wa-escolha"><input type="radio" name="m-categoria" value="UTILITY"><span><b>Utilidade</b><small>Aviso sobre algo que a pessoa já fez: pedido, agendamento. ' + reaisFino(p.utility) + ' por entregue.</small></span></label>' +
            '</div><small>A Meta pode trocar a categoria: promoção cadastrada como utilidade vira marketing.</small></fieldset>' +
            '<label class="wa-campo"><span class="entre">Cabeçalho, em destaque <em>opcional</em></span><input id="m-cabecalho" maxlength="60"><small class="wa-conta-c" data-de="m-cabecalho"></small></label>' +
            '<div class="wa-campo"><label for="m-corpo">Texto da mensagem</label>' +
            '<textarea id="m-corpo" rows="6" maxlength="1024" required placeholder="Oi {{1}}, a condição de dezembro vale até sexta. Quer que eu te mande os detalhes?"></textarea>' +
            '<div class="entre"><button type="button" class="b leve" data-acao="inserir-variavel">' + ic('plus', 'p') + 'Dado de cada pessoa</button><small class="wa-conta-c" data-de="m-corpo"></small></div>' +
            '<small>Onde entra um dado de cada pessoa (nome, data, valor) fica {{1}}, {{2}}… Você preenche na hora de enviar.</small></div>' +
            '<div id="m-exemplos"></div>' +
            '<label class="wa-campo"><span class="entre">Rodapé, em letra pequena <em>opcional</em></span><input id="m-rodape" maxlength="60" placeholder="Responda SAIR para não receber"><small class="wa-conta-c" data-de="m-rodape"></small></label>' +
            '<div class="wa-campo"><span class="entre">Botões <em>opcional, até 3</em></span><div id="m-botoes"></div>' +
            '<button type="button" class="b leve" data-acao="mais-botao">' + ic('plus', 'p') + 'Adicionar botão</button></div>' +
            '<p class="wa-erro" id="m-erro" role="alert"></p>' +
            '<div class="pe"><button type="button" class="b leve" data-acao="voltar-modelos">Cancelar</button><button type="submit" class="b vai">Enviar para análise da Meta</button></div></form>' +
            '<aside class="wa-lado"><p class="wa-rot">Como a pessoa vai ver</p><div class="wa-zap alto" id="m-previa"></div><ul class="wa-alertas" id="m-alertas"></ul></aside></div>';
        previaDoNovoModelo();
        $('#m-nome').focus();
    }

    function botoesDoFormulario() {
        return $$('#m-botoes .wa-bt').map((l) => {
            const texto = $('[data-bt="texto"]', l).value.trim(), url = $('[data-bt="url"]', l).value.trim();
            return texto ? (url ? { tipo: 'link', texto: texto, url: url } : { tipo: 'resposta', texto: texto }) : null;
        }).filter(Boolean);
    }

    function previaDoNovoModelo() {
        if (!$('#m-form')) return;
        const nome = $('#m-nome');
        const limpo = nome.value.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9_]+/g, '_');
        if (limpo !== nome.value) nome.value = limpo;
        const corpo = $('#m-corpo').value, nums = variaveis(corpo), caixa = $('#m-exemplos');
        const antigos = {};
        $$('input', caixa).forEach((i) => { antigos[i.dataset.n] = i.value; });
        if (nums.join() !== $$('input', caixa).map((i) => i.dataset.n).join()) {
            caixa.innerHTML = nums.length ? '<div class="wa-campo"><span class="entre">Um exemplo de cada dado <em>a Meta exige para aprovar</em></span><div class="wa-exemplos">' +
                nums.map((n) => '<label>{{' + n + '}}<input data-n="' + n + '" value="' + esc(antigos[n] || '') + '" placeholder="' + (n === 1 ? 'Maria' : 'exemplo') + '"></label>').join('') + '</div></div>' : '';
        }
        const exemplos = $$('input', caixa).map((i) => i.value.trim());
        $('#m-previa').innerHTML = bolha({
            cab: $('#m-cabecalho').value.trim(),
            corpo: corpo.replace(/\{\{\s*(\d+)\s*\}\}/g, (m, n) => exemplos[nums.indexOf(Number(n))] || m),
            rod: $('#m-rodape').value.trim(), botoes: botoesDoFormulario().map((b) => b.texto),
        });
        $$('.wa-conta-c').forEach((el) => { const c = document.getElementById(el.dataset.de); el.textContent = c.value.length + ' de ' + c.maxLength; });
        $('[data-acao="mais-botao"]').hidden = $$('#m-botoes .wa-bt').length >= 3;
        // O que mais reprova modelo na Meta, avisado antes de mandar.
        const alertas = [], t = corpo.trim();
        if (/^\{\{\s*\d+\s*\}\}/.test(t) || /\{\{\s*\d+\s*\}\}$/.test(t)) alertas.push('O texto não pode começar nem terminar com um dado variável. Ponha uma palavra antes e depois.');
        if (/\}\}\s*\{\{/.test(t)) alertas.push('Dois dados variáveis grudados costumam ser reprovados. Separe com texto.');
        if (nums.some((n, i) => n !== i + 1)) alertas.push('Os dados precisam estar em sequência: {{1}}, {{2}}, {{3}}.');
        if (nums.length && t.replace(/\{\{\s*\d+\s*\}\}/g, '').trim().split(/\s+/).length < nums.length * 3) alertas.push('Pouco texto para tantos dados variáveis: a Meta pede mais palavras fixas.');
        if ($('input[name="m-categoria"]:checked').value === 'MARKETING' && !/sair|parar|cancelar/i.test($('#m-rodape').value + ' ' + botoesDoFormulario().map((b) => b.texto).join(' '))) {
            alertas.push('Em oferta, dê um jeito fácil de sair: um botão "Parar promoções" ou o rodapé "Responda SAIR".');
        }
        $('#m-alertas').innerHTML = alertas.map((a) => '<li>' + ic('triangle-alert', 'p') + '<span>' + a + '</span></li>').join('');
    }

    async function criarModelo(ev) {
        ev.preventDefault();
        const botao = $('button[type="submit"]', ev.target), categoria = $('input[name="m-categoria"]:checked').value;
        ocupado(botao, true);
        erro('m-erro');
        try {
            const r = await api('/api/wa/modelos', {
                nome: $('#m-nome').value.trim(), categoria: categoria, corpo: $('#m-corpo').value,
                exemplos_corpo: $$('#m-exemplos input').map((i) => i.value.trim()),
                cabecalho: $('#m-cabecalho').value, rodape: $('#m-rodape').value, botoes: botoesDoFormulario(),
            });
            E.modelos = r.modelos;
            E.modelosOk = true;
            E.visMod = 'lista';
            E.filtroMod = 'todos';
            desenharModelos();
            avisar('Modelo enviado para análise da Meta' + (r.categoria && r.categoria !== categoria ? '. Ela classificou como ' + (CATEGORIA[r.categoria] || r.categoria) : '') + '.');
        } catch (e) {
            erro('m-erro', e);
            ocupado(botao, false);
        }
    }

    // ── Listas ──────────────────────────────────────────────────────────────

    async function carregarListas() {
        const r = await api('/api/wa/listas');
        E.listas = r.listas;
        E.listasMax = r.max || E.listasMax;
    }

    async function entrarListas() {
        if (E.visLis === 'detalhe' && E.lista && $('#lis').children.length) return;
        E.visLis = 'lista';
        if (E.listas === null) $('#lis').innerHTML = '<div class="osso"><i></i><i></i><i></i></div>';
        await carregarListas();
        desenharListas();
    }

    function desenharListas() {
        const botao = '<button type="button" class="b vai" data-acao="subir-lista">' + ic('upload', 'p') + 'Subir lista</button>';
        let h = '<div class="topo"><h2>Listas</h2><div class="acoes">' + botao + '</div>' +
            '<p>A planilha das pessoas para quem você vai disparar. Suba uma vez, veja quem entra e quem fica de fora, e use em quantos disparos quiser. Números do Brasil e de outros países vão na mesma lista.</p></div>';
        if (!E.listas.length) {
            $('#lis').innerHTML = h + vazio('users', 'Nenhuma lista ainda', 'Suba um arquivo do Excel (.xlsx) ou .csv com uma coluna de telefone e, se tiver, uma de nome. A conferência sai na hora e nada é enviado.', botao);
            return;
        }
        h += '<div class="rola"><table><thead><tr><th>Lista</th><th class="n">Entram</th><th class="n">Do Brasil</th><th class="n">De fora</th><th class="n">Ficaram de fora</th><th></th></tr></thead><tbody>' +
            E.listas.map((l) => {
                const foraDaLista = l.invalidos + l.repetidos + l.sairam;
                return '<tr class="ir" data-acao="abrir-lista" data-id="' + esc(l.id) + '" tabindex="0"><td><b>' + esc(l.nome) + '</b><small>' + esc(dataHora(l.criado_em)) + (l.arquivo ? ' · ' + esc(l.arquivo) : '') + '</small></td>' +
                    '<td class="n"><b>' + inteiro(l.aptos) + '</b></td><td class="n">' + inteiro(l.brasil) + '</td><td class="n">' + inteiro(l.fora) + '</td>' +
                    '<td class="n">' + (foraDaLista ? '<span class="est at">' + inteiro(foraDaLista) + '</span>' : '0') + '</td>' +
                    '<td class="n"><button type="button" class="b" data-acao="disparar-lista" data-id="' + esc(l.id) + '">' + ic('megaphone', 'p') + 'Disparar</button></td></tr>';
            }).join('') + '</tbody></table></div>';
        $('#lis').innerHTML = h;
    }

    function desenharUmaLista(l) {
        E.lista = l;
        E.visLis = 'detalhe';
        const num = (v, rotulo, cls, extra) => '<div class="wa-num ' + (cls || '') + '"><b>' + inteiro(v) + '</b><span>' + rotulo + '</span>' + (extra ? '<small>' + extra + '</small>' : '') + '</div>';
        const maior = Math.max.apply(null, l.paises.map((p) => p.n).concat([1]));
        const notas = [];
        if (l.corrigidos) notas.push(inteiro(l.corrigidos) + ' número(s) estavam num formato antigo (celular sem o 9, por exemplo) e foram corrigidos sozinhos.');
        if (l.sem_nome) notas.push(inteiro(l.sem_nome) + ' pessoa(s) sem nome. Se o modelo usa o nome, defina no disparo o que usar no lugar; sem isso elas são puladas.');
        if (l.fora) notas.push('Para quem é de fora do Brasil a Meta cobra o preço do país da pessoa, que pode ser maior que o daqui.');
        if (l.sairam) notas.push(inteiro(l.sairam) + ' pediram para não receber promoções neste número: ficam fora de disparo de marketing, mas recebem aviso de utilidade.');
        $('#lis').innerHTML = '<div class="topo"><button type="button" class="b leve" data-acao="voltar-listas">' + ic('arrow-left', 'p') + 'Listas</button><h2>' + esc(l.nome) + '</h2>' +
            '<div class="acoes"><button type="button" class="b perigo" data-acao="apagar-lista">' + ic('trash-2', 'p') + 'Apagar</button>' +
            '<button type="button" class="b vai" data-acao="disparar-lista" data-id="' + esc(l.id) + '">' + ic('megaphone', 'p') + 'Usar num disparo</button></div>' +
            '<p>' + inteiro(l.linhas) + ' linha(s) lida(s)' + (l.arquivo ? ' de ' + esc(l.arquivo) : '') + ' em ' + esc(dataHora(l.criado_em)) + '.</p></div>' +
            '<div class="wa-nums">' + num(l.aptos, 'entram no disparo', 'bom', pct(l.aptos, l.linhas) + ' da lista') + num(l.brasil, 'do Brasil') +
            num(l.fora, 'de fora do Brasil', '', l.fora ? l.paises.filter((p) => p.pais !== 'BR').length + ' país(es)' : '') +
            num(l.invalidos, 'telefones inválidos', l.invalidos ? 'ruim' : '') + num(l.repetidos, 'repetidos') + num(l.sairam, 'pediram para sair', l.sairam ? 'alerta' : '') + '</div>' +
            '<div class="wa-editor"><div><section class="wa-painel"><h3>Quem ficou de fora por telefone inválido</h3>' +
            (l.invalidos ? '<div class="rola"><table><thead><tr><th class="n">Linha</th><th>O que veio</th><th>Nome</th><th>Por quê</th></tr></thead><tbody>' +
                l.invalidos_amostra.map((i) => '<tr><td class="n">' + inteiro(i.linha) + '</td><td>' + (esc(i.telefone) || '<span class="fraco">vazio</span>') + '</td><td>' + esc(i.nome) + '</td><td>' + esc(i.motivo) + '</td></tr>').join('') +
                '</tbody></table></div>' + (l.invalidos > l.invalidos_amostra.length ? '<p class="wa-dica">Mostrando ' + l.invalidos_amostra.length + ' de ' + inteiro(l.invalidos) + '.</p>' : '') +
                '<p class="wa-dica">Corrija na planilha e suba de novo como outra lista, se quiser incluir essas pessoas.</p>'
                : '<p class="wa-saude ok">' + ic('check', 'p') + 'Todos os telefones da lista são válidos.</p>') + '</section>' +
            (notas.length ? '<section class="wa-painel"><h3>Bom saber</h3><ul class="wa-lembretes">' + notas.map((n) => '<li>' + ic('info', 'p') + '<span>' + n + '</span></li>').join('') + '</ul></section>' : '') + '</div>' +
            '<aside><section class="wa-painel"><h3>De onde são</h3><ul class="wa-paises">' + l.paises.map((p) =>
                '<li><div class="entre"><span>' + esc(p.nome) + '</span><b>' + inteiro(p.n) + '</b></div><div class="wa-medidor fino"><i style="width:' + Math.max(2, Math.round(100 * p.n / maior)) + '%"></i></div></li>').join('') + '</ul></section>' +
            '<section class="wa-painel"><h3>Como ficou</h3><ul class="wa-pessoas">' + l.amostra.map((p) =>
                '<li>' + avatar({ nome: p.nome, wa_id: p.wa_id }) + '<div><b>' + esc(p.nome || 'Sem nome') + '</b><small>' + esc(telefone(p.wa_id)) + (p.pais && p.pais !== 'BR' ? ' · ' + esc(p.pais) : '') + '</small></div></li>').join('') +
                '</ul>' + (l.validos > l.amostra.length ? '<p class="wa-dica">E mais ' + inteiro(l.validos - l.amostra.length) + '.</p>' : '') + '</section></aside></div>';
        $('#aba-listas').scrollTop = 0;
    }

    function abrirSubida() {
        let arquivo = null;
        const cx = abrirJanela('<h2>Subir lista</h2><form id="ls-form" autocomplete="off">' +
            '<div class="wa-solta" id="ls-solta">' + ic('upload') + '<p><b>Arraste a planilha para cá</b> ou <label class="wa-elo">escolha o arquivo<input type="file" id="ls-arquivo" accept=".xlsx,.csv,.txt" hidden></label></p>' +
            '<small id="ls-qual">Excel (.xlsx), .csv ou .txt, até 5 MB</small></div>' +
            '<details class="wa-passo"><summary>' + ic('file-text', 'p') + 'Ou cole os telefones aqui' + ic('chevron-down', 'p') + '</summary>' +
            '<textarea id="ls-texto" rows="6" placeholder="13974135602;Maria Silva&#10;11988887777&#10;+351 912 345 678;Ana"></textarea></details>' +
            '<label class="wa-campo" style="margin-top:14px"><span class="entre">Nome da lista <em>opcional</em></span><input id="ls-nome" maxlength="80" placeholder="Clientes de dezembro"></label>' +
            '<ul class="wa-lembretes"><li>' + ic('check', 'p') + '<span>Basta uma coluna com o telefone (com DDD). Se houver uma coluna de nome, ela é aproveitada. A ordem das colunas não importa.</span></li>' +
            '<li>' + ic('check', 'p') + '<span>Número de fora do Brasil vai na mesma lista, com o DDI na frente: <code>+351 912 345 678</code>. Sem o +, o sistema tenta primeiro como número do Brasil.</span></li>' +
            '<li>' + ic('check', 'p') + '<span>Subir não envia nada. Você vê quantos entram e quantos ficam de fora, com o motivo.</span></li></ul>' +
            '<p class="wa-erro" id="ls-erro" role="alert"></p><div class="pe"><button type="button" class="b leve" data-acao="fechar-janela">Cancelar</button>' +
            '<button type="submit" class="b vai">Conferir e salvar</button></div></form>', 580);
        const solta = $('#ls-solta', cx);
        const escolher = (f) => {
            if (!f) return;
            arquivo = f;
            $('#ls-qual', cx).innerHTML = '<b>' + esc(f.name) + '</b> · ' + (f.size > 1048576 ? (f.size / 1048576).toFixed(1).replace('.', ',') + ' MB' : Math.max(1, Math.round(f.size / 1024)) + ' KB');
            solta.classList.add('tem');
            if (!$('#ls-nome', cx).value) $('#ls-nome', cx).value = f.name.replace(/\.[A-Za-z0-9]+$/, '').slice(0, 80);
            erro('ls-erro');
        };
        $('#ls-arquivo', cx).addEventListener('change', (ev) => escolher(ev.target.files[0]));
        ['dragenter', 'dragover'].forEach((t) => solta.addEventListener(t, (ev) => { ev.preventDefault(); solta.classList.add('sobre'); }));
        ['dragleave', 'drop'].forEach((t) => solta.addEventListener(t, (ev) => { ev.preventDefault(); solta.classList.remove('sobre'); }));
        solta.addEventListener('drop', (ev) => escolher(ev.dataTransfer.files[0]));
        $('#ls-form', cx).addEventListener('submit', async (ev) => {
            ev.preventDefault();
            const botao = $('button[type="submit"]', cx), texto = $('#ls-texto', cx).value.trim(), nome = $('#ls-nome', cx).value.trim();
            if (!arquivo && !texto) { erro('ls-erro', new Error('Escolha um arquivo ou cole os telefones.')); return; }
            if (arquivo && arquivo.size > 5 * 1048576) { erro('ls-erro', new Error('Arquivo grande demais (máximo de 5 MB). Divida em dois.')); return; }
            ocupado(botao, true);
            erro('ls-erro');
            try {
                let corpo = { nome: nome, texto: texto };
                if (arquivo) { corpo = new FormData(); corpo.append('arquivo', arquivo); corpo.append('nome', nome); }
                const r = await api('/api/wa/listas', corpo);
                E.listas = r.listas;
                fecharJanela();
                const l = r.lista;
                avisar('Lista conferida: ' + inteiro(l.aptos) + ' entram' + (l.invalidos + l.repetidos ? ', ' + inteiro(l.invalidos + l.repetidos) + ' ficaram de fora' : '') + '.');
                if (E.aba === 'disparos' && $('#d-salva-escolha')) { escolhaDeLista(l.id); contarPublico(); }      // subiu de dentro do disparo
                else { if (E.aba !== 'listas') { E.visLis = 'detalhe'; E.lista = l; abrirAba('listas'); } desenharUmaLista(l); }
            } catch (e) {
                erro('ls-erro', e);
                ocupado(botao, false);
            }
        });
    }

    // ── Disparos ────────────────────────────────────────────────────────────

    async function entrarDisparos() {
        if (!E.conta) { $('#dis').innerHTML = semNumero('fazer disparos'); return; }
        if (E.visDis === 'novo' && $('#dis').children.length) return;       // não apaga o que a pessoa estava montando
        if (E.visDis === 'detalhe' && E.disparo) { desenharDisparo(await api('/api/wa/disparos/' + encodeURIComponent(E.disparo.id))); return; }
        E.visDis = 'lista';
        if (!E.custos) $('#dis').innerHTML = '<div class="osso"><i></i><i></i><i></i></div>';
        await carregarDisparos();
        desenharListaDisparos();
    }

    async function carregarDisparos() {
        if (!E.modelosOk) await carregarModelos();
        const r = await api('/api/wa/disparos');
        E.disparos = r.disparos;
        E.custos = r.custos;
    }

    function desenharListaDisparos() {
        const lista = E.disparos, c = E.custos;
        let h = '<div class="topo"><h2>Disparos</h2><div class="acoes"><button type="button" class="b vai" data-acao="novo-disparo">' + ic('plus', 'p') + 'Novo disparo</button></div>' +
            '<p>Um modelo aprovado para muita gente de uma vez. Nada sai sem você ver a prévia, o custo e um teste no seu WhatsApp.</p></div>';
        if (!lista.length) {
            $('#dis').innerHTML = h + vazio('megaphone', 'Nenhum disparo ainda', 'Escolha um modelo aprovado, diga para quem vai e confira antes de liberar.',
                '<button type="button" class="b vai" data-acao="novo-disparo">' + ic('plus', 'p') + 'Montar o primeiro disparo</button>');
            return;
        }
        h += '<div class="wa-duas"><div class="rola"><table><thead><tr><th>Disparo</th><th>Modelo</th><th>Situação</th><th>Enviados</th></tr></thead><tbody>' +
            lista.map((d) => {
                const s = SITUACAO_DISPARO[d.status] || [d.status, ''];
                const feito = d.total ? Math.round(100 * d.enviados / d.total) : 0;
                return '<tr class="ir" data-acao="abrir-disparo" data-id="' + esc(d.id) + '" tabindex="0"><td><b>' + esc(d.nome) + '</b><small>' + esc(dataHora(d.criado_em)) + '</small></td>' +
                    '<td>' + esc(d.template_nome) + '</td><td><span class="est ' + s[1] + '">' + esc(s[0]) + '</span></td>' +
                    '<td><div class="bar"><div class="trilho"><i style="width:' + feito + '%"></i></div><span>' + inteiro(d.enviados) + ' de ' + inteiro(d.total) + '</span></div></td></tr>';
            }).join('') + '</tbody></table></div><aside class="wa-painel"><h3>Custo dos últimos 30 dias</h3>';
        if (!c.categorias.length) {
            h += '<p class="wa-dica">Nada enviado ainda.</p>';
        } else {
            h += '<p class="wa-grande">' + reais(c.custo_meta) + '<small>cobrado pela Meta' + (c.margem_pct ? ' · ' + reais(c.com_margem) + ' com a margem de ' + esc(c.margem_pct) + '%' : '') + '</small></p>' +
                '<table><thead><tr><th>Tipo</th><th class="n">Entregues</th><th class="n">Cobradas</th><th class="n">Custo</th></tr></thead><tbody>' +
                c.categorias.map((l) => '<tr><td>' + esc(CATEGORIA[String(l.categoria).toUpperCase()] || NOME_CATEGORIA[l.categoria] || l.categoria) + '</td><td class="n">' + inteiro(l.entregues) +
                    '</td><td class="n">' + inteiro(l.cobradas) + '</td><td class="n">' + reais(l.custo_meta) + '</td></tr>').join('') + '</tbody></table>' +
                '<p class="wa-dica">"Cobradas" é o que a Meta marcou como cobrado na confirmação de entrega. O valor usa a tabela de referência, não a fatura.</p>';
        }
        $('#dis').innerHTML = h + '</aside></div>';
    }

    async function novoDisparo(modeloId, listaId) {
        if (!E.conta) { abrirAba('conexao'); return; }
        if (E.listas === null) await carregarListas().catch(() => { E.listas = []; });
        E.visDis = 'novo';
        E.passo = 1;
        E.publico = null;
        if (E.aba !== 'disparos') { E.aba = null; abrirAba('disparos'); }
        const topo = '<div class="topo"><button type="button" class="b leve" data-acao="voltar-disparos">' + ic('arrow-left', 'p') + 'Disparos</button><h2>Novo disparo</h2></div>';
        const lista = aprovados();
        if (!lista.length) {
            $('#dis').innerHTML = topo + vazio('file-text', 'Falta um modelo aprovado', 'O disparo usa um modelo que a Meta já aprovou. ' +
                (E.modelos.length ? 'Os seus ainda estão em análise ou com problema.' : 'Crie o primeiro; a aprovação costuma sair em minutos.'),
                '<button type="button" class="b vai" data-acao="' + (E.modelos.length ? 'ir" data-aba="modelos' : 'novo-modelo') + '">' + (E.modelos.length ? 'Ver os modelos' : 'Criar um modelo') + '</button>');
            return;
        }
        const temCrm = !!E.estado.crm;
        const inicial = listaId || E.listas.length || !temCrm ? 'salva' : 'crm';
        const botaoOrigem = (o, t) => '<button type="button" data-acao="origem" data-origem="' + o + '"' + (o === inicial ? ' class="on"' : '') + '>' + t + '</button>';
        $('#dis').innerHTML = topo + '<ol class="wa-passos" id="d-passos"><li><i>1</i>Mensagem</li><li><i>2</i>Para quem</li><li><i>3</i>Conferir</li></ol>' +
            '<div class="wa-editor"><form class="wa-painel" id="d-form" autocomplete="off">' +
            '<div data-passo="1"><label class="wa-campo">Nome do disparo, só para você achar depois<input id="d-nome" placeholder="Reativação de dezembro" maxlength="80"></label>' +
            '<label class="wa-campo">Modelo aprovado<select id="d-modelo">' + lista.map((m) => '<option value="' + esc(m.id) + '"' + (m.id === modeloId ? ' selected' : '') + '>' + esc(m.nome) + ' · ' + esc(CATEGORIA[m.categoria] || m.categoria || '') + '</option>').join('') + '</select></label>' +
            '<div id="d-variaveis"></div></div>' +
            '<div data-passo="2" hidden><div class="wa-campo"><span>De onde vêm as pessoas</span><div class="seg" id="d-origem">' +
            botaoOrigem('salva', 'Uma lista minha') + (temCrm ? botaoOrigem('crm', 'Leads do CRM') : '') + botaoOrigem('lista', 'Colar agora') + '</div></div>' +
            '<div id="d-salva"' + (inicial === 'salva' ? '' : ' hidden') + '><div id="d-salva-escolha"></div>' +
            '<button type="button" class="b" data-acao="subir-lista">' + ic('upload', 'p') + 'Subir uma lista nova</button></div>' +
            '<div id="d-crm"' + (inicial === 'crm' ? '' : ' hidden') + '><div class="wa-campo"><span>Em que etapa do funil</span><div class="wa-marcas" id="d-etapas">' +
            ETAPAS.map((e) => '<label><input type="checkbox" class="marca-cb" value="' + e[0] + '"' + (e[0] !== 'fechado' ? ' checked' : '') + '>' + e[1] + '</label>').join('') +
            '<label><input type="checkbox" class="marca-cb" id="d-abandono">Quem abandonou o formulário</label></div></div></div>' +
            '<label class="wa-campo" id="d-lista-campo" hidden>Um por linha: telefone;nome (o nome é opcional)' +
            '<textarea id="d-lista" rows="8" placeholder="13974135602;Maria Silva&#10;11988887777&#10;+351 912 345 678;Ana"></textarea>' +
            '<small>Número de fora do Brasil vai com o DDI: +351, +1, +54… Para conferir antes quem entra, suba como lista.</small></label>' +
            '<p class="wa-total" id="d-total"></p>' +
            '<p class="wa-dica">Quem pediu para não receber promoções fica de fora sozinho.</p></div>' +
            '<div data-passo="3" hidden><dl class="wa-resumo" id="d-resumo"></dl>' +
            '<p class="wa-nota">' + ic('shield-check') + '<span><b>Montar não envia nada.</b> O próximo passo mostra o custo exato e pede um teste no seu WhatsApp antes de liberar.</span></p></div>' +
            '<p class="wa-erro" id="d-erro" role="alert"></p>' +
            '<div class="pe"><button type="button" class="b leve" data-acao="passo-volta" id="d-volta">Voltar</button><button type="submit" class="b vai" id="d-segue">Continuar</button></div></form>' +
            '<aside class="wa-lado"><p class="wa-rot">Vai chegar assim</p><div class="wa-zap alto" id="d-previa"></div><p class="wa-dica" id="d-previa-nota"></p></aside></div>';
        escolhaDeLista(listaId);
        variaveisDoDisparo();
        mostrarPasso();
        $('#d-nome').focus();
    }

    // O seletor de lista dentro do disparo; refeito quando uma lista nova sobe.
    function escolhaDeLista(marcada) {
        const caixa = $('#d-salva-escolha');
        if (!caixa) return;
        caixa.innerHTML = E.listas.length
            ? '<label class="wa-campo">Lista<select id="d-lista-salva">' + E.listas.map((l) => '<option value="' + esc(l.id) + '"' + (l.id === marcada ? ' selected' : '') + '>' +
                esc(l.nome) + ' · ' + inteiro(l.validos) + ' pessoa(s)</option>').join('') + '</select></label>'
            : '<p class="wa-nota">' + ic('info') + '<span><b>Nenhuma lista ainda.</b> Suba a planilha com os telefones (e os nomes, se tiver). Você vê quem entra e quem fica de fora antes de enviar.</span></p>';
    }
    const listaDoDisparo = () => { const s = $('#d-lista-salva'); return s ? E.listas.find((l) => l.id === s.value) : null; };

    const modeloDoDisparo = () => E.modelos.find((x) => x.id === $('#d-modelo').value);
    const origemDoDisparo = () => { const on = $('#d-origem .on'); return on ? on.dataset.origem : 'lista'; };

    function variaveisDoDisparo() {
        const m = modeloDoDisparo(), campos = m ? camposDeVariaveis(m, true) : '';
        $('#d-variaveis').innerHTML = campos + (campos
            ? '<label class="wa-campo">Se a pessoa não tiver nome, usar<input id="d-nome-padrao" placeholder="Deixe vazio para pular quem não tem nome"></label>' +
              '<p class="wa-dica">Escreva <code>{primeiro_nome}</code> ou <code>{nome}</code> onde entra o nome de cada pessoa. O resto vai igual para todos.</p>' : '');
        previaDoDisparo();
    }

    function previaDoDisparo() {
        const m = modeloDoDisparo();
        if (!m || !$('#d-previa')) return;
        const v = lerVariaveis($('#d-variaveis'));
        const exemplo = (t) => String(t || '').replace(/\{primeiro_nome\}/g, 'Maria').replace(/\{nome\}/g, 'Maria Silva');
        $('#d-previa').innerHTML = bolha(partesDoModelo(m, v.valores_corpo.map(exemplo), exemplo(v.valor_cabecalho)));
        $('#d-previa-nota').textContent = /\{(primeiro_nome|nome)\}/.test(v.valores_corpo.join(' ') + (v.valor_cabecalho || '')) ? 'Exemplo com o nome "Maria Silva". Cada pessoa recebe com o próprio nome.' : '';
    }

    function etapasMarcadas() {
        return $$('#d-etapas input:checked').filter((i) => i.id !== 'd-abandono').map((i) => i.value);
    }
    const linhasDaLista = () => $('#d-lista').value.split('\n').map((l) => l.trim()).filter(Boolean).length;

    let esperaPublico = null;
    function contarPublico() {
        const total = $('#d-total');
        if (!total) return;
        if (origemDoDisparo() === 'lista') {
            E.publico = linhasDaLista();
            total.innerHTML = E.publico ? '<b>' + inteiro(E.publico) + '</b> linha(s) na lista' : 'Cole a lista acima.';
            return;
        }
        if (origemDoDisparo() === 'salva') {
            const l = listaDoDisparo(), m = modeloDoDisparo();
            if (!l) { E.publico = null; total.innerHTML = ''; return; }
            const promo = m && m.categoria === 'MARKETING';
            E.publico = promo ? l.aptos : l.validos;
            total.innerHTML = '<b>' + inteiro(E.publico) + '</b> pessoa(s) entram <span class="wa-partes">' + inteiro(l.brasil) + ' do Brasil' +
                (l.fora ? ' · ' + inteiro(l.fora) + ' de fora' : '') + (promo && l.sairam ? ' · ' + inteiro(l.sairam) + ' pediram para não receber promoção' : '') + '</span>';
            return;
        }
        clearTimeout(esperaPublico);
        esperaPublico = setTimeout(async () => {
            try {
                const r = await api('/api/wa/disparos/publico?etapas=' + encodeURIComponent(etapasMarcadas().join(',')) + '&abandono=' + ($('#d-abandono').checked ? '1' : '0'));
                E.publico = r.total;
                if ($('#d-total')) $('#d-total').innerHTML = '<b>' + inteiro(r.total) + '</b> lead(s) ativo(s) com esse filtro';
                if (E.passo === 3) resumoDoDisparo();
            } catch (e) { /* a contagem é só apoio */ }
        }, 250);
    }

    function resumoDoDisparo() {
        const m = modeloDoDisparo(), origem = origemDoDisparo();
        const preco = E.estado.precos[m.categoria === 'MARKETING' ? 'marketing' : 'utility'] || 0;
        const linha = (t, v) => '<dt>' + t + '</dt><dd>' + v + '</dd>';
        $('#d-resumo').innerHTML = linha('Nome', esc($('#d-nome').value.trim() || 'Sem nome')) +
            linha('Modelo', esc(m.nome) + ' · ' + esc(CATEGORIA[m.categoria] || m.categoria || '')) +
            linha('Para quem', origem === 'crm' ? 'Leads do CRM: ' + esc(etapasMarcadas().map((e) => (ETAPAS.find((x) => x[0] === e) || [0, e])[1]).join(', ') || 'nenhuma etapa') +
                ($('#d-abandono').checked ? ' e abandono de formulário' : '') : (origem === 'salva' && listaDoDisparo() ? 'Lista "' + esc(listaDoDisparo().nome) + '"' : 'Lista colada')) +
            linha('Pessoas', E.publico == null ? 'contando…' : 'até ' + inteiro(E.publico)) +
            (origem === 'salva' && listaDoDisparo() && listaDoDisparo().fora ? linha('De fora do Brasil', inteiro(listaDoDisparo().fora) +
                ' <span class="fraco">(a Meta cobra o preço do país de cada pessoa; a conta abaixo usa o do Brasil)</span>') : '') +
            linha('Custo na Meta', E.publico == null ? '—' : 'até ' + reais(E.publico * preco) + ' <span class="fraco">(' + reaisFino(preco) + ' por entregue)</span>');
    }

    function mostrarPasso() {
        $$('#d-form [data-passo]').forEach((d) => { d.hidden = Number(d.dataset.passo) !== E.passo; });
        $$('#d-passos li').forEach((li, i) => {
            li.className = i + 1 === E.passo ? 'on' : (i + 1 < E.passo ? 'feito' : '');
            if (i + 1 === E.passo) li.setAttribute('aria-current', 'step'); else li.removeAttribute('aria-current');
        });
        $('#d-volta').hidden = E.passo === 1;
        $('#d-segue').textContent = E.passo === 3 ? 'Montar disparo' : 'Continuar';
        erro('d-erro');
        if (E.passo === 2) contarPublico();
        if (E.passo === 3) resumoDoDisparo();
    }

    async function seguirDisparo(ev) {
        ev.preventDefault();
        if (E.passo === 1) {
            const falta = $$('#d-variaveis [data-var]').find((i) => !i.value.trim());
            if (falta) { erro('d-erro', new Error('Preencha o que entra em cada dado do modelo.')); falta.focus(); return; }
            E.passo = 2;
        } else if (E.passo === 2) {
            if (origemDoDisparo() === 'crm' && !etapasMarcadas().length && !$('#d-abandono').checked) { erro('d-erro', new Error('Marque ao menos uma etapa.')); return; }
            if (origemDoDisparo() === 'lista' && !linhasDaLista()) { erro('d-erro', new Error('Cole ao menos um telefone.')); $('#d-lista').focus(); return; }
            if (origemDoDisparo() === 'salva' && !listaDoDisparo()) { erro('d-erro', new Error('Suba uma lista ou escolha outra origem.')); return; }
            E.passo = 3;
        } else {
            return montarDisparo($('#d-segue'));
        }
        mostrarPasso();
    }

    async function montarDisparo(botao) {
        ocupado(botao, true);
        erro('d-erro');
        try {
            const padrao = $('#d-nome-padrao');
            const r = await api('/api/wa/disparos', Object.assign({
                nome: $('#d-nome').value.trim(), template_id: $('#d-modelo').value, origem: origemDoDisparo(),
                etapas: etapasMarcadas(), abandono: $('#d-abandono').checked,
                lista: $('#d-lista').value, lista_id: (listaDoDisparo() || {}).id, nome_padrao: padrao ? padrao.value.trim() : '',
            }, lerVariaveis($('#d-variaveis'))));
            const avisos = [];
            if (r.repetidos) avisos.push(r.repetidos + ' repetido(s) juntado(s)');
            if (r.invalidos_total) avisos.push(r.invalidos_total + ' telefone(s) inválido(s): ' + r.invalidos.slice(0, 5).join(', '));
            desenharDisparo(r.resumo);
            if (avisos.length) erro('d-erro-detalhe', new Error(avisos.join(' · ')));
            carregarDisparos().catch(() => {});
        } catch (e) {
            erro('d-erro', e);
            ocupado(botao, false);
        }
    }

    function desenharDisparo(d) {
        // Quem está digitando o número do teste não perde o que escreveu no tique.
        const campoTeste = $('#d-teste-numero'), digitado = campoTeste ? campoTeste.value : '', comFoco = campoTeste && document.activeElement === campoTeste;
        const avisoAtual = ($('#d-erro-detalhe') || {}).textContent || '';
        E.disparo = d;
        E.visDis = 'detalhe';
        const s = SITUACAO_DISPARO[d.status] || [d.status, ''], f = d.fila;
        const aceitas = f.enviado, falhas = f.falhou + d.falharam_depois;
        const num = (v, rotulo, extra, cls) => '<div class="wa-num ' + (cls || '') + '"><b>' + inteiro(v) + '</b><span>' + rotulo + '</span>' + (extra ? '<small>' + extra + '</small>' : '') + '</div>';
        let acoes = '';
        if (d.status === 'rascunho' || d.status === 'pausada') {
            acoes = '<ol class="wa-etapas-envio"><li class="' + (d.testado ? 'feito' : 'on') + '"><i>' + (d.testado ? ic('check', 'p') : '1') + '</i><div><b>Mande um teste para o seu WhatsApp</b>' +
                '<p>' + (d.testado ? 'Teste aceito pela Meta. Confira no celular se chegou como você queria.' : 'Chega igual ao que as pessoas vão receber. O envio só libera depois de um teste aceito pela Meta.') + '</p>' +
                '<div class="linha"><input id="d-teste-numero" inputmode="tel" placeholder="Seu WhatsApp, com DDD" aria-label="Seu WhatsApp, para o teste"><button type="button" class="b" data-acao="disparo-teste">' + (d.testado ? 'Mandar outro teste' : 'Mandar teste') + '</button></div></div></li>' +
                '<li class="' + (d.testado ? 'on' : '') + '"><i>2</i><div><b>' + (d.status === 'pausada' ? 'Retome o envio' : 'Libere o envio') + '</b><p>' + inteiro(f.pendente) + ' pessoa(s) na fila' +
                (f.pendente ? ', até ' + reais(d.custo_previsto) + ' na Meta' + (d.custo_previsto_com_margem !== d.custo_previsto ? ' (' + reais(d.custo_previsto_com_margem) + ' com a sua margem)' : '') : '') + '.</p>' +
                '<div class="linha"><button type="button" class="b vai" data-acao="disparo-iniciar"' + (d.testado && f.pendente ? '' : ' disabled') + '>' + ic('send', 'p') +
                (d.status === 'pausada' ? 'Retomar envio' : 'Liberar envio') + ' para ' + inteiro(f.pendente) + '</button>' +
                '<button type="button" class="b perigo" data-acao="disparo-cancelar">Cancelar disparo</button></div></div></li></ol>';
        } else if (d.status === 'enviando') {
            const total = f.pendente + f.enviado + f.falhou + f.pulado + (f.incerto || 0), feito = total ? Math.round(100 * (total - f.pendente) / total) : 0;
            acoes = '<div class="wa-andando"><div class="entre"><b>Enviando…</b><span>' + feito + '%</span></div><div class="wa-medidor"><i style="width:' + feito + '%"></i></div>' +
                '<div class="linha"><button type="button" class="b" data-acao="disparo-pausar">' + ic('pause', 'p') + 'Pausar</button><button type="button" class="b perigo" data-acao="disparo-cancelar">Cancelar o que falta</button></div></div>';
        }
        const motivos = (lista, titulo) => lista.length ? '<h3>' + titulo + '</h3><ul class="wa-motivos">' + lista.map((m) => '<li><b>' + inteiro(m.n) + '×</b> ' + esc(m.motivo) + '</li>').join('') + '</ul>' : '';
        $('#dis').innerHTML = '<div class="topo"><button type="button" class="b leve" data-acao="voltar-disparos">' + ic('arrow-left', 'p') + 'Disparos</button><h2>' + esc(d.nome) + '</h2><span class="est ' + s[1] + '">' + esc(s[0]) + '</span></div>' +
            (d.pausa_motivo ? '<div class="wa-faixa alerta">' + ic('triangle-alert') + '<span>' + esc(d.pausa_motivo) + '</span></div>' : '') +
            '<div class="wa-nums">' + num(f.pendente, 'na fila') + num(aceitas, 'aceitas pela Meta') + num(d.entregues, 'entregues', pct(d.entregues, aceitas)) +
            num(d.lidas, 'lidas', pct(d.lidas, d.entregues)) + num(d.respostas, 'responderam', pct(d.respostas, d.entregues), 'bom') +
            num(falhas, 'não chegaram', '', falhas ? 'ruim' : '') + num(f.pulado, 'puladas') + (f.incerto ? num(f.incerto, 'incertas', '', 'alerta') : '') + '</div>' +
            '<div class="wa-editor"><div class="wa-painel">' + (acoes || '<p class="wa-dica">Entregas, leituras e respostas continuam chegando depois que o envio termina.</p>') +
            '<p class="wa-erro" id="d-erro-detalhe" role="alert"></p>' +
            motivos(d.motivos_recusa, 'Por que não chegaram') + motivos(d.motivos_pulo, 'Puladas e incertas') +
            (f.incerto ? '<p class="wa-dica">Incertas: o envio caiu no meio e não dá para saber se chegou. Não são reenviadas sozinhas, para ninguém receber (e você pagar) duas vezes.</p>' : '') + '</div>' +
            '<aside class="wa-lado"><p class="wa-rot">A mensagem</p><div class="wa-zap"><div class="wa-bolha"><span>' + esc(d.previa) + '</span></div></div>' +
            '<dl class="wa-resumo"><dt>Modelo</dt><dd>' + esc(d.template_nome) + ' · ' + esc(CATEGORIA[d.categoria] || d.categoria || '') + '</dd>' +
            '<dt>Referência</dt><dd>' + reaisFino(d.preco_unitario) + ' por entregue</dd>' +
            '<dt>Já cobrado pela Meta</dt><dd>' + reais(d.custo_cobrado) + ' <span class="fraco">(' + inteiro(d.cobradas) + ' mensagens)</span></dd></dl></aside></div>';
        const novo = $('#d-teste-numero');
        if (novo && digitado) { novo.value = digitado; if (comFoco) novo.focus(); }
        if (avisoAtual) erro('d-erro-detalhe', new Error(avisoAtual));
    }

    async function abrirDisparo(id) {
        desenharDisparo(await api('/api/wa/disparos/' + encodeURIComponent(id)));
        $('#aba-disparos').scrollTop = 0;
    }

    async function acaoDoDisparo(acao, botao) {
        const d = E.disparo;
        if (!d) return;
        const corpo = {};
        if (acao === 'teste') {
            corpo.telefone = $('#d-teste-numero').value.trim();
            if (!corpo.telefone) { erro('d-erro-detalhe', new Error('Digite o seu WhatsApp para receber o teste.')); $('#d-teste-numero').focus(); return; }
        }
        if (acao === 'cancelar' && !await confirmar('Cancelar este disparo?', 'O que já saiu não volta. O que está na fila não será enviado.', 'Cancelar disparo', true)) return;
        if (acao === 'iniciar' && !await confirmar('Enviar para ' + inteiro(d.fila.pendente) + ' pessoa(s)?',
            'Custo de até <b>' + reais(d.custo_previsto) + '</b> na Meta, cobrado no cartão da conta do WhatsApp. Você pode pausar a qualquer momento.', 'Liberar envio')) return;
        ocupado(botao, true);
        erro('d-erro-detalhe');
        try {
            desenharDisparo(await api('/api/wa/disparos/' + encodeURIComponent(d.id) + '/' + acao, corpo));
            erro('d-erro-detalhe');
            if (acao === 'teste') avisar('Teste aceito pela Meta. Confira no seu WhatsApp antes de liberar.');
            carregarDisparos().catch(() => {});
        } catch (e) {
            erro('d-erro-detalhe', e);
            ocupado(botao, false);
        }
    }

    // ── Conexão ─────────────────────────────────────────────────────────────

    const MARCA = { ok: 'check', alerta: 'triangle-alert', ruim: 'x', manual: 'info' };
    const NOME_DO_LINK = { numero: 'Abrir na Meta', mensagens: 'Conferir na Meta', sistema: 'Gerar outro token', gerenciador: 'Abrir na Meta', app: 'Abrir o app' };
    const paraFora = (href, texto) => '<a class="b" target="_blank" rel="noopener noreferrer" href="' + esc(href) + '">' + texto + ic('external-link', 'p') + '</a>';

    function desenharConexao() {
        const est = E.estado;
        if (!est) return;
        if (!$('#c-contas')) {
            const l = est.links;
            const passoMeta = (n, titulo, itens, extra, link, rotulo, aberto) => '<details class="wa-passo"' + (aberto ? ' open' : '') + '><summary><i>' + n + '</i>' + titulo + ic('chevron-down', 'p') + '</summary><ol>' +
                itens.map((i) => '<li>' + i + '</li>').join('') + '</ol>' + (extra || '') + paraFora(l[link], rotulo) + '</details>';
            const guia = est.da_casa
                ? '<p class="wa-dica">A API oficial não usa QR Code. O número é cadastrado na Meta e o painel entra com um token. Os botões abrem a tela certa em outra aba.</p>' +
                  passoMeta(1, 'Cadastrar o número', ['Clique em <b>Adicionar → Criar conta do WhatsApp</b>.', 'Informe o número e o nome que as pessoas vão ver.', 'Digite o código que chega por SMS ou ligação.'],
                      '<p class="wa-nota at">' + ic('triangle-alert') + '<span>O número não pode estar em uso em nenhum WhatsApp. Se estiver, a conta precisa ser apagada no aplicativo antes. Um chip novo evita isso.</span></p>', 'numero', 'Abrir Contas do WhatsApp', !est.contas.length) +
                  passoMeta(2, 'Criar a conta de mensagens e pôr o cartão', ['Clique em <b>Adicionar</b>, escolha a conta do passo 1 e conclua.', 'Na conta criada, abra <b>Configurações de pagamento</b> e cadastre o cartão.'], '', 'mensagens', 'Abrir Contas de mensagens') +
                  passoMeta(3, 'Liberar o WhatsApp no app', ['Entre com o perfil que administra o app. Outro perfil não abre esta página.', 'Adicione o caso de uso <b>Conectar-se com clientes pelo WhatsApp</b>.'], '<p class="wa-dica">Só precisa ser feito uma vez.</p>', 'app', 'Abrir o app na Meta') +
                  passoMeta(4, 'Gerar o token', ['Crie um usuário do sistema só para isso, com a função <b>Funcionário</b>.', 'Em <b>Atribuir ativos</b>, dê a ele o app, a conta do WhatsApp e a conta de mensagens, com controle total.',
                      'Clique em <b>Gerar token</b>, escolha o app e a validade.', 'Marque <b>só</b> estas duas permissões: <code>whatsapp_business_messaging</code> e <code>whatsapp_business_management</code>.', 'Copie o token. A Meta mostra uma vez só.'],
                      '<p class="wa-nota at">' + ic('triangle-alert') + '<span>O token vale como senha do número. Cole direto aqui embaixo; não mande por WhatsApp, e-mail ou chat.</span></p>', 'sistema', 'Abrir Usuários do sistema')
                : '<p class="wa-nota">' + ic('shield-check') + '<span><b>A conexão é feita junto com o suporte.</b> Nós cadastramos o número na Meta com você e ele aparece aqui pronto. Se você já recebeu um token, cole abaixo.</span></p>';
            $('#cnx').innerHTML = '<div class="topo"><h2>Conexão</h2><p>Os números da empresa ligados à API oficial do WhatsApp, e a saúde de cada um.</p></div>' +
                '<div class="wa-editor"><div><div id="c-contas"></div><p class="wa-erro" id="c-erro-conta" role="alert"></p>' +
                '<section class="wa-painel"><h3>Quanto a Meta cobra por mensagem entregue</h3><div id="c-precos"></div></section></div>' +
                '<aside class="wa-painel"><h3>Conectar um número</h3>' + guia +
                '<label class="wa-campo" style="margin-top:16px">' + (est.da_casa ? '<span><i class="wa-n">5</i> Colar o token e escolher o número</span>' : 'Token') +
                '<input type="password" id="c-token" autocomplete="off" spellcheck="false" placeholder="Cole o token aqui"><small>Fica cifrado no banco e não volta para a tela.</small></label>' +
                '<div class="linha"><button type="button" class="b vai" data-acao="conferir-token">Conferir token</button>' +
                '<button type="button" class="b" data-acao="conferir-salvo" id="c-salvo" hidden>Usar o token já salvo</button></div>' +
                '<div id="c-opcoes"></div><p class="wa-erro" id="c-erro" role="alert"></p></aside></div>';
            const p = est.precos;
            $('#c-precos').innerHTML = '<table><tbody>' +
                '<tr><td><b>Marketing</b><small>modelo de oferta, novidade, reativação</small></td><td class="n">' + reaisFino(p.marketing) + '</td></tr>' +
                '<tr><td><b>Utilidade</b><small>modelo de aviso sobre algo que a pessoa já fez</small></td><td class="n">' + reaisFino(p.utility) + '</td></tr>' +
                '<tr><td><b>Atendimento</b><small>texto livre na janela de 24h; as primeiras ' + inteiro(est.servico_gratis_mes) + ' do mês por número são grátis</small></td><td class="n">' + reaisFino(p.service) + '</td></tr>' +
                '<tr><td><b>Veio de anúncio</b><small>conversa que começa por anúncio "clique para o WhatsApp"</small></td><td class="n">grátis</td></tr></tbody></table>' +
                '<p class="wa-dica">Tabela de referência (vigência ' + esc(est.precos_vigencia.split('-').reverse().join('/')) + '), ainda não conferida na tabela oficial em reais. Mensagem que a pessoa manda nunca é cobrada. A Meta cobra direto no cartão da conta do WhatsApp.</p>';
        }
        const caixa = $('#c-contas');
        if (!est.app_configurado) {
            caixa.innerHTML = '<div class="wa-faixa ruim">' + ic('circle-alert') + '<span>APP_ID e APP_SECRET não estão configurados no servidor.</span></div>';
        } else if (!est.contas.length) {
            caixa.innerHTML = vazio('phone', 'Nenhum número conectado', est.da_casa ? 'Siga os passos ao lado. Leva uns dez minutos.' : 'Fale com o suporte para conectar o número da empresa.', '');
        } else {
            caixa.innerHTML = est.contas.map((c) =>
                '<section class="wa-painel wa-numero-c' + (c.ativo ? '' : ' parado') + '" data-conta="' + esc(c.id) + '"><div class="entre"><div><h3>' + esc(c.nome) + '</h3><p class="fraco">' + esc(c.numero || '') +
                (c.qualidade ? ' · qualidade ' + esc(c.qualidade) : '') + ' · token ' + (c.token_vencido ? '<span class="ruim">vencido</span>' : (c.token_expira_em ? 'vence em ' + esc(dia(c.token_expira_em)) : 'não vence')) + '</p></div>' +
                '<div class="linha">' + (c.ativo
                    ? '<button type="button" class="b leve" data-acao="ver-situacao">' + ic('refresh-cw', 'p') + 'Conferir de novo</button><button type="button" class="b leve" data-acao="alternar-conta" data-ativo="0">Desativar</button>'
                    : '<span class="est mal">Desativado</span><button type="button" class="b" data-acao="alternar-conta" data-ativo="1">Reativar</button>') + '</div></div>' +
                (c.ativo ? '<div data-situacao><div class="osso"><i></i><i></i></div></div>' : '') + '</section>').join('');
            est.contas.filter((c) => c.ativo).forEach((c) => carregarSituacao(c.id));
        }
        $('#c-salvo').hidden = !est.contas.some((c) => c.ativo);
    }

    function desenharPasso(p) {
        let botao = '';
        if (p.acao === 'registrar-numero') {
            botao = '<form class="linha" data-pin><input type="password" inputmode="numeric" maxlength="6" autocomplete="new-password" aria-label="PIN de 6 dígitos" placeholder="PIN de 6 dígitos" style="width:160px">' +
                '<button class="b" type="submit">Ligar na API</button></form><p class="wa-dica">Guarde o PIN: a Meta pede para mudar o número de lugar. O painel não guarda.</p>';
        } else if (p.acao === 'ligar-webhook') {
            botao = '<div class="linha"><button type="button" class="b" data-acao="ligar-webhook">' + (p.estado === 'ruim' ? 'Ligar recebimento' : 'Ligar de novo') + '</button></div>';
        } else if (p.link && E.estado.links[p.link]) {
            botao = '<div class="linha">' + paraFora(E.estado.links[p.link], NOME_DO_LINK[p.link]) + '</div>';
        }
        return '<li class="' + esc(p.estado) + '"><i>' + ic(MARCA[p.estado] || 'info', 'p') + '</i><div><b>' + esc(p.titulo) + '</b><p>' + esc(p.detalhe) + '</p>' + botao + '</div></li>';
    }

    async function carregarSituacao(id) {
        let html;
        try {
            const r = await api('/api/wa/conexao/' + encodeURIComponent(id) + '/situacao');
            const pend = r.passos.filter((p) => p.estado === 'ruim' || p.estado === 'alerta').length;
            html = '<p class="wa-saude ' + (pend ? 'at' : 'ok') + '">' + ic(pend ? 'triangle-alert' : 'check', 'p') + (pend ? pend + ' ponto(s) pedem atenção' : 'Tudo certo com este número') + '</p>' +
                '<ul class="wa-checks">' + r.passos.map(desenharPasso).join('') + '</ul>';
        } catch (e) {
            html = '<p class="wa-erro">' + esc(e.message) + '</p>';
        }
        const caixa = $('[data-conta="' + id + '"] [data-situacao]');       // a lista pode ter sido redesenhada no meio
        if (caixa) caixa.innerHTML = html;
    }

    async function conferirToken(botao, usarSalvo) {
        ocupado(botao, true);
        erro('c-erro');
        $('#c-opcoes').innerHTML = '';
        try {
            const pedido = usarSalvo ? { usar_salvo: true } : { token: $('#c-token').value.trim() };
            const r = await api('/api/wa/conexao/conferir', pedido);
            E.tokenConferido = pedido;
            let html = r.avisos.length
                ? r.avisos.map((t) => '<p class="wa-nota at">' + ic('triangle-alert') + '<span>' + esc(t) + '</span></p>').join('')
                : '<p class="wa-saude ok">' + ic('check', 'p') + 'Token válido, do usuário do sistema e só com as permissões do WhatsApp.</p>';
            let quantos = 0;
            r.opcoes.forEach((o) => {
                if (!o.numeros.length) html += '<p class="wa-dica">' + esc(o.nome) + ': nenhum número nesta conta.</p>';
                o.numeros.forEach((n) => {
                    quantos += 1;
                    html += '<label class="wa-escolha"><input type="radio" name="c-numero" value="' + esc(o.waba_id) + '|' + esc(n.phone_number_id) + '">' +
                        '<span><b>' + esc(n.numero || n.phone_number_id) + '</b> · ' + esc(n.nome_verificado || 'sem nome verificado') +
                        '<small>Conta ' + esc(o.nome) + (n.plataforma === 'CLOUD_API' ? ' · na API oficial' : (n.confirmado ? ' · falta ligar na API, depois de conectar' : ' · falta confirmar o código na Meta')) + '</small></span></label>';
                });
            });
            $('#c-opcoes').innerHTML = html + (quantos ? '<button type="button" class="b vai" data-acao="salvar-conexao">Conectar o número marcado</button>' : '');
            if (quantos === 1) $('input[name="c-numero"]').checked = true;
        } catch (e) {
            erro('c-erro', e);
        }
        ocupado(botao, false);
    }

    async function salvarConexao(botao) {
        const marcado = $('input[name="c-numero"]:checked');
        if (!marcado) { erro('c-erro', new Error('Marque um número.')); return; }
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
            avisar('Número conectado. Veja ao lado o que ainda falta.');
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
        if (acao === 'alternar-conta' && botao.dataset.ativo === '0' &&
            !await confirmar('Desativar este número?', 'As conversas e os disparos dele param de aparecer aqui até você reativar. Nada é apagado.', 'Desativar', true)) return;
        ocupado(botao, true);
        erro('c-erro-conta');
        try {
            await api('/api/wa/conexao/' + encodeURIComponent(id) + pedido[0], pedido[1]);
            await carregarEstado();
            desenharConexao();
            if (pedido[2]) avisar(pedido[2]);
        } catch (e) {
            erro('c-erro-conta', e);
            ocupado(botao, false);
        }
    }

    // ── IA ──────────────────────────────────────────────────────────────────

    async function carregarIA() {
        const d = await api('/api/wa/ia');
        if (!d.liberada || d.sem_numero) {
            E.ia = null;
            $('#ia').innerHTML = d.liberada ? semNumero('configurar o agente de IA, que é por número')
                : vazio('sparkles', 'Atendimento por IA', 'O atendimento por IA não está no seu plano. Fale com o suporte para ligar.', '');
            return;
        }
        E.ia = d;
        $('#ia').innerHTML = '<div class="topo"><h2>Atendimento por IA</h2><p>Uma IA responde quem escreve para o número, ou sugere a resposta para você, com base no que você ensinar aqui.</p></div>' +
            '<ul class="wa-pronto" id="ia-pronto"></ul>' +
            '<div class="wa-editor"><div>' +
            '<section class="wa-painel"><h3><i class="wa-n">1</i>Chave da IA</h3><div id="ia-chave-atual" hidden></div>' +
            '<form id="ia-chave-form" autocomplete="off"><label class="wa-campo">Qual IA<select id="ia-provedor">' +
            Object.keys(d.provedores).map((p) => '<option value="' + esc(p) + '">' + esc(d.provedores[p]) + '</option>').join('') + '</select></label>' +
            '<label class="wa-campo">Chave de API<input type="password" id="ia-chave" autocomplete="off" spellcheck="false" required placeholder="Cole a chave aqui">' +
            '<small>A chave é sua: você paga o Claude ou o GPT direto ao fornecedor, pelo que usar. Ela fica cifrada e não aparece de novo. Crie uma chave só para este uso, com limite de gasto.</small></label>' +
            '<div class="linha"><button class="b vai" type="submit">Conferir e salvar</button><button class="b leve" type="button" data-acao="ia-cancelar-troca" id="ia-cancelar-troca" hidden>Cancelar</button></div>' +
            '<p class="wa-erro" id="ia-erro-chave" role="alert"></p></form></section>' +
            '<form class="wa-painel" id="ia-agente-form"><h3><i class="wa-n">2</i>Como a IA participa</h3><div class="wa-escolhas" id="ia-modos"></div>' +
            '<h3 style="margin-top:22px"><i class="wa-n">3</i>O agente deste número</h3>' +
            '<label class="wa-campo">Papel do agente<select id="ia-roteiro">' + Object.keys(d.roteiros).map((r) => '<option value="' + esc(r) + '">' + esc(d.roteiros[r].nome) + '</option>').join('') + '</select><small id="ia-roteiro-resumo"></small></label>' +
            '<label class="wa-campo"><span class="entre">Nome do agente <em>opcional</em></span><input id="ia-nome" maxlength="60" placeholder="Ex.: Bia"></label>' +
            '<label class="wa-campo">Sobre a empresa<textarea id="ia-empresa" rows="4" maxlength="6000" placeholder="O que a empresa vende, para quem, onde atende, horário, tom de voz."></textarea></label>' +
            '<label class="wa-campo"><span class="entre">Instruções para o agente <em>opcional</em></span><textarea id="ia-instrucoes" rows="4" maxlength="6000" placeholder="O que perguntar, o que nunca dizer, como apresentar a oferta."></textarea></label>' +
            '<label class="wa-campo"><span class="entre">Quando passar para uma pessoa <em>vazio = o padrão do papel</em></span><textarea id="ia-passagem" rows="2" maxlength="2000"></textarea></label>' +
            '<div class="linha"><button class="b vai" type="submit">Salvar agente</button><span class="wa-dica" id="ia-sujo" hidden>Alterações ainda não salvas</span></div>' +
            '<p class="wa-erro" id="ia-erro-agente" role="alert"></p></form>' +
            '<section class="wa-painel"><h3><i class="wa-n">4</i>Base de conhecimento</h3><p class="wa-dica">É daqui que a IA tira as respostas: preços, produtos, prazos, perguntas frequentes. O que não estiver aqui ela não afirma; passa para uma pessoa.</p>' +
            '<div id="ia-base"></div><details class="wa-passo" id="ia-base-novo"><summary>' + ic('plus', 'p') + 'Adicionar um texto' + ic('chevron-down', 'p') + '</summary><form id="ia-base-form">' +
            '<label class="wa-campo">Título<input id="ia-base-titulo" maxlength="120" required placeholder="Ex.: Tabela de preços"></label>' +
            '<label class="wa-campo">Conteúdo<textarea id="ia-base-texto" rows="6" required placeholder="Cole o texto. Pode ser longo."></textarea></label>' +
            '<button class="b vai" type="submit">Adicionar à base</button><p class="wa-erro" id="ia-erro-base" role="alert"></p></form></details></section></div>' +
            '<aside class="wa-lado"><section class="wa-painel"><h3>Testar antes de ligar</h3><p class="wa-dica">Escreva como se fosse um cliente. Nada vai para o WhatsApp; usa a sua chave e o agente que está salvo.</p>' +
            '<div class="wa-zap wa-teste" id="ia-teste-fio" role="log"></div><form id="ia-teste-form" class="wa-escrever"><input id="ia-teste-texto" maxlength="2000" placeholder="Mensagem do cliente" autocomplete="off" aria-label="Mensagem do cliente">' +
            '<button class="b vai ico" type="submit" id="ia-teste-enviar" aria-label="Enviar">' + ic('send') + '</button></form>' +
            '<div class="entre"><p class="wa-erro" id="ia-erro-teste" role="alert"></p><button class="b leve" type="button" data-acao="ia-teste-zerar">Recomeçar</button></div></section>' +
            '<section class="wa-painel"><h3>Últimos 30 dias neste número</h3><div id="ia-uso"></div></section></aside></div>';
        desenharChaveIA();
        desenharAgenteIA();
        desenharBaseIA();
        desenharTesteIA();
        desenharUsoIA();
        desenharProntoIA();
    }

    function desenharProntoIA() {
        const c = E.ia.config, a = E.ia.agente, base = E.ia.conhecimento;
        const item = (ok, texto) => '<li class="' + (ok ? 'ok' : '') + '">' + ic(ok ? 'check' : 'circle-alert', 'p') + texto + '</li>';
        const modo = (MODOS_IA.find((m) => m[0] === a.modo) || MODOS_IA[0])[1];
        $('#ia-pronto').innerHTML = item(c.tem_chave && !c.ultimo_erro, c.tem_chave ? (c.ultimo_erro ? 'Chave com falha na última resposta' : 'Chave conferida') : 'Falta colar a chave') +
            item(!!(a.empresa || '').trim(), (a.empresa || '').trim() ? 'Empresa descrita' : 'Falta descrever a empresa') +
            item(base.length > 0, base.length ? base.length + ' texto(s) na base' : 'Base de conhecimento vazia') +
            item(a.modo !== 'desligado', a.modo === 'desligado' ? 'IA desligada neste número' : 'Modo: ' + modo);
    }

    function desenharChaveIA(trocando) {
        const c = E.ia.config, atual = $('#ia-chave-atual'), form = $('#ia-chave-form');
        atual.hidden = !c.tem_chave || !!trocando;
        form.hidden = c.tem_chave && !trocando;
        $('#ia-cancelar-troca').hidden = !trocando;
        $('#ia-chave').value = '';
        erro('ia-erro-chave');
        if (!c.tem_chave) return;
        if (trocando) { $('#ia-provedor').value = c.provedor; $('#ia-chave').focus(); return; }
        atual.innerHTML = '<p class="wa-saude ok">' + ic('key-round', 'p') + '<span><b>' + esc(E.ia.provedores[c.provedor] || c.provedor) + '</b> · chave terminada em <code>' + esc(c.chave_final || '') + '</code></span></p>' +
            (c.ultimo_erro ? '<p class="wa-nota at">' + ic('triangle-alert') + '<span>A última resposta falhou (' + esc(dataHora(c.ultimo_erro_em)) + '): ' + esc(c.ultimo_erro) + '</span></p>' : '') +
            '<label class="wa-campo">Modelo<select id="ia-modelo"><option value="' + esc(c.modelo) + '">' + esc(c.modelo) + '</option></select></label>' +
            '<div class="linha"><button type="button" class="b" data-acao="ia-trocar-chave">Trocar chave</button>' +
            '<button type="button" class="b perigo" data-acao="ia-remover-chave">Remover chave</button></div><p class="wa-erro" id="ia-erro-modelo" role="alert"></p>';
        const preencher = (lista) => {
            const sel = $('#ia-modelo');
            if (!sel || !lista.length) return;
            sel.innerHTML = lista.map((m) => '<option value="' + esc(m.id) + '"' + (m.id === c.modelo ? ' selected' : '') + '>' + esc(m.nome) + '</option>').join('') +
                (lista.some((m) => m.id === c.modelo) ? '' : '<option value="' + esc(c.modelo) + '" selected>' + esc(c.modelo) + ' (fora do alcance da chave)</option>');
        };
        if (E.iaModelos && E.iaModelos.provedor === c.provedor) { preencher(E.iaModelos.lista); return; }
        api('/api/wa/ia/modelos').then((r) => { E.iaModelos = { provedor: c.provedor, lista: r.modelos }; preencher(r.modelos); })
            .catch((e) => erro('ia-erro-modelo', e));
    }

    function desenharAgenteIA() {
        const a = E.ia.agente;
        $('#ia-modos').innerHTML = MODOS_IA.map((m) => '<label class="wa-escolha"><input type="radio" name="ia-modo" value="' + m[0] + '"' + (a.modo === m[0] ? ' checked' : '') +
            '><span><b>' + ic(m[3], 'p') + m[1] + '</b><small>' + m[2] + '</small></span></label>').join('');
        $('#ia-roteiro').value = a.roteiro;
        $('#ia-nome').value = a.nome || '';
        $('#ia-empresa').value = a.empresa || '';
        $('#ia-instrucoes').value = a.instrucoes || '';
        $('#ia-passagem').value = a.passagem || '';
        $('#ia-sujo').hidden = true;
        resumoDoRoteiro();
    }

    function resumoDoRoteiro() {
        const r = E.ia.roteiros[$('#ia-roteiro').value];
        if (!r) return;
        $('#ia-roteiro-resumo').textContent = r.resumo;
        $('#ia-passagem').placeholder = r.passagem;
    }

    function desenharBaseIA() {
        const base = E.ia.conhecimento, usado = base.reduce((s, b) => s + b.tamanho, 0), cheio = Math.min(100, Math.round(100 * usado / E.ia.base_max));
        $('#ia-base').innerHTML = (base.length ? '<ul class="wa-base">' + base.map((b) => '<li><span>' + ic('book-open', 'p') + '</span><div><b>' + esc(b.titulo) + '</b><p>' +
                esc(b.texto.slice(0, 120)) + (b.texto.length > 120 ? '…' : '') + '</p><small>' + inteiro(b.tamanho) + ' caracteres</small></div>' +
                '<button type="button" class="b ico leve" data-acao="ia-remover-base" data-id="' + esc(b.id) + '" data-titulo="' + esc(b.titulo) + '" aria-label="Remover ' + esc(b.titulo) + '">' + ic('trash-2', 'p') + '</button></li>').join('') + '</ul>'
            : '<p class="wa-nota at">' + ic('triangle-alert') + '<span>Base vazia. Sem ela a IA só sabe o que está em "Sobre a empresa" e passa quase tudo para uma pessoa.</span></p>') +
            '<div class="wa-medidor fino"><i style="width:' + cheio + '%"></i></div><p class="wa-dica">' + inteiro(usado) + ' de ' + inteiro(E.ia.base_max) + ' caracteres usados.</p>';
    }

    function desenharTesteIA() {
        const fio = $('#ia-teste-fio');
        fio.innerHTML = E.iaTeste.map((f) => '<div class="wa-msg ' + (f.de === 'contato' ? 'saida' : 'entrada') + '"><span>' + esc(f.texto || '(sem mensagem para o cliente)') + '</span>' +
            (f.passar ? '<div class="wa-msg-falha at">' + ic('hand', 'p') + 'Aqui passaria para uma pessoa' + (f.motivo ? ': ' + esc(f.motivo) : '') + '</div>' : '') + '</div>').join('') +
            (E.iaOcupada ? '<div class="wa-msg entrada digitando"><i></i><i></i><i></i></div>' : '') ||
            '<p class="wa-nada">Você escreve como cliente, à direita. A IA responde à esquerda.</p>';
        fio.scrollTop = fio.scrollHeight;
    }

    function desenharUsoIA() {
        const u = E.ia.uso;
        $('#ia-uso').innerHTML = '<div class="wa-nums compacto">' +
            [[u.contatos, 'pessoas atendidas'], [u.respostas, 'respostas enviadas'], [u.rascunhos, 'sugestões'], [u.passagens, 'passagens para a equipe'], [u.erros, 'falhas']]
                .map((n) => '<div class="wa-num"><b>' + inteiro(n[0]) + '</b><span>' + n[1] + '</span></div>').join('') + '</div>' +
            '<p class="wa-dica">Tokens gastos na sua chave: ' + inteiro(u.tokens_entrada) + ' de entrada e ' + inteiro(u.tokens_saida) + ' de saída. O valor em dinheiro está no painel do fornecedor da IA.</p>';
    }

    async function salvarChaveIA(ev) {
        ev.preventDefault();
        const botao = $('button[type="submit"]', ev.target);
        ocupado(botao, true);
        erro('ia-erro-chave');
        try {
            const provedor = $('#ia-provedor').value;
            const r = await api('/api/wa/ia/chave', { provedor: provedor, chave: $('#ia-chave').value.trim() });
            E.ia.config = r.config;
            E.iaModelos = { provedor: provedor, lista: r.modelos };
            desenharChaveIA();
            desenharProntoIA();
            avisar('Chave conferida e salva.');
        } catch (e) { erro('ia-erro-chave', e); }
        ocupado(botao, false);
    }

    async function salvarAgenteIA(ev) {
        ev.preventDefault();
        const botao = $('button[type="submit"]', ev.target), modo = $('input[name="ia-modo"]:checked');
        ocupado(botao, true);
        erro('ia-erro-agente');
        try {
            Object.assign(E.ia, await api('/api/wa/ia/agente', {
                modo: modo ? modo.value : 'desligado', roteiro: $('#ia-roteiro').value, nome: $('#ia-nome').value,
                empresa: $('#ia-empresa').value, instrucoes: $('#ia-instrucoes').value, passagem: $('#ia-passagem').value }));
            desenharAgenteIA();
            desenharProntoIA();
            avisar('Agente salvo.');
        } catch (e) { erro('ia-erro-agente', e); }
        ocupado(botao, false);
    }

    async function adicionarBaseIA(ev) {
        ev.preventDefault();
        const botao = $('button[type="submit"]', ev.target);
        ocupado(botao, true);
        erro('ia-erro-base');
        try {
            E.ia.conhecimento = (await api('/api/wa/ia/conhecimento', { titulo: $('#ia-base-titulo').value, texto: $('#ia-base-texto').value })).conhecimento;
            ev.target.reset();
            $('#ia-base-novo').open = false;
            desenharBaseIA();
            desenharProntoIA();
            avisar('Texto adicionado à base.');
        } catch (e) { erro('ia-erro-base', e); }
        ocupado(botao, false);
    }

    async function testarIA(ev) {
        ev.preventDefault();
        const campo = $('#ia-teste-texto'), texto = campo.value.trim();
        if (!texto || E.iaOcupada) return;
        erro('ia-erro-teste');
        E.iaTeste.push({ de: 'contato', texto: texto });
        E.iaOcupada = true;
        campo.value = '';
        ocupado($('#ia-teste-enviar'), true);
        desenharTesteIA();
        try {
            const r = await api('/api/wa/ia/testar', { falas: E.iaTeste.map((f) => ({ de: f.de, texto: f.texto })) });
            E.iaTeste.push({ de: 'ia', texto: r.resposta, passar: r.passar, motivo: r.motivo });
        } catch (e) {
            E.iaTeste.pop();
            campo.value = texto;
            erro('ia-erro-teste', e);
        }
        E.iaOcupada = false;
        ocupado($('#ia-teste-enviar'), false);
        if ($('#ia-teste-fio')) { desenharTesteIA(); campo.focus(); }
    }

    // ── Conta: plano, uso, equipe e senha ───────────────────────────────────

    function medida(rotulo, usado, limite) {
        const p = limite ? Math.min(100, Math.round(100 * usado / limite)) : 0;
        return '<div class="wa-medida"><div class="entre"><span>' + rotulo + '</span><b>' + inteiro(usado) + (limite == null ? '' : ' de ' + inteiro(limite)) + '</b></div>' +
            (limite == null ? '' : '<div class="wa-medidor fino' + (p >= 100 ? ' cheio' : '') + '"><i style="width:' + Math.max(p, 2) + '%"></i></div>') + '</div>';
    }

    async function carregarConta() {
        if (!$('#ct-plano')) $('#cta').innerHTML = '<div class="osso"><i></i><i></i><i></i></div>';
        const d = await api('/api/wa/conta');
        const c = d.conta, u = d.uso, sit = SITUACAO_CONTA[c.situacao] || [c.situacao, ''], souDono = d.papel === 'dono';
        const semTeto = c.plano === 'parceiro';
        let plano = '<section class="wa-painel wa-plano" id="ct-plano"><div class="entre"><div><p class="wa-rot">Plano ' + esc(c.plano_nome) + '</p><h2>' + esc(c.nome) + '</h2></div>' +
            (c.interna ? '' : '<span class="est ' + sit[1] + '">' + esc(sit[0]) + '</span>') + '</div><p class="fraco">' +
            (c.interna || semTeto ? '' : reais(c.limites.valor) + ' por mês') + (c.valido_ate ? (c.interna || semTeto ? '' : ' · ') + 'válido até ' + esc(dia(c.valido_ate)) : '') + '</p>' +
            '<div class="wa-medidas">' + medida('Números conectados', u.numeros, semTeto ? null : c.limites.numeros) +
            (c.interna ? '' : medida('Pessoas na equipe', u.usuarios, semTeto ? null : c.limites.usuarios)) + '</div>' +
            '<div class="wa-nums compacto"><div class="wa-num"><b>' + inteiro(u.enviadas) + '</b><span>enviadas no mês</span></div><div class="wa-num"><b>' + inteiro(u.recebidas) + '</b><span>recebidas no mês</span></div></div>';
        if (u.categorias.length) {
            plano += '<table><thead><tr><th>Tipo</th><th class="n">Enviadas</th><th class="n">Cobradas pela Meta</th></tr></thead><tbody>' +
                u.categorias.map((x) => '<tr><td>' + esc(NOME_CATEGORIA[x.categoria] || x.categoria) + '</td><td class="n">' + inteiro(x.enviadas) + '</td><td class="n">' + inteiro(x.cobradas) + '</td></tr>').join('') + '</tbody></table>';
        }
        if (!c.interna) plano += '<p class="wa-dica">A Meta cobra as mensagens direto no cartão da conta do WhatsApp. Isso não entra na assinatura.</p>';
        if (c.link_pagamento && souDono) plano += '<a class="b vai" target="_blank" rel="noopener" href="' + esc(c.link_pagamento) + '">' + ic('credit-card', 'p') + 'Pagar a assinatura' + ic('external-link', 'p') + '</a>';
        plano += '</section>';
        if (d.planos) {
            plano += '<section class="wa-painel"><h3>Planos</h3><div class="wa-planos">' + d.planos.filter((p) => p.chave !== 'teste').map((p) =>
                '<div class="wa-plano-c' + (p.chave === c.plano ? ' on' : '') + '"><b>' + esc(p.nome) + '</b>' + (p.chave === c.plano ? '<span class="wa-etq ok">o seu</span>' : '') +
                '<p class="wa-grande">' + reais(p.valor) + '<small>por mês</small></p><ul><li>' + (p.numeros == null ? 'Números sem limite' : inteiro(p.numeros) + (p.numeros === 1 ? ' número' : ' números')) + '</li><li>' +
                (p.usuarios == null ? 'Pessoas sem limite' : inteiro(p.usuarios) + ' pessoas na equipe') + '</li></ul></div>').join('') + '</div><p class="wa-dica">Para mudar de plano, fale com o suporte.</p></section>';
        }
        if (d.pagamentos && d.pagamentos.length) {
            plano += '<section class="wa-painel"><h3>Últimos pagamentos</h3><table><tbody>' +
                d.pagamentos.map((p) => '<tr><td>' + esc(dia(p.criado_em)) + '</td><td class="n">' + reais(p.valor) + '</td><td class="fraco">válido até ' + esc(dia(p.valido_ate)) + '</td></tr>').join('') + '</tbody></table></section>';
        }
        let lado = '';
        if (d.equipe) {
            E.eu = d.eu;
            lado += '<section class="wa-painel"><h3>Equipe</h3><p class="wa-dica">Cada pessoa entra com o próprio e-mail e senha. Atendente só conversa; dono também dispara, conecta número e mexe na equipe.</p>' +
                '<div id="ct-equipe"></div><form id="ct-convidar" class="wa-convidar"><label class="wa-campo">E-mail da pessoa<input type="email" id="ct-email" required placeholder="pessoa@empresa.com"></label>' +
                '<label class="wa-campo">Pode<select id="ct-papel"><option value="atendente">Atender as conversas</option><option value="dono">Tudo (dono)</option></select></label>' +
                '<button class="b vai" type="submit">' + ic('plus', 'p') + 'Gerar convite</button></form><p class="wa-erro" id="ct-erro-equipe" role="alert"></p></section>';
        }
        if (!E.estado.da_casa) {
            lado += '<section class="wa-painel"><h3>Senha e acesso</h3><form id="ct-senha" autocomplete="off">' +
                '<label class="wa-campo">Senha atual<input type="password" id="ct-senha-atual" autocomplete="current-password" required></label>' +
                '<label class="wa-campo">Senha nova<input type="password" id="ct-senha-nova" autocomplete="new-password" minlength="10" required><small>Mínimo de 10 caracteres. Trocar a senha encerra o acesso nos outros aparelhos.</small></label>' +
                '<div class="linha"><button class="b vai" type="submit">Trocar senha</button><button class="b" type="button" data-acao="encerrar-sessoes">Sair dos outros aparelhos</button></div>' +
                '<p class="wa-erro" id="ct-erro-senha" role="alert"></p></form>' +
                (CLIENTE ? '<p class="wa-dica">Perdeu a senha ou o celular do código? Fale com o suporte: geramos um link novo de acesso.</p><a class="b leve" href="/logout">' + ic('log-out', 'p') + 'Sair</a>' : '') + '</section>';
        }
        $('#cta').innerHTML = '<div class="topo"><h2>Conta</h2></div><div class="wa-editor' + (lado ? '' : ' so') + '"><div>' + plano + '</div>' + (lado ? '<aside>' + lado + '</aside>' : '') + '</div>';
        if (d.equipe) desenharEquipe(d.equipe);
    }

    function desenharEquipe(eq) {
        const linha = (email, sub, botao) => '<li>' + avatar({ nome: email, id: email }) + '<div><b>' + esc(email) + '</b><small>' + sub + '</small></div>' + botao + '</li>';
        $('#ct-equipe').innerHTML = '<ul class="wa-pessoas">' +
            eq.membros.map((m) => linha(m.email, m.papel === 'dono' ? 'Dono' : 'Atendente', m.user_id === E.eu ? '<span class="wa-etq">você</span>' :
                '<button type="button" class="b leve perigo" data-acao="remover-membro" data-id="' + esc(m.user_id) + '" data-email="' + esc(m.email) + '">Remover</button>')).join('') +
            eq.convites.map((c) => linha(c.email, 'Convite em aberto até ' + esc(dia(c.expira_em)),
                '<button type="button" class="b leve" data-acao="cancelar-convite" data-id="' + esc(c.id) + '">Cancelar convite</button>')).join('') + '</ul>';
    }

    async function convidar(ev) {
        ev.preventDefault();
        erro('ct-erro-equipe');
        const botao = $('button[type="submit"]', ev.target), email = $('#ct-email').value.trim();
        ocupado(botao, true);
        try {
            const r = await api('/api/wa/equipe/convidar', { email: email, papel: $('#ct-papel').value });
            $('#ct-email').value = '';
            desenharEquipe(r.equipe);
            abrirJanela('<h2>Convite pronto</h2><p>Mande este link para <b>' + esc(email) + '</b>. Vale 7 dias e <b>só aparece agora</b>: nós não enviamos e-mail.</p>' +
                '<div class="wa-link"><input id="ct-link-valor" readonly value="' + esc(r.link) + '" aria-label="Link do convite"><button type="button" class="b vai" data-acao="copiar" data-texto="' + esc(r.link) + '" data-aviso="Link copiado." data-foco>' + ic('copy', 'p') + 'Copiar</button></div>' +
                '<div class="pe"><button type="button" class="b leve" data-acao="fechar-janela">Já copiei</button></div>', 560);
        } catch (e) { erro('ct-erro-equipe', e); }
        ocupado(botao, false);
    }

    async function trocarSenha(ev) {
        ev.preventDefault();
        erro('ct-erro-senha');
        const botao = $('button[type="submit"]', ev.target);
        ocupado(botao, true);
        try {
            await api('/auth/change-password', { current_password: $('#ct-senha-atual').value, new_password: $('#ct-senha-nova').value });
            ev.target.reset();
            avisar('Senha trocada.');
        } catch (e) { erro('ct-erro-senha', e); }
        ocupado(botao, false);
    }

    // ── Eventos ─────────────────────────────────────────────────────────────

    const recarregarFio = async () => { E.assinatura = ''; await abrirConversa(E.contato.id, true); carregarConversas().catch(() => {}); };

    const ACOES = {
        'ir': (el) => abrirAba(el.dataset.aba),
        'fechar-erro': limparErro,
        'fechar-janela': () => fecharJanela(),
        'confirmar-janela': () => fecharJanela(true),
        'copiar': (el) => copiar(el.dataset.texto, el.dataset.aviso),
        'sair-suporte': async () => { await api('/api/wa/clientes/sair', {}); location.href = raiz.dataset.clientes; },

        'abrir-conversa': (el) => abrirConversa(el.dataset.id),
        'nova-conversa': novaConversa,
        'filtrar': (el) => { E.filtro = el.dataset.filtro; desenharLista(); },
        'voltar-lista': () => { E.contato = null; E.assinatura = ''; desenharFioVazio(); desenharLista(); },
        'ficha': () => {
            if (telaLarga()) { E.ficha = !E.ficha; guardar('wa-ficha', E.ficha ? '1' : '0'); } else E.fichaMovel = !E.fichaMovel;
            if (E.fio) desenharFicha(E.fio);
        },
        'descer': () => { const c = $('#wa-msgs'); c.scrollTop = c.scrollHeight; $('#wa-desce').hidden = true; },
        'enviar-texto': enviarTexto,
        'abrir-modelo': abrirModeloNaConversa,
        'enviar-modelo': enviarModelo,
        'ia-estado': async (el) => { await api('/api/wa/conversas/' + encodeURIComponent(E.contato.id) + '/ia', { estado: el.dataset.estado }); await recarregarFio(); },
        'ia-usar': () => { const campo = $('#wa-texto'); campo.value = E.rascunho; ajustarAltura(); campo.focus(); },
        'ia-descartar': async () => { await api('/api/wa/conversas/' + encodeURIComponent(E.contato.id) + '/ia', { descartar: true }); await recarregarFio(); },

        'sincronizar-modelos': async (el) => {
            ocupado(el, true);
            try { E.modelos = (await api('/api/wa/modelos/sincronizar', {})).modelos; E.modelosOk = true; desenharModelos(); avisar('Modelos atualizados com a Meta.'); }
            finally { ocupado(el, false); }
        },
        'filtrar-modelos': (el) => { E.filtroMod = el.dataset.filtro; desenharModelos(); },
        'novo-modelo': novoModelo,
        'voltar-modelos': () => { E.visMod = 'lista'; desenharModelos(); },
        'inserir-variavel': () => {
            const campo = $('#m-corpo'), n = (variaveis(campo.value).pop() || 0) + 1, i = campo.selectionStart;
            campo.setRangeText('{{' + n + '}}', i, campo.selectionEnd, 'end');
            campo.focus();
            previaDoNovoModelo();
        },
        'mais-botao': () => {
            $('#m-botoes').insertAdjacentHTML('beforeend', '<div class="wa-bt"><input data-bt="texto" maxlength="25" placeholder="Texto do botão" aria-label="Texto do botão">' +
                '<input data-bt="url" type="url" placeholder="Link (opcional): https://…" aria-label="Link do botão, opcional"><button type="button" class="b ico leve" data-acao="tirar-botao" aria-label="Tirar este botão">' + ic('x', 'p') + '</button></div>');
            $('#m-botoes .wa-bt:last-child input').focus();
            previaDoNovoModelo();
        },
        'tirar-botao': (el) => { el.closest('.wa-bt').remove(); previaDoNovoModelo(); },
        'disparar-modelo': (el) => novoDisparo(el.dataset.id),

        'novo-disparo': () => novoDisparo(),
        'subir-lista': abrirSubida,
        'abrir-lista': async (el) => desenharUmaLista((await api('/api/wa/listas/' + encodeURIComponent(el.dataset.id))).lista),
        'voltar-listas': () => { E.visLis = 'lista'; E.lista = null; desenharListas(); },
        'disparar-lista': (el) => novoDisparo(null, el.dataset.id),
        'apagar-lista': async () => {
            const l = E.lista;
            if (!l || !await confirmar('Apagar a lista "' + l.nome + '"?', 'A lista some daqui e não dá para desfazer. Disparos já montados com ela continuam como estão.', 'Apagar lista', true)) return;
            E.listas = (await api('/api/wa/listas/' + encodeURIComponent(l.id) + '/remover', {})).listas;
            E.visLis = 'lista';
            E.lista = null;
            desenharListas();
            avisar('Lista apagada.');
        },
        'voltar-disparos': async () => { E.visDis = 'lista'; E.disparo = null; await carregarDisparos(); desenharListaDisparos(); },
        'abrir-disparo': (el) => abrirDisparo(el.dataset.id),
        'origem': (el) => {
            $$('#d-origem button').forEach((b) => b.classList.toggle('on', b === el));
            $('#d-crm').hidden = el.dataset.origem !== 'crm';
            $('#d-salva').hidden = el.dataset.origem !== 'salva';
            $('#d-lista-campo').hidden = el.dataset.origem !== 'lista';
            E.publico = null;
            contarPublico();
        },
        'passo-volta': () => { E.passo = Math.max(1, E.passo - 1); mostrarPasso(); },
        'disparo-teste': (el) => acaoDoDisparo('teste', el),
        'disparo-iniciar': (el) => acaoDoDisparo('iniciar', el),
        'disparo-pausar': (el) => acaoDoDisparo('pausar', el),
        'disparo-cancelar': (el) => acaoDoDisparo('cancelar', el),

        'conferir-token': (el) => conferirToken(el),
        'conferir-salvo': (el) => conferirToken(el, true),
        'ver-situacao': (el) => {
            erro('c-erro-conta');
            const caixa = el.closest('[data-conta]');
            $('[data-situacao]', caixa).innerHTML = '<div class="osso"><i></i><i></i></div>';
            return carregarSituacao(caixa.dataset.conta);
        },
        'salvar-conexao': salvarConexao,
        'ligar-webhook': (el) => acaoDaConta('ligar-webhook', el),
        'alternar-conta': (el) => acaoDaConta('alternar-conta', el),

        'ia-trocar-chave': () => desenharChaveIA(true),
        'ia-cancelar-troca': () => desenharChaveIA(),
        'ia-remover-chave': async () => {
            if (!await confirmar('Remover a chave da IA?', 'O agente deste número é desligado e para de responder. A base de conhecimento continua guardada.', 'Remover chave', true)) return;
            try { await api('/api/wa/ia/chave/remover', {}); E.iaModelos = null; await carregarIA(); }
            catch (e) { erro('ia-erro-modelo', e); }
        },
        'ia-remover-base': async (el) => {
            if (!await confirmar('Remover "' + el.dataset.titulo + '"?', 'A IA deixa de usar este texto nas respostas.', 'Remover', true)) return;
            try { E.ia.conhecimento = (await api('/api/wa/ia/conhecimento/' + encodeURIComponent(el.dataset.id) + '/remover', {})).conhecimento; desenharBaseIA(); desenharProntoIA(); }
            catch (e) { erro('ia-erro-base', e); }
        },
        'ia-teste-zerar': () => { E.iaTeste = []; erro('ia-erro-teste'); desenharTesteIA(); },

        'remover-membro': async (el) => {
            if (!await confirmar('Remover ' + el.dataset.email + '?', 'A pessoa perde o acesso na hora. As conversas que ela atendeu continuam aqui.', 'Remover da equipe', true)) return;
            try { desenharEquipe((await api('/api/wa/equipe/' + encodeURIComponent(el.dataset.id) + '/remover', {})).equipe); }
            catch (e) { erro('ct-erro-equipe', e); }
        },
        'cancelar-convite': async (el) => {
            try { desenharEquipe((await api('/api/wa/equipe/convite/' + encodeURIComponent(el.dataset.id) + '/cancelar', {})).equipe); }
            catch (e) { erro('ct-erro-equipe', e); }
        },
        'encerrar-sessoes': async () => {
            try { await api('/auth/encerrar-sessoes', {}); avisar('Os outros aparelhos foram desconectados.'); }
            catch (e) { erro('ct-erro-senha', e); }
        },
    };

    function aoClicar(ev) {
        const aba = ev.target.closest('#wa-nav [data-aba]');
        if (aba) { abrirAba(aba.dataset.aba); return; }
        if (ev.target.classList && ev.target.classList.contains('wa-veu')) { fecharJanela(); return; }
        const el = ev.target.closest('[data-acao]');      // o mais de dentro: botão numa linha clicável ganha da linha
        if (!el || el.disabled || !ACOES[el.dataset.acao]) return;
        Promise.resolve().then(() => ACOES[el.dataset.acao](el)).catch(erroGeral);
    }
    raiz.addEventListener('click', aoClicar);
    cima.addEventListener('click', aoClicar);

    const ENVIOS = { 'm-form': criarModelo, 'd-form': seguirDisparo, 'ia-chave-form': salvarChaveIA, 'ia-agente-form': salvarAgenteIA,
                     'ia-base-form': adicionarBaseIA, 'ia-teste-form': testarIA, 'ct-convidar': convidar, 'ct-senha': trocarSenha };
    raiz.addEventListener('submit', (ev) => {
        const pin = ev.target.closest('[data-pin]');
        if (pin) { ev.preventDefault(); acaoDaConta('registrar-numero', $('button', pin), $('input', pin).value.trim()); return; }
        const f = ENVIOS[ev.target.id];
        if (f) Promise.resolve(f(ev)).catch(erroGeral);
    });

    raiz.addEventListener('input', (ev) => {
        const t = ev.target;
        if (t.id === 'wa-texto') ajustarAltura();
        else if (t.closest('#m-form')) previaDoNovoModelo();
        else if (t.closest('#d-variaveis')) previaDoDisparo();
        else if (t.id === 'd-lista') contarPublico();
        else if (t.closest('#ia-agente-form')) $('#ia-sujo').hidden = false;
    });
    raiz.addEventListener('change', (ev) => {
        const t = ev.target;
        if (t.id === 'wa-conta') {
            E.conta = t.value;
            guardar('wa-numero', E.conta);
            Object.assign(E, { contato: null, conversas: null, assinatura: '', modelos: [], modelosOk: false, disparo: null, custos: null, iaTeste: [], visMod: 'lista', visDis: 'lista', listas: null, visLis: 'lista' });
            abrirAba(E.aba);
        } else if (t.id === 'd-modelo') variaveisDoDisparo();
        else if (t.id === 'd-lista-salva') contarPublico();
        else if (t.closest('#d-etapas')) { E.publico = null; contarPublico(); }
        else if (t.id === 'ia-roteiro') resumoDoRoteiro();
        else if (t.id === 'ia-modelo') {
            erro('ia-erro-modelo');
            api('/api/wa/ia/modelo', { modelo: t.value }).then((r) => { E.ia.config = r.config; avisar('Modelo trocado.'); }).catch((e) => erro('ia-erro-modelo', e));
        } else if (t.dataset.troca === 'optout') {
            api('/api/wa/conversas/' + encodeURIComponent(E.contato.id) + '/optout', { saiu: !t.checked })
                .then(() => abrirConversa(E.contato.id, true)).catch((e) => { t.checked = !t.checked; erroGeral(e); });
        }
    });

    $('#wa-texto').addEventListener('keydown', (ev) => {
        if (ev.key === 'Enter' && !ev.shiftKey && !ev.isComposing) { ev.preventDefault(); enviarTexto(); }
    });
    $('#wa-msgs').addEventListener('scroll', () => {
        const c = $('#wa-msgs');
        if (c.scrollHeight - c.scrollTop - c.clientHeight < 90) $('#wa-desce').hidden = true;
    });
    let esperaBusca = null;
    $('#wa-busca').addEventListener('input', () => {
        clearTimeout(esperaBusca);
        esperaBusca = setTimeout(() => carregarConversas().catch(() => {}), 300);
    });
    document.addEventListener('keydown', (ev) => {
        if (ev.key === 'Escape' && janela) { ev.stopPropagation(); fecharJanela(); return; }
        if (ev.key === 'Enter' && ev.target.matches && ev.target.matches('tr[data-acao]')) { ev.target.click(); return; }
        const digitando = /^(INPUT|TEXTAREA|SELECT)$/.test(ev.target.tagName) || ev.target.isContentEditable;
        if (ev.key === '/' && !digitando && !janela && E.aba === 'conversas') { ev.preventDefault(); $('#wa-busca').focus(); }
    }, true);
    window.addEventListener('hashchange', () => {
        const alvo = location.hash.slice(1);
        if (window.closeAccountModal) window.closeAccountModal();       // fecha o menu no celular
        if (alvo && alvo !== E.aba) abrirAba(alvo, true);
    });

    // Atualização sozinha: só com a aba do navegador visível, para não gastar
    // requisição (e conexão de banco) com a tela esquecida aberta.
    function tique() {
        if (document.hidden || !E.conta || janela) return;
        if (E.aba === 'conversas') {
            carregarConversas().catch(() => {});
            if (E.contato) abrirConversa(E.contato.id, true).catch(() => {});
        } else if (E.aba === 'disparos' && E.visDis === 'detalhe' && E.disparo && E.disparo.status !== 'rascunho') {
            // Entrega, leitura e resposta continuam chegando depois que o envio termina.
            const id = E.disparo.id;
            api('/api/wa/disparos/' + encodeURIComponent(id)).then((d) => { if (E.visDis === 'detalhe' && E.disparo && E.disparo.id === id) desenharDisparo(d); }).catch(() => {});
        }
    }
    document.addEventListener('visibilitychange', () => { if (!document.hidden) tique(); });

    (async function iniciar() {
        try {
            await carregarEstado();
        } catch (e) {
            $('#aba-carregando').innerHTML = vazio('circle-alert', 'Não deu para abrir o WhatsApp', esc(e.message || String(e)), '<button type="button" class="b vai" onclick="location.reload()">Tentar de novo</button>');
            return;
        }
        const pedida = location.hash.slice(1);
        abrirAba(ABAS.indexOf(pedida) >= 0 ? pedida : (E.conta || !dono() ? 'conversas' : 'conexao'), true);
        E.relogio = setInterval(tique, 6000);
    })();
})();
