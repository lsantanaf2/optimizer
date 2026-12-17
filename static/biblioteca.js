/**
 * Subir criativos — vídeos e imagens do computador para a biblioteca de mídia.
 * Imagem segue o mesmo caminho; na Meta vai numa chamada só e volta com o hash.
 *
 * Duas filas em paralelo: o navegador manda pedaços para o servidor (um arquivo
 * à frente, no máximo) enquanto o servidor repassa à Meta um vídeo de cada vez.
 * Toda chamada pode ser repetida: queda de internet continua do mesmo ponto, e
 * 410 (o servidor reiniciou e perdeu o arquivo) recomeça só aquele vídeo.
 */
(() => {
    const API = '/api/subir-criativos';
    const PARTE = 4 * 1024 * 1024;
    const REGRAS = { PT: 11, ES: 12, EN: 32, FR: 15, DE: 33 };
    const EXT = /\.(mp4|mov|m4v|avi|mkv|webm)$/i;
    const EXT_IMG = /\.(jpe?g|png|gif|bmp|tiff?)$/i;
    const IMG_MAX = 30 * 1024 * 1024;
    const ESPERAS = [2, 4, 8, 15, 30, 30];      // s: cobre um deploy no meio do envio
    const FINAIS = ['enviado', 'pulado', 'falhou'];

    const $ = id => document.getElementById(id);
    const espera = s => new Promise(r => setTimeout(r, s * 1000));
    const mb = b => (b / 1048576).toFixed(1).replace('.', ',') + ' MB';

    let contas = [];
    let itens = [];                             // { arquivo, conta, manual, status, ... }
    let rodando = false;
    let parar = false;

    class Parado extends Error {}
    class Perdido extends Error {}              // 410
    class SemSessao extends Error {}            // 401

    // ── Servidor ────────────────────────────────────────────────────────────
    async function chamar(caminho, corpo, aoPausar) {
        const binario = corpo instanceof Blob;
        for (let n = 0; ;) {
            if (parar) throw new Parado();
            let r = null, d = {};
            try {
                r = await fetch(API + caminho, corpo === undefined ? {} : {
                    method: 'POST',
                    headers: { 'Content-Type': binario ? 'application/octet-stream' : 'application/json' },
                    body: binario ? corpo : JSON.stringify(corpo),
                });
                d = await r.json();
            } catch (_) {
                // sem rede, ou página de erro do nginx durante um deploy
                if (r && r.status === 413) throw new Error('O servidor recusou o tamanho da parte.');
                r = null;
            }
            if (r && r.ok) return d;
            if (r && r.status === 401) throw new SemSessao(d.error);
            if (r && r.status === 410) throw new Perdido();
            if (r && r.status === 409 && d.drive_desconectado) { driveFora(d.error); throw new SemSessao(d.error); }
            if (r && r.status === 429 && d.pausa) {
                await pausar(d.pausa, aoPausar);
                continue;
            }
            const passageiro = !r || r.status === 503;
            if (!passageiro || n >= ESPERAS.length) {
                throw new Error(d.error || 'Sem conexão com o servidor.');
            }
            await espera(ESPERAS[n++]);
        }
    }

    async function pausar(segundos, avisar) {
        const fim = Date.now() + (segundos + 2) * 1000;
        while (Date.now() < fim) {
            if (parar) throw new Parado();
            if (avisar) avisar(Math.max(1, Math.ceil((fim - Date.now()) / 60000)));
            await espera(Math.min(5, Math.max(0.2, (fim - Date.now()) / 1000)));
        }
    }

    // ── Contas e regras ─────────────────────────────────────────────────────
    const conta = id => contas.find(c => c.id === id);
    const rotulos = new Map();                  // texto do campo (minúsculo) → id

    // Nome repetido entre portfólios leva o número junto, para não confundir.
    const rotulo = c => c.nome + (contas.filter(x => x.nome === c.nome).length > 1 ? ` (${c.id})` : '');
    const idDe = campo => campo.dataset.id || '';

    function montarLista() {
        const ativas = contas.filter(c => c.ativa);
        $('contas-lista').replaceChildren(...ativas.map(c => new Option(rotulo(c))));
        rotulos.clear();
        ativas.forEach(c => rotulos.set(rotulo(c).toLowerCase(), c.id));
    }

    // Campo de conta: digita parte do nome e escolhe na lista que aparece.
    function campoConta(campo, valor, vazio, aoMudar) {
        const c = conta(valor);
        campo.setAttribute('list', 'contas-lista');
        campo.autocomplete = 'off';
        campo.placeholder = vazio;
        campo.value = c ? rotulo(c) : '';
        campo.dataset.id = c ? c.id : '';
        campo.classList.toggle('vazio', !campo.dataset.id);
        campo.oninput = () => {
            const id = rotulos.get(campo.value.trim().toLowerCase()) || '';
            campo.classList.toggle('vazio', !id);
            if (id !== campo.dataset.id) { campo.dataset.id = id; if (aoMudar) aoMudar(id); }
        };
        campo.onfocus = () => campo.select();
        return campo;
    }

    function contaDoNumero(numero) {
        const re = new RegExp('^\\s*CA\\s*0*' + numero + '(?!\\d)', 'i');
        const achadas = contas.filter(c => c.ativa && re.test(c.nome));
        return achadas.length === 1 ? achadas[0].id : '';   // duas com o mesmo número: a pessoa escolhe
    }

    function montarRegras() {
        $('regras').replaceChildren(...Object.entries(REGRAS).map(([sufixo, numero]) => {
            const campo = document.createElement('label');
            campo.className = 'sc-campo';
            campo.append(`Termina em -${sufixo} → CA${numero}`);
            const sel = document.createElement('input');
            sel.className = 'sc-sel';
            sel.id = 'regra-' + sufixo;
            campoConta(sel, contaDoNumero(numero), `CA${numero} não encontrada — digite`, () => distribuir());
            campo.append(sel);
            return campo;
        }));
    }

    function distribuir() {
        const separar = $('separar').checked;
        $('regras').hidden = !separar;
        $('conta').disabled = separar || rodando;
        for (const it of itens) {
            if (it.manual || FINAIS.includes(it.status)) continue;
            if (separar) {
                const m = it.arquivo.name.replace(/\.[^.]+$/, '').trim().match(/-([a-z]{2})$/i);
                const sel = m && $('regra-' + m[1].toUpperCase());
                it.conta = sel ? idDe(sel) : '';
            } else {
                it.conta = idDe($('conta'));
            }
        }
        desenhar();
    }

    // ── Lista ───────────────────────────────────────────────────────────────
    // `arquivos`: File do computador ou { name, size, drive } de uma pasta do Drive.
    function adicionar(arquivos) {
        if (rodando) return;
        let recusados = 0, grandes = 0, repetidos = 0;
        for (const arquivo of arquivos) {
            // Vale pela extensão, seja qual for a área onde o arquivo caiu.
            const tipo = EXT.test(arquivo.name) ? 'video' : EXT_IMG.test(arquivo.name) ? 'imagem' : null;
            if (!tipo || !arquivo.size) { recusados++; continue; }
            if (tipo === 'imagem' && arquivo.size > IMG_MAX) { grandes++; continue; }
            if (itens.some(i => i.arquivo.name.toLowerCase() === arquivo.name.toLowerCase())) { repetidos++; continue; }
            itens.push({ arquivo, tipo, drive: arquivo.drive || null, conta: '', manual: false,
                status: 'espera', recebido: 0, enviado: 0 });
        }
        if (recusados) mostrarToast(`${recusados} arquivo(s) ignorado(s): formato não aceito (vídeo ou JPG, PNG, GIF, BMP, TIFF)`);
        else if (grandes) mostrarToast(`${grandes} imagem(ns) ignorada(s): maiores que 30 MB`);
        else if (repetidos) mostrarToast(`${repetidos} arquivo(s) já estavam na lista`);
        distribuir();
    }

    function desenhar() {
        // Na prévia, agrupado por conta; sem conta vem primeiro para ser visto.
        if (!rodando) {
            const ordem = i => i.conta ? '1' + (conta(i.conta)?.nome || '') : '0';
            itens.sort((a, b) => ordem(a).localeCompare(ordem(b), 'pt-BR', { numeric: true })
                || a.arquivo.name.localeCompare(b.arquivo.name, 'pt-BR', { numeric: true }));
        }
        $('lista').replaceChildren(...itens.map(linha));
        itens.forEach(pintar);

        const fila = itens.filter(i => !FINAIS.includes(i.status));
        const prontos = fila.filter(i => i.conta);
        const semConta = fila.length - prontos.length;
        const nContas = new Set(prontos.map(i => i.conta)).size;
        $('card-lista').hidden = !itens.length;
        const nImg = itens.filter(i => i.tipo === 'imagem').length;
        const partes = [];
        if (itens.length - nImg) partes.push(`${itens.length - nImg} vídeo(s)`);
        if (nImg) partes.push(`${nImg} imagem(ns)`);
        $('resumo').textContent = `${partes.join(' · ')} · ${mb(itens.reduce((s, i) => s + i.arquivo.size, 0))}`;
        $('aviso-envio').textContent = semConta && !rodando
            ? `${semConta} arquivo(s) sem conta de destino: escolha a conta na linha ou eles não serão enviados.` : '';
        $('enviar').textContent = rodando ? 'Enviando… deixe esta aba aberta'
            : `Enviar ${prontos.length} arquivo(s) para ${nContas} conta(s)`;
        $('enviar').disabled = rodando || !prontos.length;
        $('parar').hidden = !rodando;
        $('limpar').hidden = rodando;
        $('drop').classList.toggle('travado', rodando);
        $('drop-img').classList.toggle('travado', rodando);
        $('arquivos').disabled = rodando;
        $('imagens').disabled = rodando;
        $('separar').disabled = rodando;
        $('conta').disabled = rodando || $('separar').checked;
        $('regras').querySelectorAll('input').forEach(s => { s.disabled = rodando; });
    }

    function linha(it) {
        const tr = document.createElement('tr');
        const nome = tr.insertCell();
        nome.className = 'sc-nome';
        nome.textContent = it.arquivo.name;
        tr.insertCell().textContent = mb(it.arquivo.size);

        const sel = document.createElement('input');
        sel.className = 'sc-sel';
        sel.setAttribute('aria-label', 'Conta de ' + it.arquivo.name);
        campoConta(sel, it.conta, 'Sem conta — digite', id => { it.conta = id; it.manual = !!id; desenhar(); });
        sel.disabled = rodando || FINAIS.includes(it.status);
        tr.insertCell().append(sel);

        const andamento = tr.insertCell();
        const barra = document.createElement('div');
        barra.className = 'sc-barra';
        barra.setAttribute('role', 'progressbar');
        it.elVps = document.createElement('i');
        it.elVps.className = 'vps';
        it.elMeta = document.createElement('i');
        it.elMeta.className = 'meta';
        barra.append(it.elVps, it.elMeta);
        it.elBarra = barra;
        it.elStatus = document.createElement('div');
        andamento.append(barra, it.elStatus);

        const acao = tr.insertCell();
        if (!rodando && !FINAIS.includes(it.status)) {
            const x = document.createElement('button');
            x.type = 'button';
            x.className = 'sc-x';
            x.textContent = '×';
            x.setAttribute('aria-label', 'Tirar da lista: ' + it.arquivo.name);
            x.onclick = () => { itens = itens.filter(i => i !== it); desenhar(); };
            acao.append(x);
        }
        return tr;
    }

    function pintar(it) {
        const pct = b => Math.min(100, b / it.arquivo.size * 100);
        const p = Math.floor(pct(it.enviado));
        it.elVps.style.width = pct(it.recebido) + '%';
        it.elMeta.style.width = pct(it.enviado) + '%';
        it.elBarra.setAttribute('aria-valuenow', p);
        it.elStatus.className = 'sc-st ' + (it.aviso ? 'pausa' : it.status);
        it.elStatus.textContent = it.aviso || {
            espera: it.recebido ? `Na fila · ${Math.floor(pct(it.recebido))}% no servidor` : 'Aguardando',
            enviando: it.tipo === 'imagem' ? (it.recebido < it.arquivo.size ? 'Chegando ao servidor…' : 'Enviando para a Meta…')
                : it.enviado >= it.arquivo.size ? 'Finalizando na Meta…' : `Enviando ${p}%`,
            enviado: 'Enviado',
            pulado: 'Pulado: já existe na conta',
            falhou: 'Falhou: ' + it.erro,
        }[it.status];
    }

    const avisoDePausa = it => min => { it.aviso = `A Meta pediu uma pausa. Continua sozinho em ~${min} min`; pintar(it); };

    // ── Envio ───────────────────────────────────────────────────────────────
    async function conferir(lista) {
        // Uma conta por vez. Sem conseguir conferir, a conta não é enviada.
        for (const id of new Set(lista.map(i => i.conta))) {
            const daConta = lista.filter(i => i.conta === id);
            daConta.forEach(i => { i.aviso = 'Conferindo se já existe…'; pintar(i); });
            try {
                const { existentes } = await chamar('/existentes',
                    { conta: id, nomes: daConta.map(i => i.arquivo.name) },
                    min => daConta.forEach(i => avisoDePausa(i)(min)));
                for (const i of daConta) {
                    if (existentes[i.arquivo.name]) { i.status = 'pulado'; i.videoId = existentes[i.arquivo.name]; }
                }
            } catch (e) {
                if (e instanceof Parado || e instanceof SemSessao) throw e;
                daConta.forEach(i => { i.status = 'falhou'; i.erro = 'não deu para conferir a conta. ' + e.message; });
            } finally {
                daConta.forEach(i => { i.aviso = ''; pintar(i); });
            }
        }
    }

    async function estagiar(it) {
        if (it.drive) return estagiarDoDrive(it);
        const { envio } = await chamar('/iniciar', { conta: it.conta, nome: it.arquivo.name, tamanho: it.arquivo.size });
        it.envio = envio;
        while (it.recebido < it.arquivo.size) {
            const pedaco = it.arquivo.slice(it.recebido, it.recebido + PARTE);
            const r = await chamar(`/${envio}/parte?inicio=${it.recebido}`, pedaco);
            it.recebido = r.recebido;
            pintar(it);
        }
    }

    // Do Drive: a VPS puxa direto do Google, um trecho por chamada.
    async function estagiarDoDrive(it) {
        const r0 = await chamar('/iniciar', { conta: it.conta, drive_id: it.drive });
        if (r0.tamanho !== it.arquivo.size) throw new Error('o arquivo mudou no Drive. Abra a pasta de novo.');
        it.envio = r0.envio;
        while (it.recebido < it.arquivo.size) {
            const r = await chamar(`/${it.envio}/drive`, {});
            it.recebido = r.recebido;
            pintar(it);
        }
    }

    function comecarEstagio(it) {
        if (it.estagio) return;
        it.recebido = 0;
        it.envio = null;
        it.erroEstagio = null;
        it.estagio = estagiar(it).catch(e => { it.erroEstagio = e; });
    }

    async function enviarUm(it, proximo) {
        it.status = 'enviando';
        pintar(it);
        comecarEstagio(it);
        // Assim que este terminar de subir ao servidor, o próximo já começa.
        it.estagio.then(() => { if (proximo && rodando && !parar && !it.erroEstagio) comecarEstagio(proximo); });
        while (true) {
            if (it.erroEstagio) throw it.erroEstagio;
            if (!it.envio) { await espera(0.2); if (parar) throw new Parado(); continue; }
            const r = await chamar(`/${it.envio}/avancar`, {});
            if (r.ocupado) { await espera(2); continue; }
            it.enviado = r.enviado;
            it.aviso = '';
            if (r.video_id) { it.videoId = r.video_id; it.status = 'enviado'; pintar(it); return; }
            pintar(it);
            if (r.pausa) { await pausar(r.pausa, avisoDePausa(it)); it.aviso = ''; }
        }
    }

    async function enviarComRecomeco(it, proximo) {
        for (let n = 0; ; n++) {
            try {
                return await enviarUm(it, proximo);
            } catch (e) {
                if (!(e instanceof Perdido) || n >= 2) throw e;
                // O servidor reiniciou. Antes de recomeçar, vê se o vídeo chegou a entrar.
                await it.estagio;
                it.estagio = null;
                it.enviado = 0;
                await conferir([it]);
                if (it.status === 'pulado') { it.status = 'enviado'; it.enviado = it.arquivo.size; pintar(it); return; }
                if (it.status === 'falhou') return;
            }
        }
    }

    async function enviarTudo() {
        rodando = true;
        parar = false;
        $('card-fim').hidden = true;
        desenhar();
        const lista = itens.filter(i => i.conta && !FINAIS.includes(i.status));
        let fatal = null;
        try {
            await conferir(lista);
            const fila = lista.filter(i => i.status === 'espera');
            for (let n = 0; n < fila.length; n++) {
                try {
                    await enviarComRecomeco(fila[n], fila[n + 1]);
                } catch (e) {
                    if (e instanceof Parado || e instanceof SemSessao) throw e;
                    fila[n].status = 'falhou';
                    fila[n].erro = e instanceof Perdido ? 'o servidor reiniciou várias vezes' : e.message;
                    fila[n].aviso = '';
                    pintar(fila[n]);
                }
            }
        } catch (e) {
            fatal = e instanceof Parado ? 'envio interrompido' : e.message;
            parar = true;                       // encerra também a fila do navegador
        }
        for (const i of lista) {
            if (!FINAIS.includes(i.status)) { i.status = 'falhou'; i.erro = fatal || 'não enviado'; }
            i.aviso = '';
            if (i.estagio) await i.estagio;
            i.estagio = null;
            if (i.envio && i.status === 'falhou') fetch(`${API}/${i.envio}/cancelar`, { method: 'POST' }).catch(() => {});
        }
        rodando = false;
        desenhar();
        resultado();
    }

    // ── Resultado ───────────────────────────────────────────────────────────
    function linhasDoResultado() {
        return itens.map(i => [
            conta(i.conta)?.nome || '—', i.arquivo.name, i.videoId || '—',
            FINAIS.includes(i.status) ? i.status : 'falhou',
            i.status === 'falhou' ? i.erro : FINAIS.includes(i.status) ? '' : 'sem conta de destino',
        ]);
    }

    function resultado() {
        const linhas = linhasDoResultado();
        $('fim').replaceChildren(...linhas.map(([c, nome, id, status, motivo]) => {
            const tr = document.createElement('tr');
            tr.insertCell().textContent = c;
            const n = tr.insertCell();
            n.className = 'sc-nome';
            n.textContent = nome;
            tr.insertCell().textContent = id;
            const s = document.createElement('span');
            s.className = 'sc-st ' + status;
            s.textContent = status + (motivo ? ': ' + motivo : '');
            tr.insertCell().append(s);
            return tr;
        }));
        const n = st => linhas.filter(l => l[3] === st).length;
        $('fim-titulo').textContent = `${n('enviado')} enviado(s) · ${n('pulado')} pulado(s) · ${n('falhou')} com falha`;
        $('repetir').hidden = !itens.some(i => i.status === 'falhou');
        $('card-fim').hidden = false;
        $('card-fim').scrollIntoView({ behavior: 'smooth' });
    }

    async function copiar() {
        const texto = [['Conta', 'Arquivo', 'ID do vídeo / hash da imagem', 'Status'],
            ...linhasDoResultado().map(([c, n, id, s, m]) => [c, n, id, m ? `${s}: ${m}` : s])]
            .map(l => l.join('\t')).join('\n');
        try {
            await navigator.clipboard.writeText(texto);
            mostrarToast('Tabela copiada');
        } catch (_) {
            mostrarToast('O navegador não deixou copiar');
        }
    }

    // ── Google Drive ────────────────────────────────────────────────────────
    let pastas = [];                            // [{ caminho, arquivos }]

    function driveFora(aviso) {
        $('card-drive').hidden = false;
        $('drive-fora').hidden = false;
        $('drive-dentro').hidden = true;
        $('drive-conta').hidden = true;
        $('aviso-drive').textContent = aviso || '';
    }

    function driveDentro(email) {
        $('card-drive').hidden = false;
        $('drive-fora').hidden = true;
        $('drive-dentro').hidden = false;
        $('drive-conta').hidden = false;
        $('drive-email').textContent = email ? 'Conectado como ' + email : 'Conectado';
    }

    async function abrirPasta(e) {
        e.preventDefault();
        const link = $('drive-link').value.trim();
        if (!link) return;
        $('aviso-drive').textContent = '';
        $('drive-pastas').replaceChildren();
        $('drive-acoes').hidden = true;
        $('drive-abrir').disabled = true;
        $('drive-abrir').textContent = 'Abrindo…';
        try {
            const r = await chamar('/drive/pasta?link=' + encodeURIComponent(link));
            const porCaminho = new Map();
            for (const f of r.arquivos) {
                if (!EXT.test(f.nome) && !EXT_IMG.test(f.nome)) continue;
                const c = f.caminho || '';
                if (!porCaminho.has(c)) porCaminho.set(c, []);
                porCaminho.get(c).push(f);
            }
            pastas = [...porCaminho].map(([caminho, arquivos]) => ({ caminho, arquivos }))
                .sort((a, b) => a.caminho.localeCompare(b.caminho, 'pt-BR', { numeric: true }));
            if (!pastas.length) {
                $('aviso-drive').textContent = `Nenhum vídeo ou imagem em "${r.nome}" nem nas subpastas.`;
                return;
            }
            $('drive-pastas').replaceChildren(...pastas.map((p, n) => {
                const linha = document.createElement('label');
                linha.className = 'sc-check sc-pasta';
                const cx = document.createElement('input');
                cx.type = 'checkbox';
                cx.dataset.n = n;
                cx.checked = pastas.length === 1;
                const nome = document.createElement('span');
                nome.textContent = [r.nome, ...(p.caminho ? p.caminho.split('/') : [])].join(' / ');
                nome.style.flex = '1';
                const nv = p.arquivos.filter(f => EXT.test(f.nome)).length, ni = p.arquivos.length - nv;
                const info = document.createElement('span');
                info.className = 'info';
                info.textContent = [nv && `${nv} vídeo(s)`, ni && `${ni} imagem(ns)`].filter(Boolean).join(' · ')
                    + ' · ' + mb(p.arquivos.reduce((s, f) => s + f.tamanho, 0));
                linha.append(cx, nome, info);
                return linha;
            }));
            $('drive-acoes').hidden = false;
        } catch (err) {
            if (!(err instanceof SemSessao)) $('aviso-drive').textContent = err.message;
        } finally {
            $('drive-abrir').disabled = false;
            $('drive-abrir').textContent = 'Abrir pasta';
        }
    }

    function adicionarDoDrive() {
        const marcadas = [...$('drive-pastas').querySelectorAll('input:checked')].map(c => pastas[c.dataset.n]);
        if (!marcadas.length) { mostrarToast('Marque pelo menos uma pasta'); return; }
        adicionar(marcadas.flatMap(p => p.arquivos.map(f => ({ name: f.nome, size: f.tamanho, drive: f.id }))));
        $('card-lista').scrollIntoView({ behavior: 'smooth' });
    }

    // ── Eventos ─────────────────────────────────────────────────────────────
    for (const id of ['arquivos', 'imagens']) {
        $(id).onchange = e => { adicionar([...e.target.files]); e.target.value = ''; };
    }
    for (const ev of ['dragover', 'drop']) window.addEventListener(ev, e => e.preventDefault());
    for (const drop of [$('drop'), $('drop-img')]) {
        drop.addEventListener('dragover', () => drop.classList.add('sobre'));
        drop.addEventListener('dragleave', () => drop.classList.remove('sobre'));
        drop.addEventListener('drop', e => { drop.classList.remove('sobre'); adicionar([...e.dataTransfer.files]); });
    }
    $('separar').onchange = distribuir;
    $('enviar').onclick = enviarTudo;
    $('parar').onclick = () => { parar = true; $('parar').hidden = true; };
    $('limpar').onclick = () => { itens = []; $('card-fim').hidden = true; desenhar(); };
    $('copiar').onclick = copiar;
    $('drive-form').onsubmit = abrirPasta;
    $('drive-adicionar').onclick = adicionarDoDrive;
    $('drive-todas').onclick = () => $('drive-pastas').querySelectorAll('input').forEach(c => { c.checked = true; });
    $('drive-sair').onclick = async () => {
        if (rodando) { mostrarToast('Espere o envio terminar'); return; }
        await chamar('/drive/desconectar', {}).catch(() => {});
        pastas = [];
        $('drive-pastas').replaceChildren();
        $('drive-acoes').hidden = true;
        driveFora();
    };
    $('repetir').onclick = () => {
        for (const i of itens) {
            if (i.status === 'falhou') Object.assign(i, { status: 'espera', erro: '', recebido: 0, enviado: 0, envio: null });
        }
        enviarTudo();
    };
    window.addEventListener('beforeunload', e => { if (rodando) { e.preventDefault(); e.returnValue = ''; } });

;(async () => {
        const volta = new URLSearchParams(location.search).get('drive');
        if (volta) history.replaceState(null, '', location.pathname);
        try {
            const d = await chamar('/drive');
            if (d.configurado) d.conectado ? driveDentro(d.email) : driveFora();
            if (volta === 'conectado') mostrarToast('Google Drive conectado');
            if (volta === 'cancelado') $('aviso-drive').textContent = 'A conexão com o Google foi cancelada.';
        } catch (_) { /* sem Drive, o resto da página segue */ }
    })();

    (async () => {
        try {
            contas = (await chamar('/contas')).contas
                .sort((a, b) => a.nome.localeCompare(b.nome, 'pt-BR', { numeric: true }));
            montarLista();
            campoConta($('conta'), '', 'Digite o nome da conta', () => distribuir());
            $('conta').classList.remove('vazio');
            montarRegras();
        } catch (e) {
            $('conta').placeholder = 'Não carregou';
            $('aviso-contas').textContent = 'Não deu para carregar as contas. ' + e.message;
        }
        distribuir();
    })();
})();
