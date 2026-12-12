"""
WhatsApp oficial (Cloud API da Meta): atendimento na janela de 24h, modelos
de mensagem e disparo em massa.

Feito para sair do Optimizer um dia e virar produto próprio. Por isso as
camadas não se misturam:

    cloud.py      fala com a Meta. Só `requests`. Sem banco, sem Flask.
    webhook.py    lê o que a Meta manda. Função pura: dicionário entra, lista sai.
    precos.py     tabela de preço por categoria e a conta do custo. Puro.
    portas.py     ÚNICO ponto que encosta no Optimizer (banco, cifra, APP_ID).
    esquema.py    as tabelas `wa_*`. Sem chave estrangeira para tabela de fora.
    core.py       contas, contatos, conversas, mensagens e modelos.
    disparo.py    campanhas: fila no banco, um envio por vez, retomável.
    crm_ponte.py  ÚNICO ponto que conhece o CRM. Sem ele o resto funciona igual.
    rotas.py      ÚNICO arquivo com Flask.

Levar para outro projeto = copiar a pasta, reescrever `portas.py` e trocar
(ou apagar) `crm_ponte.py`. Toda linha tem `conta_id`: mais de um número, ou
mais de um cliente, é só mais uma linha em `wa_contas`.
"""
