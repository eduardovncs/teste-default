---
name: refinar-demanda
description: Use quando uma demanda nova ou vaga precisa ser questionada até ficar pronta, antes de virar issue ou de ser marcada como Pronto no quadro.
---

# Refinar demanda

## Critério de pronto

Uma demanda está pronta quando tem os itens abaixo. A coluna da direita diz em quais tipos cada item é obrigatório.

| Item | O que é | Obrigatório em |
|---|---|---|
| **Problema** | O que está errado ou faltando, e para quem | todos |
| **Objetivo** | Como fica quando estiver resolvido | todos |
| **Critérios de aceite** | 2 a 4 itens verificáveis | projeto |
| **Fora de escopo** | O que explicitamente não entra | projeto |
| **Projeto** | Qual repositório | projeto |
| **Quem / com quem** | Quem pediu; quem precisa ser acionado | acionar-time |
| **Prazo** | Se houver | quando existir |

## Como perguntar

1. Leia o que já se sabe: o card, a conversa e o contexto do projeto (pergunte ao Tech Lead se precisar). **Não pergunte o que dá para descobrir.**
2. Liste o que falta pelo critério acima.
3. Pergunte **no máximo 3 itens por rodada**, os que mais travam primeiro.
4. Sempre que possível, **proponha a resposta** para o dono confirmar ou corrigir:
   - ruim: "Qual é o objetivo?"
   - bom: "Entendi que o objetivo é permitir X para o time Y. Confere?"
5. Pergunte sobre **o quê** e **por quê**. Se a dúvida for de **como** implementar, anote em "Dúvidas técnicas" e siga em frente: isso é para o refinamento dentro do projeto.
6. Se o dono disser "segue assim", aceite e registre o que ficou em aberto.

## Modelo de issue (tipo projeto)

```markdown
## Problema
<o que está errado ou faltando, e para quem>

## Objetivo
<como fica quando estiver resolvido>

## Critérios de aceite
- [ ] ...
- [ ] ...

## Fora de escopo
- ...

## Tarefas
- [ ] ... <!-- o Tech Lead anota skills/agentes por tarefa, se houver -->

## Dúvidas técnicas
- ... <!-- para o refinamento no projeto -->

## Contexto
Pedido por: <quem> · Origem: <Slack / reunião / e-mail ...>
```

Antes de criar no repositório, mostre o modelo preenchido e espere o ok.
