---
name: quadro-github
description: Use para ler ou alterar o quadro de tarefas no GitHub Projects (criar drafts, adicionar issues, mudar Status e campos, arquivar) via gh.
---

# Quadro no GitHub Projects

Projeto: **nº <NUMERO_DO_PROJETO>**, owner `@me`.

## IDs (preencher uma vez)

Rode `gh project field-list <NUMERO_DO_PROJETO> --owner "@me" --format json` e anote aqui:

- Project ID: `<PROJECT_ID>`
- Campo Status: `<STATUS_FIELD_ID>`. Opções: Entrada `<id>`, Refinando `<id>`, Pronto `<id>`, Em andamento `<id>`, Aguardando `<id>`, Feito `<id>`
- Campo Projeto: `<PROJETO_FIELD_ID>`. Opções: `<nome>` `<id>`, ...
- Campo Tipo: `<TIPO_FIELD_ID>`. Opções: pessoal `<id>`, projeto `<id>`, acionar-time `<id>`
- Campo Prioridade: `<PRIORIDADE_FIELD_ID>`. Opções: ...
- Campo Prazo (data): `<PRAZO_FIELD_ID>`

## Comandos

Listar o quadro:
```
gh project item-list <NUMERO_DO_PROJETO> --owner "@me" --format json --limit 200
```

Criar um draft (demanda nova ou tarefa pessoal):
```
gh project item-create <NUMERO_DO_PROJETO> --owner "@me" --title "..." --body "..." --format json
```

Criar uma issue num repositório (**só com o ok do dono**) e adicioná-la ao quadro:
```
gh issue create --repo <org>/<repo> --title "..." --body-file corpo.md
gh project item-add <NUMERO_DO_PROJETO> --owner "@me" --url <URL_DA_ISSUE> --format json
```

Mudar o Status (ou outro campo de seleção):
```
gh project item-edit --id <ITEM_ID> --project-id <PROJECT_ID> --field-id <STATUS_FIELD_ID> --single-select-option-id <OPCAO_ID>
```

Definir o Prazo:
```
gh project item-edit --id <ITEM_ID> --project-id <PROJECT_ID> --field-id <PRAZO_FIELD_ID> --date AAAA-MM-DD
```

Arquivar:
```
gh project item-archive <NUMERO_DO_PROJETO> --owner "@me" --id <ITEM_ID>
```

## Cuidados

- Sempre use `--format json` e leia o `id` retornado. Não chute IDs.
- Se um comando falhar por permissão, avise o dono. Pode ser preciso rodar `gh auth refresh -s project`.
- Antes de criar um item, confira se já existe um com o mesmo assunto, para não duplicar.
