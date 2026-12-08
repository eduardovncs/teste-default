# Bundle Portátil (`k5m9t3q7`)

Pacote portátil contendo todos os arquivos do projeto compactados em `json+gzip+base64` com validação de integridade SHA-256 byte a byte.

## Arquivos

- `bundle.txt` — payload completo (15 arquivos, `30.7 KB`)
- `unpack.mjs` — script Node.js (zero dependências externas) para recriar toda a árvore de pastas e arquivos

## Como extrair em outra máquina

Requer **Node.js 18+**.

1. Baixe ou copie e cole os arquivos `bundle.txt` e `unpack.mjs` na mesma pasta.
2. Execute:

```bash
node unpack.mjs
```

Por padrão, extrai em `./v3`. Opções disponíveis:

```bash
# Extrair em uma pasta específica
node unpack.mjs ./minha-pasta

# Sobrescrever uma pasta existente
node unpack.mjs ./v3 --force

# Apenas validar integridade e listar arquivos sem gravar em disco
node unpack.mjs --dry-run
```
