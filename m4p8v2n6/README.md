# Bundle Portátil (`m4p8v2n6`)

Pacote portátil contendo os arquivos do projeto compactados em `json+gzip+base64` com validação de integridade SHA-256 byte a byte.

## Arquivos

- `bundle.txt` — payload completo (1 arquivo, `44.6 KB`)
- `unpack.mjs` — script Node.js (zero dependências externas) para recriar os arquivos

## Como extrair em outra máquina

Requer **Node.js 18+**.

1. Baixe ou copie e cole os arquivos `bundle.txt` e `unpack.mjs` na mesma pasta.
2. Execute:

```bash
node unpack.mjs
```

Por padrão, extrai em `./m4p8v2n6`. Opções disponíveis:

```bash
# Extrair em uma pasta específica
node unpack.mjs ./minha-pasta

# Sobrescrever uma pasta existente
node unpack.mjs ./m4p8v2n6 --force

# Apenas validar integridade e listar arquivos sem gravar em disco
node unpack.mjs --dry-run
```
