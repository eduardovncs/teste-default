# workflow-compe (bundle portátil)

Pacote completo do projeto `workflow-compe` em apenas 2 arquivos para copiar e colar facilmente em outra máquina, preservando 100% dos arquivos byte-a-byte (incluindo indentação, encoding UTF-8 e quebras de linha) com validação SHA-256.

## Como restaurar na outra máquina

Pré-requisito: **Node.js >= 22** (sem dependências externas).

1. Copie e salve os dois arquivos desta pasta na mesma pasta local:
   - `unpack.mjs`
   - `workflow-compe.bundle.txt`
2. No terminal, dentro dessa pasta, rode:

```bash
node unpack.mjs
```

Isso vai criar a pasta `./workflow-compe` com todos os arquivos e subpastas originais validados via SHA-256.

### Opções úteis
- Escolher outra pasta de destino: `node unpack.mjs ./minha-pasta`
- Sobrescrever arquivos existentes: `node unpack.mjs ./workflow-compe --force`
- Apenas listar o conteúdo sem extrair: `node unpack.mjs --dry-run`

## Como atualizar este bundle no projeto original

No repositório original do `workflow-compe`:

```bash
npm run pack
```

Os arquivos atualizados serão gerados em `dist-bundle/`.