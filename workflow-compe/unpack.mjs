import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { dirname, isAbsolute, join, normalize, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";

const SCRIPT_DIR = dirname(fileURLToPath(import.meta.url));
const DEFAULT_BUNDLE = join(SCRIPT_DIR, "workflow-compe.bundle.txt");
const DEFAULT_TARGET = resolve(process.cwd(), "workflow-compe");

function parseArgs(argv) {
  let bundlePath = DEFAULT_BUNDLE;
  let targetDir = DEFAULT_TARGET;
  let force = false;
  let dryRun = false;

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--bundle" || arg === "-b") {
      bundlePath = resolve(argv[++i]);
    } else if (arg === "--target" || arg === "-t") {
      targetDir = resolve(argv[++i]);
    } else if (arg === "--force" || arg === "-f") {
      force = true;
    } else if (arg === "--dry-run") {
      dryRun = true;
    } else if (arg === "--help" || arg === "-h") {
      console.log(
        `Uso: node unpack.mjs [pasta-destino] [--bundle <arquivo>] [--target <dir>] [--force] [--dry-run]\n\n` +
          `Exemplos:\n` +
          `  node unpack.mjs                       Extrai em ./workflow-compe\n` +
          `  node unpack.mjs ./meu-projeto         Extrai em ./meu-projeto\n` +
          `  node unpack.mjs ./workflow-compe -f   Sobrescreve arquivos existentes\n`
      );
      process.exit(0);
    } else if (!arg.startsWith("-")) {
      targetDir = resolve(arg);
    }
  }

  return { bundlePath, targetDir, force, dryRun };
}

function sha256(buf) {
  return createHash("sha256").update(buf).digest("hex");
}

function assertSafeRelativePath(relPath) {
  if (!relPath || isAbsolute(relPath)) {
    throw new Error(`Caminho inválido no bundle: "${relPath}"`);
  }
  const normalized = normalize(relPath).replaceAll("\\", "/");
  if (normalized === ".." || normalized.startsWith("../") || normalized.includes("/../")) {
    throw new Error(`Path traversal bloqueado: "${relPath}"`);
  }
}

function extractPayload(bundleText) {
  const beginMarker = "#---BEGIN-PAYLOAD---";
  const endMarker = "#---END-PAYLOAD---";
  const beginIdx = bundleText.indexOf(beginMarker);
  const endIdx = bundleText.indexOf(endMarker);

  if (beginIdx === -1 || endIdx === -1 || endIdx <= beginIdx) {
    throw new Error(
      "Marcadores #---BEGIN-PAYLOAD--- / #---END-PAYLOAD--- não encontrados. Verifique se o arquivo foi colado por completo."
    );
  }

  const header = bundleText.slice(0, beginIdx);
  const hashMatch = header.match(/^#\s*PAYLOAD_SHA256:\s*([a-f0-9]{64})/m);
  const expectedPayloadHash = hashMatch ? hashMatch[1] : null;

  const b64 = bundleText
    .slice(beginIdx + beginMarker.length, endIdx)
    .replace(/\s+/g, "");

  const compressed = Buffer.from(b64, "base64");
  const jsonBuf = gunzipSync(compressed);

  if (expectedPayloadHash) {
    const actualHash = sha256(jsonBuf);
    if (actualHash !== expectedPayloadHash) {
      throw new Error(
        `Falha de integridade do bundle! Esperado ${expectedPayloadHash}, obtido ${actualHash}.`
      );
    }
  }

  return JSON.parse(jsonBuf.toString("utf8"));
}

const { bundlePath, targetDir, force, dryRun } = parseArgs(process.argv.slice(2));

if (!existsSync(bundlePath)) {
  console.error(`Arquivo de bundle não encontrado: ${bundlePath}`);
  process.exit(1);
}

const bundleText = readFileSync(bundlePath, "utf8");
const manifest = extractPayload(bundleText);

if (!Array.isArray(manifest.files)) {
  throw new Error("Manifesto inválido: lista de arquivos ausente.");
}

if (dryRun) {
  console.log(`[dry-run] Bundle válido (${manifest.files.length} arquivos). Destino: ${targetDir}`);
  for (const file of manifest.files) {
    console.log(`  - ${file.path}`);
  }
  process.exit(0);
}

if (existsSync(targetDir) && readdirSync(targetDir).length > 0 && !force) {
  console.error(
    `O diretório de destino já existe e não está vazio: ${targetDir}\n` +
      `Use --force (-f) para sobrescrever ou informe outro diretório.`
  );
  process.exit(1);
}

const resolvedTarget = resolve(targetDir);
mkdirSync(resolvedTarget, { recursive: true });

let written = 0;
for (const entry of manifest.files) {
  assertSafeRelativePath(entry.path);
  const destPath = resolve(resolvedTarget, entry.path);
  if (!destPath.startsWith(resolvedTarget + sep)) {
    throw new Error(`Destino fora da pasta alvo bloqueado: ${destPath}`);
  }

  const buf =
    entry.encoding === "base64"
      ? Buffer.from(entry.content, "base64")
      : Buffer.from(entry.content, "utf8");

  if (entry.sha256 && sha256(buf) !== entry.sha256) {
    throw new Error(`Checksum inválido para o arquivo: ${entry.path}`);
  }

  mkdirSync(dirname(destPath), { recursive: true });
  writeFileSync(destPath, buf);
  written += 1;
}

console.log(`Extração concluída com sucesso!`);
console.log(`  Destino:  ${resolvedTarget}`);
console.log(`  Arquivos: ${written}/${manifest.files.length} (todos validados via SHA-256)`);
