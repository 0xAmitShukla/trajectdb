import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const htmlPath = path.resolve(__dirname, '..', 'index.html');
const html = fs.readFileSync(htmlPath, 'utf8');

function extractBlock(startMarker, endMarker) {
  const s = html.indexOf(startMarker);
  assert.notEqual(s, -1, `missing start marker: ${startMarker}`);
  const e = html.indexOf(endMarker, s);
  assert.notEqual(e, -1, `missing end marker: ${endMarker}`);
  return html.slice(s, e);
}

const jsonHelpers = extractBlock('const TDB_BIGINT_PREFIX =', 'async function apiFetch(');
const importHelpers = extractBlock('function parseImportRows(', "$('btn-run-import').onclick");
const csvHelper = extractBlock('function parseCsvRecords(', 'function parseImportRows(');

const sandbox = {};
vm.runInNewContext(
  `${jsonHelpers}\n${csvHelper}\n${importHelpers}\nthis.api = { parseJsonLossless, stringifyJsonLossless, parseImportRows, sqlLitForType };`,
  sandbox,
);
const { parseJsonLossless, stringifyJsonLossless, parseImportRows, sqlLitForType } = sandbox.api;

// 1. Query result parsing preserves Int64 values above 2^53 distinctly.
const rawResp = '{"columns":["a","b","neg","safe"],"rows":[[9007199254740992,9007199254740993,-9007199254740993,42]]}';
const parsed = parseJsonLossless(rawResp);
assert.equal(typeof parsed.rows[0][0], 'bigint');
assert.equal(typeof parsed.rows[0][1], 'bigint');
assert.equal(parsed.rows[0][0], 9007199254740992n);
assert.equal(parsed.rows[0][1], 9007199254740993n);
assert.equal(parsed.rows[0][2], -9007199254740993n);
assert.equal(parsed.rows[0][3], 42);
assert.notEqual(parsed.rows[0][0], parsed.rows[0][1]);

// 2. JSON export / inspector emits exact unquoted JSON integer literals.
const objs = [{ a: parsed.rows[0][0], b: parsed.rows[0][1], neg: parsed.rows[0][2], safe: parsed.rows[0][3] }];
const exportedJson = stringifyJsonLossless(objs, 2);
assert.match(exportedJson, /"a": 9007199254740992,/);
assert.match(exportedJson, /"b": 9007199254740993,/);
assert.match(exportedJson, /"neg": -9007199254740993,/);

// 3. JSON-array and NDJSON import preserve exact Int64 SQL literals.
const arrRows = parseImportRows('[{"id":9007199254740992},{"id":9007199254740993}]');
assert.equal(sqlLitForType(arrRows[0].id, 'Int64'), '9007199254740992');
assert.equal(sqlLitForType(arrRows[1].id, 'Int64'), '9007199254740993');

const ndjsonRows = parseImportRows('{"id":9007199254740992}\n{"id":9007199254740993}\n');
assert.equal(sqlLitForType(ndjsonRows[0].id, 'Int64'), '9007199254740992');
assert.equal(sqlLitForType(ndjsonRows[1].id, 'Int64'), '9007199254740993');

// 4. Strings containing big integer text stay strings (not coerced to BigInt).
const strResp = parseJsonLossless('{"s":"9007199254740993","f":1.5e20}');
assert.equal(typeof strResp.s, 'string');
assert.equal(strResp.s, '9007199254740993');
assert.equal(typeof strResp.f, 'number');

console.log('test_studio_int64_precision.mjs: PASS');
