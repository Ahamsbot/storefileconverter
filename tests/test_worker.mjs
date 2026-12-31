// node --test tests/test_worker.mjs   (Node 22.13+, uses the built-in SQLite)
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";

const read = (path) => readFileSync(new URL(path, import.meta.url), "utf8");
const source = read("../worker/worker.js");
const { default: worker } = await import(
  "data:text/javascript;base64," + Buffer.from(source).toString("base64"));

function env() {
  const db = new DatabaseSync(":memory:");
  db.exec(read("../worker/schema.sql"));
  const statement = (sql, args) => ({
    bind: (...values) => statement(sql, values),
    first: async () => db.prepare(sql).get(...args) ?? null,
  });
  return { db, DB: { prepare: (sql) => statement(sql, []) } };
}

const get = (e, path, method = "GET") =>
  worker.fetch(new Request("https://d.example.com" + path, { method }), e);

test("redirect, restoring, unknown and health", async () => {
  const e = env();
  assert.equal((await get(e, "/health")).status, 200);
  e.db.exec("INSERT INTO links VALUES ('abcDEF123456', 'pay_1-x', 1)");
  assert.equal((await get(e, "/go/abcDEF123456")).status, 503); // no active bot yet
  e.db.exec("INSERT INTO active VALUES (1, 'MyBot', 1)");
  const ok = await get(e, "/go/abcDEF123456");
  assert.equal(ok.status, 302);
  assert.equal(ok.headers.get("Location"), "https://t.me/MyBot?start=pay_1-x");
  assert.equal(ok.headers.get("Cache-Control"), "no-store");
  e.db.exec("UPDATE active SET username = 'NewBot', generation = 2");
  const old = await get(e, "/go/abcDEF123456");
  assert.equal(old.status, 503);
  assert.equal(old.headers.get("Location"), null);
  assert.equal((await get(e, "/go/zzzzzzzzzzzz")).status, 404);
  assert.equal((await get(e, "/go/short")).status, 404);
  assert.equal((await get(e, "/go/abcDEF123456", "POST")).status, 405);
});

test("database failure gives 503", async () => {
  const broken = { DB: { prepare: () => { throw new Error("quota"); } } };
  assert.equal((await get(broken, "/go/abcDEF123456")).status, 503);
  assert.equal((await get(broken, "/health")).status, 503);
});
