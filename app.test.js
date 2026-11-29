import assert from 'node:assert/strict';
import { once } from 'node:events';
import { test } from 'node:test';
import { createApp, parseOrder } from './app.js';

const id = '0123456789abcdef0123456789abcdef';
const pedido = { id, produto: 'Café', status: 'processado' };

test('aceita somente eventos processados com ID e produto válidos', () => {
  const event = order => Buffer.from(JSON.stringify(order));
  assert.deepEqual(parseOrder(event(pedido)), pedido);
  assert.equal(parseOrder(event({ ...pedido, id: 'inválido' })), null);
  assert.equal(parseOrder(event({ ...pedido, produto: 'é'.repeat(61) })), null);
  assert.equal(parseOrder(event({ ...pedido, status: 'recebido' })), null);
  assert.equal(parseOrder(Buffer.from('{')), null);
  assert.equal(parseOrder(null), null);
});

async function start(t, findOrder) {
  const app = createApp(findOrder, { ok: 2, failed: 1 });
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve, reject) => {
    server.close(error => error ? reject(error) : resolve());
  }));
  return `http://127.0.0.1:${server.address().port}`;
}

test('consulta pedido existente e expõe prontidão e métricas', async t => {
  const found = { pedido, origem: 'mysql' };
  const url = await start(t, async searchID => searchID === id ? found : null);
  const response = await fetch(`${url}/pedidos/${id}`);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), found);
  assert.deepEqual(await (await fetch(`${url}/healthz`)).json(), { status: 'ok' });

  const metrics = await (await fetch(`${url}/metrics`)).text();
  assert.match(metrics, /etapa="persistido",resultado="ok"} 2/);
  assert.match(metrics, /etapa="persistido",resultado="erro"} 1/);
});

test('distingue ID inválido, pedido ainda ausente e erro de dependência', async t => {
  let calls = 0;
  const url = await start(t, async () => {
    if (++calls === 1) return null;
    throw new Error('MySQL indisponível no teste');
  });

  for (const [path, status] of [['invalid', 404], [id, 404], [id, 503]]) {
    const response = await fetch(`${url}/pedidos/${path}`);
    assert.equal(response.status, status);
    await response.json();
  }
  assert.equal(calls, 2);
});
