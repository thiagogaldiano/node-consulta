import express from 'express';

const orderID = /^[0-9a-f]{32}$/;

export function parseOrder(value) {
  try {
    const order = JSON.parse(value.toString());
    if (typeof order?.id === 'string' && orderID.test(order.id) &&
        typeof order.produto === 'string' && order.produto.trim() &&
        Buffer.byteLength(order.produto) <= 120 && order.status === 'processado') {
      return order;
    }
  } catch {
    // Mensagens que fogem do contrato são contabilizadas e descartadas.
  }
  return null;
}

export function createApp(findOrder, metrics) {
  const app = express();
  app.disable('x-powered-by');

  app.get('/healthz', (_request, response) => response.json({ status: 'ok' }));
  app.get('/metrics', (_request, response) => {
    response.set('Content-Type', 'text/plain; version=0.0.4');
    response.send(
      '# TYPE demo_pedidos_total counter\n' +
      `demo_pedidos_total{etapa="persistido",resultado="ok"} ${metrics.ok}\n` +
      `demo_pedidos_total{etapa="persistido",resultado="erro"} ${metrics.failed}\n`,
    );
  });
  app.get('/pedidos/:id', async (request, response) => {
    if (!orderID.test(request.params.id)) {
      return response.status(404).json({ erro: 'Use GET /pedidos/:id' });
    }
    try {
      const order = await findOrder(request.params.id);
      return order ? response.json(order) : response.status(404).json({ erro: 'Pedido ainda não encontrado' });
    } catch (error) {
      console.error('Falha na consulta:', error.message);
      return response.status(503).json({ erro: 'Consulta indisponível' });
    }
  });

  return app;
}
