# node-consulta

Order persistence and query API built with Node.js and Express.

Consumes `demo.pedidos.processados`, stores orders in MySQL, publishes `demo.pedidos.persistidos`, and uses Redis to cache lookups.

The integration environment and Kafka, MySQL, and Redis configuration are documented in [kube-kafka-infra](https://github.com/thiagogaldiano/kube-kafka-infra).

## Run unit tests

Requirements: Node.js 24 and npm.

```bash
npm ci
npm test
```

## CI/CD

Every push to `main` runs the unit tests. After they pass, the workflow builds and publishes `ghcr.io/thiagogaldiano/node-consulta` with the `main` tag and a tag for the full commit SHA.
