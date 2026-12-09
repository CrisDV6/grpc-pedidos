import express, { Request, Response } from "express";
import { randomUUID } from "node:crypto";
import { contarPrimos } from "./calculo";
import { Worker } from "node:worker_threads";
import path from "node:path";
import { llamarConReintentos, aHttp } from "./inventario-grpc";

const PORT = Number(process.env.PORT ?? 3000);
const INVENTARIO_URL =
  process.env.INVENTARIO_URL ?? "http://localhost:3001";
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS ?? 2000);
const REPORTE_N = Number(process.env.REPORTE_N ?? 8_000_000);

interface Pedido {
  id: string;
  sku: string;
  cantidad: number;
  creadoEn: string;
  clave: string;
}

const pedidos: Pedido[] = [];

const pedidosPorClave = new Map<string, Pedido>();
const clavesEnProceso = new Set<string>();

const app = express();
app.use(express.json());

app.get("/health", (_req: Request, res: Response) => {
  res.json({
    status: "ok",
    servicio: "pedidos",
  });
});

app.get("/pedidos", (_req: Request, res: Response) => {
  res.json(pedidos);
});

app.post("/pedidos", async (req: Request, res: Response) => {
  const { sku, cantidad } = req.body ?? {};

  if (
    typeof sku !== "string" ||
    typeof cantidad !== "number" ||
    !Number.isInteger(cantidad) ||
    cantidad <= 0
  ) {
    res.status(400).json({
      error: "Tipos de datos incorrectos o cantidad invalida",
    });
    return;
  }

  const id = randomUUID();

  // Obtener la clave enviada por el cliente.
  const clave = req.get("Idempotency-Key")?.trim() || id;

  // Comprobar si el pedido ya existe.
  const pedidoPrevio = pedidosPorClave.get(clave);

  if (pedidoPrevio) {
    if (
      pedidoPrevio.sku !== sku ||
      pedidoPrevio.cantidad !== cantidad
    ) {
      console.warn(
        "[pedidos] 422: clave utilizada con otros datos: " + clave
      );

      res.status(422).json({
        error: "CLAVE_REUTILIZADA",
        motivo: "La clave ya fue utilizada con otros datos",
      });
      return;
    }

    console.log("[pedidos] Pedido repetido: " + clave);

    res.setHeader("Idempotent-Replayed", "true");
    res.status(201).json(pedidoPrevio);
    return;
  }

  // Evitar pedidos simultaneos con la misma clave.
  if (clavesEnProceso.has(clave)) {
    console.warn(
      "[pedidos] 409: pedido en proceso: " + clave
    );

    res.status(409).json({
      error: "PEDIDO_EN_PROCESO",
      motivo: "Ya existe un pedido procesandose con esta clave",
    });
    return;
  }

  clavesEnProceso.add(clave);

  const inicio = performance.now();

  try {
    await llamarConReintentos("Reservar", {
      sku,
      cantidad,
      clave,
    });

    const pedido: Pedido = {
      id,
      sku,
      cantidad,
      creadoEn: new Date().toISOString(),
      clave,
    };

    pedidos.push(pedido);
    pedidosPorClave.set(clave, pedido);

    console.log(
      "[pedidos] Pedido creado: " + id + "; clave: " + clave
    );

    res.status(201).json(pedido);
  } catch (error) {
    const duracionMs = Math.round(performance.now() - inicio);
    const { status, cuerpo } = aHttp(error);

    console.error(
      "[pedidos] " + cuerpo.error + ": " + cuerpo.motivo
    );

    res.status(status).json({
      ...cuerpo,
      duracionMs,
    });
  } finally {
    // Liberar la clave incluso cuando ocurre un error.
    clavesEnProceso.delete(clave);
  }
});

function leerN(req: Request): number {
  const n = Number(req.query.n ?? REPORTE_N);

  return Number.isInteger(n) && n > 0 && n <= 50_000_000
    ? n
    : REPORTE_N;
}

app.get("/reporte/bloqueante", (req: Request, res: Response) => {
  const n = leerN(req);
  const inicio = performance.now();
  const primos = contarPrimos(n);
  const duracionMs = Math.round(performance.now() - inicio);

  res.json({
    modo: "bloqueando",
    n,
    primos,
    duracionMs,
  });
});

function contarPrimosenWorker(n: number): Promise<number> {
  return new Promise((resolve, reject) => {
    const archivo = path.join(__dirname, "worker-reporte.js");

    const w = new Worker(archivo, {
      workerData: { n },
    });

    w.once("message", (primos: number) => resolve(primos));
    w.once("error", reject);
  });
}

app.get("/reporte/worker", async (req: Request, res: Response) => {
  const n = leerN(req);
  const inicio = performance.now();
  const primos = await contarPrimosenWorker(n);
  const duracionMs = Math.round(performance.now() - inicio);

  res.json({
    modo: "worker",
    n,
    primos,
    duracionMs,
  });
});

app.listen(PORT, () => {
  console.log(
    "Servicio de pedidos escuchando en el puerto: " +
    PORT +
    " inventario: " +
    INVENTARIO_URL +
    " timeout: " +
    TIMEOUT_MS +
    "ms"
  );
});
