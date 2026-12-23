import amqp from "amqplib";
import { contarPrimos } from "./calculo";

const RABBITMQ_URL = process.env.RABBITMQ_URL ?? "amqp://localhost";
const EXCHANGE = "pedidos";
const COLA = "reportes.solicitudes";

async function iniciar() {
    const conexion = await amqp.connect(RABBITMQ_URL);

    conexion.on("error", (e) => {
        console.error("rabbit error de conexion: " + e.message);
    });

    conexion.on("close", () => {
        console.error("rabbit conexion cerrada");
        process.exit(1);
    });

    const canal = await conexion.createChannel();

    canal.on("error", (e) => {
        console.error("error del canal: " + e.message);
    });

    await canal.assertExchange(EXCHANGE, "topic", {
        durable: true
    });

    await canal.assertQueue(COLA, {
        durable: true
    });

    await canal.bindQueue(COLA, EXCHANGE, "reporte.solicitado");

    await canal.prefetch(1);

    await canal.consume(COLA, (msg) => {
        if (!msg) return;

        const evento = JSON.parse(msg.content.toString());

        console.log(
            `reportes calcula pid=${process.pid} id=${evento.id} n=${evento.n} reentregado: ${msg.fields.redelivered}`
        );

        const inicio = performance.now();
        const primos = contarPrimos(evento.n);
        const calculoMs = Math.round(performance.now() - inicio);

        const esperaTotalMs =
            Date.now() - new Date(evento.solicitadoEn).getTime();

        console.log(
            `reportes listo pid=${process.pid} id=${evento.id} primos=${primos} calculoMs=${calculoMs} esperaTotalMs=${esperaTotalMs}`
        );

        canal.ack(msg);
    });

    console.log("reportes escuchando en la cola " + COLA);
}

iniciar().catch((e) => {
    console.error("reportes no se pudo iniciar: " + e.message);
    process.exit(1);
});