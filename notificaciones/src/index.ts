import amqp from 'amqplib';

const RABBITMQ_URL = process.env.RABBITMQ_URL ?? 'amqp://localhost';
const RETARDO_MS = Number(process.env.RETARDO_MS ?? 2000);
const EXCHANGE = "pedidos";
const COLA = "notificaciones.pedidos";
const esperar = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

async function iniciar(){
    const conexion = await amqp.connect(RABBITMQ_URL);
    conexion.on("error", (e) => console.error("rabbit error de conexion: " + e.message));
    conexion.on("close", () => {console.error("rabit conexion cerradda"); 
        process.exit(1);
    });

    const canal = await conexion.createChannel();
    canal.on("error", (e) => console.error("error del canal " + e.message));
    await canal.assertExchange(EXCHANGE, "topic", {durable:true});
    await canal.assertQueue(COLA, {durable:true});
    await canal.bindQueue(COLA, EXCHANGE, "pedido.*");
    await canal.prefetch(1);
    await canal.consume(COLA, async (msg) => {
        if(!msg) return;
        const evento = JSON.parse(msg.content.toString());
        console.log("notificationes recibido " + evento.tipo + "id " + evento.id + ", reentregado: " + msg.fields.redelivered);
        await esperar(RETARDO_MS);
        console.log("notificaciones correo enviado: pedido " + evento.id + " " + evento.cantidad + " " + evento.sku);
        canal.ack(msg);
    });
    console.log("notificaciones escuchando en la cola " + COLA);
}

iniciar().catch((e) => {
    console.error("notificaciones no se pudo iniciar: " + e.message);
    process.exit(1);
});

