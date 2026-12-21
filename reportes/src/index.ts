import amqp from 'amqplib';
import { contarPrimos } from './calculo';

const RABBITMQ_URL = process.env.RABBITMQ_URL ?? 'amqp://localhost';
const EXCHANGE = "pedidos";
const COLA = "reportes.solicitudes";

async function iniciar() {
    const conexion = await amqp.connect(RABBITMQ_URL);
    conexion.on("error",(e)=>console.error("rabbit error de conexion: "+e.message));
    conexion.on("close",()=>{console.error("rabbit conexion cerrado");
        process.exit(1);
    });
    const canal =await conexion.createChannel();
    canal.on("error",(e)=> console.error("error del canal: "+e.message));
    await canal.assertExchange(EXCHANGE, "topic",{durable:true});
    await canal.assertQueue(COLA,{durable:true});
    await canal.bindQueue(COLA,EXCHANGE,"reporte.solicitado");
    await canal.prefetch(1);
    await canal.consume(COLA, async (msg)=>{
        if(!msg) return;
        const evento = JSON.parse(msg.content.toString());
        console.log("[pid "+process.pid+"] calcula id: "+evento.id+" n: "+evento.n+" reentregado: "+msg.fields.redelivered);
        const inicio = performance.now();
        const primos = contarPrimos(evento.n);
        const calculoMs = Math.round(performance.now()-inicio);
        const esperaTotalMs = Date.now() - new Date(evento.solicitadoEn).getTime();
        console.log("[pid "+process.pid+"] listo id: "+evento.id+" primos: "+primos+" calculo: "+calculoMs+"ms espera total: "+esperaTotalMs+"ms");
        canal.ack(msg);
    });
    console.log("reportes escuchando en "+RABBITMQ_URL+" exchange: "+EXCHANGE+" cola: "+COLA+" pid: "+process.pid);

}
iniciar().catch((e)=> {
    console.error("reportes no se puede iniciar: "+e.message);
    process.exit(1);
});
