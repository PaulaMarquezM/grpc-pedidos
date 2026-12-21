import amqp, {Channel} from 'amqplib';
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
export const EXCHANGE = 'pedidos';
let canal: Channel | undefined;
export async function conectar(){
    const conexion = await amqp.connect(RABBITMQ_URL);
    conexion.on("error",(e)=> 
        console.error("Error en la conexión con RabbitMQ:"+e.message));
    conexion.on("close",()=>
        {console.error("Conexión con RabbitMQ cerrada")
    canal = undefined;});
    const nuevo = await conexion.createChannel();
    nuevo.on("error",(e)=>
        console.error("Error en el canal con RabbitMQ:"+e.message)); 
    await nuevo.assertExchange(EXCHANGE,'topic',{durable:true});
    canal = nuevo;
    console.log("Conexión con RabbitMQ establecida"+ RABBITMQ_URL+ "exchange: "+ EXCHANGE);
}

export function publicar(clave: string, evento: object):boolean{
    if(!canal)return false;
    const cuerpo = Buffer.from(JSON.stringify(evento));
    return canal.publish(EXCHANGE,clave,cuerpo,{persistent:true,contentType:'application/json'});

}

