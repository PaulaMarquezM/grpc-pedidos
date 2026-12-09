import express, {Request, Response} from "express";
import {randomUUID} from "node:crypto";
import {contarPrimos} from "./calculo";
import {Worker} from "node:worker_threads";
import path from "node:path"
import { aHttp, llamar, llamarConReintento } from "./inventario-grpc";

const PORT= Number(process.env.PORT?? 3000);
const INVENTARIO_URL= process.env.INVENTARIO_URL ?? "http://localhost:3001";
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS ?? 2000);
const REPORTE_N =Number(process.env.REPORTE_N?? 8_000_000)

interface Pedido {
    id: string;
    clave: string;
    sku: string;
    cantidad: number;
    creadoEn: string;
}

const pedidos: Pedido []=[];
// pedidos creados, indexados por su clave de idempotencia
const pedidosPorClave = new Map<string, Pedido>();
// claves cuyo primer pedido todavia se esta procesando
const enProceso = new Set<string>();
const app= express();
app.use(express.json());

app.get ("/health",(_req: Request, res: Response) =>{

    res.json({status:"ok",servicio: "pedidos"});
});

app.get("/pedidos",(_req: Request, res: Response) =>{

    res.json(pedidos);

});

app.post("/pedidos",async(req: Request, res: Response )=>{
const {sku, cantidad}= req.body??{};
if (typeof sku !== "string" || typeof cantidad !== "number" || cantidad <=0){
     res.status(400).json ({error: " tipos de datos incorrectos o cantidad negativa"});
     return;

}

const encabezado = req.get("Idempotency-Key")?.trim();
const clave = encabezado ? encabezado : randomUUID();

const previo = pedidosPorClave.get(clave);
if (previo) {
    if (previo.sku !== sku || previo.cantidad !== cantidad) {
        console.warn("[pedidos] 422 clave " + clave + " ya usada con sku " + previo.sku + " y cantidad " + previo.cantidad);
        res.status(422).json({ error: "CLAVE_REUTILIZADA", motivo: "la clave " + clave + " ya se uso con otros datos" });
        return;
    }
    console.log("[pedidos] 201 repetido para la clave " + clave + " (sin llamar a inventario)");
    res.set("Idempotent-Replayed", "true").status(201).json(previo);
    return;
}

if (enProceso.has(clave)) {
    console.warn("[pedidos] 409 la clave " + clave + " todavia se esta procesando");
    res.status(409).json({ error: "EN_PROCESO", motivo: "el pedido con la clave " + clave + " todavia se esta procesando" });
    return;
}

enProceso.add(clave);
const inicio = performance.now();

try {
  await llamarConReintento("Reservar", { sku, cantidad, clave });
  const pedido: Pedido = { id: randomUUID(), clave, sku, cantidad, creadoEn: new Date().toISOString() };
  pedidos.push(pedido);
  pedidosPorClave.set(clave, pedido);
  console.log("[pedidos] 201 pedido " + pedido.id + " creado con la clave " + clave + ", sku " + sku + ", cantidad " + cantidad);
  res.status(201).json(pedido);
} catch (error) {
  const duracionMs = Math.round(performance.now() - inicio);
  const { status, cuerpo } = aHttp(error);
  console.error("[pedidos] " + status + " " + cuerpo.error + ": " + cuerpo.motivo + " (clave " + clave + ")");
  res.status(status).json({ ...cuerpo, duracionMs });
} finally {
  enProceso.delete(clave);
}
});

// hoja de cuadre: stock inicial, stock actual, unidades en pedidos y fantasma
app.get("/cuadre/:sku", async (req: Request<{sku: string}>, res: Response) => {
    const sku = req.params.sku;
    const inicial = Number(req.query.inicial ?? 25);
    try {
        const { disponible } = await llamar<{ sku: string; disponible: number }>("ConsultarStock", { sku });
        const enPedidos = pedidos.filter((p) => p.sku === sku).reduce((total, p) => total + p.cantidad, 0);
        res.json({
            sku,
            stockInicial: inicial,
            stockActual: disponible,
            unidadesEnPedidos: enPedidos,
            fantasma: inicial - disponible - enPedidos,
        });
    } catch (error) {
        const { status, cuerpo } = aHttp(error);
        res.status(status).json(cuerpo);
    }
});

    function leerN(req: Request):number{
        const n = Number(req.query.n ?? REPORTE_N);
        return Number.isInteger(n) && n>0 && n<=50_000_000 ? n : REPORTE_N;
    };

app.get("/reporte/bloqueante",(req: Request, res: Response )=>{
    const n= leerN(req);
    const inicio= performance.now();
    const primos= contarPrimos(n);
    const duracionMs=Math.round(performance.now()-inicio);
    res.json({modo:"bloqueando",n, primos, duracionMs});
});

function contarPrimosenWorker(n:number): Promise<number>{

    return new Promise (( resolve,reject)=>{
            const archivo = path.join (__dirname, "worker-reporte.js");
            const w= new Worker(archivo, {workerData:{n}});
        w.once("message",(primos: number) => resolve(primos) );
        w.once("error",reject);

        });

};

app.get("/reporte/worker", async (req: Request, res: Response )=>{
 const n= leerN(req);
    const inicio= performance.now();
    const primos= await contarPrimosenWorker(n);
    const duracionMs=Math.round(performance.now()-inicio);
    res.json({modo:"worker",n, primos, duracionMs});

});

app.listen(PORT,()=>{

console.log("servivio de pedidos escuchando en el puerto: "+PORT+ " inventario: "+INVENTARIO_URL+ " timeout: "+TIMEOUT_MS+"ms");

});