import WebSocket from "ws";
import { normalizeBinanceTrade } from "./parser";

export class Ingestor {
    private ws: WebSocket | null = null;

    private messageCount: number = 0;

    private readonly url: string = 'wss://stream.binance.com:9443/ws/btcusdt@aggTrade';

    constructor() {
        setInterval(() => {
            this.logHeartbeat()
        }, 5000);
    }

    public connect(): void {
        this.ws = new WebSocket(this.url)

        this.ws.on("open", () => {
            console.log("Connection Established!")
        })

        this.ws.on('message', (data: string) => {
            try {
                const raw = JSON.parse(data);
                const normalized = normalizeBinanceTrade(raw);
                this.messageCount++;
            } catch (error) {
                console.log("Error here: ", error)
            }
        })

        this.ws.on('error', (err) => {
            console.error("Error on socket", err)
        })

        this.ws.on('close', () => {
            console.log('🔄 Connection lost. Attempting to reconnect in 5s...');
            setTimeout(() => this.connect(), 5000);
        })
    }

    private logHeartbeat(): void {
        const throughput = this.messageCount / 5;
        console.log(`[HEARTBEAT] Messages received (last 5s): ${this.messageCount} | Avg: ${throughput} msg/s`);
        this.messageCount = 0; // Reset for next interval
    }
}