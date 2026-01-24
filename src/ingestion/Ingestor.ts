import WebSocket from "ws";
import { normalizeBinanceTrade } from "./parser";
import Redis from "ioredis";

export class Ingestor {
    private ws: WebSocket | null = null;

    private messageCount: number = 0;

    private readonly url: string = 'wss://stream.binance.com:9443/ws/btcusdt@aggTrade';

    private heartbeatInterval: NodeJS.Timeout | null = null;

    private reconnectAttempts: number = 0;

    private readonly maxDelay = 30000;

    // redis variables
    private redis: Redis;
    private readonly channelName: string = "trades:btc-usdt";


    constructor() {
        this.redis = new Redis({
            host: 'localhost',
            port: 6379
        })

        this.redis.on("connect", () => {
            console.log("✅ Redis Connection Established!")
        })

        this.redis.on("error", (err) => {
            console.error("❌ Redis Connection Error:", err)
        })

        this.startHeartbeat();
    }

    private startHeartbeat(): void {
        if (this.heartbeatInterval) clearInterval(this.heartbeatInterval);

        this.heartbeatInterval = setInterval(() => {
            this.logHeartbeat();
        }, 5000);
    }

    public connect(): void {
        this.ws = new WebSocket(this.url);
        this.ws.on("open", () => {
            console.log("Connection Established!")
            this.reconnectAttempts = 0;
        })

        this.ws.on('message', (data: string) => {
            try {
                // Fix 2: Keep this minimal. Parse, then MOVE ON.
                const raw = JSON.parse(data);
                const normalized = normalizeBinanceTrade(raw);
                this.messageCount++;
                if (this.redis.status === "ready") {
                    this.redis.publish(this.channelName, JSON.stringify(normalized))
                        .catch((err) => {
                            console.error("❌ Redis Publish Error:", err)
                        });
                } else {

                    // 2. The "Drop" Scenario
                    // We log this only in the heartbeat or via a throttled log 
                    // to avoid flooding the terminal.
                }
            } catch (error) {
                console.error("❌ Parse Error");
            }
        });
        this.ws.on('close', () => {
            // Fix 1: Exponential Backoff Logic
            const delay = Math.min(1000 * Math.pow(2, this.reconnectAttempts), this.maxDelay);
            console.log(`🔄 Connection lost. Retrying in ${delay / 1000}s...`);

            setTimeout(() => {
                this.reconnectAttempts++;
                this.connect();
            }, delay);
        });

        this.ws.on('error', (err) => {
            console.error("Error on socket", err)
        })
    }

    private logHeartbeat(): void {
        const throughput = (this.messageCount / 5).toFixed(2);
        console.log(`[HEARTBEAT] Messages received (last 5s): ${this.messageCount} | Avg: ${throughput} msg/s`);
        this.messageCount = 0; // Reset for next interval
    }

    private shutdown(): void {
        if (this.heartbeatInterval) clearInterval(this.heartbeatInterval);
        if (this.ws) this.ws.close();
        console.log("🛑 Ingestor shut daown cleanly.");
    }
}