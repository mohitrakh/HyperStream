import cluster from "cluster";
import os from "os";
import Redis from "ioredis";

// Use primary if available (Node 16+), fallback to master
const isPrimary = cluster.isPrimary || (cluster as any).isMaster;
const numCPUs = 4;
const CHANNEL = 'trades:btc-usdt';
const WINDOW_SIZE = 20;

if (isPrimary) {
    console.log(`--- 🧠 HyperStream Processor (Master) ---`);
    console.log(`Master Process ID: ${process.pid}`);
    console.log(`Forking ${numCPUs} workers...\n`);

    for (let i = 0; i < numCPUs; i++) {
        cluster.fork();
    }

    cluster.on("exit", (worker) => {
        console.log(`⚠️ Worker ${worker.process.pid} died. Restarting...`);
        cluster.fork();
    });

} else {
    const workerId = process.pid;
    // Get a unique index for this worker (0, 1, 2, 3...)
    const workerIndex = (cluster.worker?.id || 1) - 1;

    // Task 2: State Management - Sliding Window Map
    const symbolWindows = new Map<string, number[]>();
    let tradeCounter = 0;

    const subscriber = new Redis({ host: 'localhost', port: 6379 });

    // Consistent Hashing Helper (DJB2)
    const getSymbolOwner = (symbol: string): number => {
        let hash = 5381;
        for (let i = 0; i < symbol.length; i++) {
            hash = (hash * 33) ^ symbol.charCodeAt(i);
        }
        return Math.abs(hash) % numCPUs;
    };

    subscriber.subscribe(CHANNEL, (err) => {
        if (err) console.error(`[Worker ${workerId}] ❌ Error:`, err.message);
        else console.log(`[Worker ${workerId}] ✅ Subscribed & Calculating SMAs`);
    });

    subscriber.on("message", (channel, message) => {
        const trade = JSON.parse(message);
        const { symbol, price } = trade;

        // 1. Ownership Check: Only process if this worker "owns" the symbol
        if (getSymbolOwner(symbol) !== workerIndex) return;

        // 2. Update Sliding Window
        if (!symbolWindows.has(symbol)) {
            symbolWindows.set(symbol, []);
        }

        const prices = symbolWindows.get(symbol)!;
        prices.push(price);

        // Keep only the last 20
        if (prices.length > WINDOW_SIZE) {
            prices.shift();
        }

        // 3. Calculate SMA & Log every 100th message to prevent lag
        tradeCounter++;
        if (tradeCounter % 100 === 0 && prices.length === WINDOW_SIZE) {
            const sum = prices.reduce((a, b) => a + b, 0);
            const sma = (sum / prices.length).toFixed(2);
            console.log(`[Worker ${workerId}] 📊 SMA-${WINDOW_SIZE} for ${symbol}: $${sma}`);
        }
    });
}