import cluster from "cluster";
import os from "os";
import Redis from "ioredis";
import { flushToDB } from "./utils/flushtodb";
import { CIRCUIT_BREAKER_THRESHOLD } from "./config/constants";

// Use primary if available (Node 16+), fallback to master
const isPrimary = cluster.isPrimary || (cluster as any).isMaster;
const numCPUs = 4;
const CHANNEL = 'trades:btc-usdt';
const WINDOW_SIZE = 20; // Changed to 20 for real math, but kept your logic
const MAX_BUFFER_SIZE = 5;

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
    let isFlushing = false;
    let failureCount: number = 0;
    let isCircuitOpen: boolean = false;

    let persistenceBuffer: any[] = []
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

    const performFlush = async () => {
        // 1. Guard Clauses (The Safety Checks)
        if (persistenceBuffer.length === 0) return;
        if (isFlushing) return;
        if (isCircuitOpen) {
            console.warn(`[Worker ${process.pid}] ⚡ Circuit is OPEN. Dropping ${persistenceBuffer.length} records.`);
            persistenceBuffer = []; // Clear to prevent memory leaks
            return;
        }

        // 2. Lock the door and snapshot
        isFlushing = true;
        const dataToSave = [...persistenceBuffer];
        persistenceBuffer = [];

        try {
            await flushToDB(dataToSave); // Send only the data

            // Success! Reset everything
            failureCount = 0;
            console.log(`[Worker ${process.pid}] ✅ Successfully persisted ${dataToSave.length} rows.`);
        } catch (err) {
            failureCount++;
            console.error(`[Worker ${process.pid}] ❌ DB Failure (${failureCount}/${CIRCUIT_BREAKER_THRESHOLD})`);

            if (failureCount >= CIRCUIT_BREAKER_THRESHOLD) {
                isCircuitOpen = true;
                console.error(`[Worker ${process.pid}] 🚨 CIRCUIT BREAKER TRIPPED! DB banned for 30s.`);

                // 3. The Self-Healer: Try again after 30 seconds
                setTimeout(() => {
                    isCircuitOpen = false;
                    failureCount = 0;
                    console.log(`[Worker ${process.pid}] 🛡️ Circuit testing (Half-Open)...`);
                }, 30000);
            }
        } finally {
            // ALWAYS release the lock
            isFlushing = false;
        }
    };

    subscriber.subscribe(CHANNEL, (err) => {
        if (err) console.error(`[Worker ${workerId}] ❌ Error:`, err.message);
        else console.log(`[Worker ${workerId}] ✅ Subscribed & Calculating SMAs`);
    });

    setInterval(performFlush, 1000);

    subscriber.on("message", async (channel, message) => {
        const trade = JSON.parse(message);
        const { symbol, price } = trade;

        // 1. Ownership Check: Only process if this worker "owns" the symbol
        if (getSymbolOwner(symbol) !== workerIndex) return;

        // 2. Update Sliding Window
        if (!symbolWindows.has(symbol)) {
            symbolWindows.set(symbol, []);
        }

        const prices = symbolWindows.get(symbol)!;
        prices.push(Number(price));

        // Keep only the last 20
        if (prices.length > WINDOW_SIZE) {
            prices.shift();
        }

        // 3. Calculate SMA & Log every 100th message to prevent lag
        // CRITICAL CHANGE: We calculate/buffer EVERY trade so the bucket fills, 
        // but we only log the SMA to the console every 100th to keep it clean.
        if (prices.length === WINDOW_SIZE) {
            const sum = prices.reduce((a, b) => a + b, 0);
            const sma = (sum / prices.length).toFixed(2);

            const record = { symbol, sma, timestamp: new Date().toISOString() };

            if (persistenceBuffer.length < MAX_BUFFER_SIZE) {
                persistenceBuffer.push(record);
            } else {
                persistenceBuffer.push(record);
                console.log(`[Worker ${workerId}] 📏 Size Flush: Buffer reached ${persistenceBuffer.length}`);
                performFlush();
                persistenceBuffer = [];
            }

            tradeCounter++;
            if (tradeCounter % 100 === 0) {
                console.log(`[Worker ${workerId}] 📊 SMA-${WINDOW_SIZE} for ${symbol}: $${sma}`);
            }
        }
    });
}