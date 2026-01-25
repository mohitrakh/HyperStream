import { pool } from './db';

interface TradeRecord {
    symbol: string;
    sma: string;
    timestamp: string;
}

export const flushToDB = async (data: TradeRecord[]) => {
    if (data.length === 0) return;

    // 1. Prepare 3 separate arrays for the "unnest" strategy
    const times = data.map(d => d.timestamp);
    const symbols = data.map(d => d.symbol);
    const smas = data.map(d => d.sma);

    try {
        // 2. The Raw SQL Query
        // unnest($1, $2, $3) turns 3 arrays into a table format instantly
        const query = `
            INSERT INTO sma_records (time, symbol, sma)
            SELECT * FROM unnest($1::timestamptz[], $2::varchar[], $3::double precision[])
        `;

        await pool.query(query, [times, symbols, smas]);
        console.log("Successfully added the data")
    } catch (err) {
        console.error("❌ SQL Error during flush:", err);
        throw err; // Throwing so the worker knows it failed
    }
};