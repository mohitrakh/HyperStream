import { Pool } from 'pg';

// This pool will be shared by the worker
export const pool = new Pool({
    user: 'postgres',
    host: 'localhost',
    database: 'postgres',
    password: 'password123',
    port: 5432,
    max: 20, // Max number of concurrent connections
    idleTimeoutMillis: 30000,
});