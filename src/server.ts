import app from "./app";
import { env } from "./config/env";
import { Ingestor } from "./ingestion/Ingestor";
// import { Database } from "./persistence/db"; // Future Phase

const btcIngestor = new Ingestor();

async function bootstrap() {
    try {
        console.log(`--- 🚀 Project HyperStream Startup ---`);

        app.listen(env.PORT, () => {
            console.log(`✅ API Server: http://localhost:${env.PORT}/health`);
        });

        console.log(`📡 Starting Ingestion Layer...`);
        btcIngestor.connect();

    } catch (error) {
        console.error("❌ Critical System Failure during boot:");
        console.error(error);
        process.exit(1); // Kill the process if startup fails
    }
}

bootstrap();