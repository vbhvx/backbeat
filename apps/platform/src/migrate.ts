import { createPool } from "@backbeat/core";
import { migrate } from "./db.js";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL is required");
const pool = createPool(url, 1);
await migrate(pool);
await pool.end();
console.log("migrated");
