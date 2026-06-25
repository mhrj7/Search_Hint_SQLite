console.log("Starting server...");
const express = require('express');
const cors    = require('cors');
const path    = require('path');
const multer  = require('multer');
const csv     = require('csv-parser');
require('dotenv').config();
const { Readable } = require('stream');
const Database = require('better-sqlite3');
const neo4j = require('neo4j-driver');

const app  = express();
const port = 3000;

app.use(cors());
app.use(express.static(path.join(__dirname, 'frontend')));

// Multer: keep uploaded file in RAM
const upload = multer({ storage: multer.memoryStorage() });

// ── Database Setup ────────────────────────────────────────────────────────────
const dbPath = path.join(__dirname, 'search_data.db');
const db = new Database(dbPath, { timeout: 5000 });

// Optimize SQLite for better concurrency and fewer locks
db.pragma('journal_mode = WAL');

// ── Neo4j Setup ───────────────────────────────────────────────────────────────
const neo4jUri = process.env.NEO4J_URI || 'neo4j://localhost:7687';
const neo4jUser = process.env.NEO4J_USERNAME || 'neo4j';
const neo4jPassword = process.env.NEO4J_PASSWORD || 'password';

const driver = neo4j.driver(neo4jUri, neo4j.auth.basic(neo4jUser, neo4jPassword));

// Verify Neo4j connectivity
driver.getServerInfo()
  .then(info => console.log('✅ Connected to Neo4j successfully:', info.address))
  .catch(err => {
    console.error('❌ Failed to connect to Neo4j. It might be starting up if it is a new Aura instance. Wait a minute and try again.', err);
  });

// Create tables if they don't exist
db.exec(`
  CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT
  );
`);

// Function to get current meta
function getMeta() {
  const row = db.prepare(`SELECT value FROM meta WHERE key = 'info'`).get();
  return row ? JSON.parse(row.value) : null;
}

// ── Helpers ───────────────────────────────────────────────────────────────────
const PREFERRED_KEYS = [
    'location', 'name', 'city', 'title', 'place',
    'label', 'product', 'item', 'term', 'keyword'
];

function detectSearchKey(headers) {
    return headers.find(h => PREFERRED_KEYS.includes(h.toLowerCase())) || headers[0];
}

function parseCsvBuffer(buffer) {
    return new Promise((resolve, reject) => {
        const rows = [];
        const readable = new Readable();
        readable.push(buffer);
        readable.push(null);
        readable
            .pipe(csv())
            .on('data', row  => rows.push(row))
            .on('end',  ()   => resolve(rows))
            .on('error', reject);
    });
}

// ── Routes ────────────────────────────────────────────────────────────────────

app.get('/api/meta', (req, res) => {
    res.set('Cache-Control', 'no-store');
    const meta = getMeta();
    if (meta) res.json({ loaded: true, ...meta });
    else      res.json({ loaded: false });
});

app.get('/api/search', (req, res) => {
    res.set('Cache-Control', 'no-store');
    const query = req.query.q;
    if (!query || query.trim().length < 1) return res.json([]);
    
    const meta = getMeta();
    if (!meta) return res.json([]); // no CSV loaded yet

    try {
        const prefix = query.toLowerCase().trim() + '%';
        // Prefix search using the index
        const stmt = db.prepare(`
            SELECT primary_val AS "primary", secondary_val AS "secondary"
            FROM search_data 
            WHERE lower_primary LIKE ? 
            GROUP BY lower_primary
            LIMIT 20
        `);
        const results = stmt.all(prefix);
        res.json(results);
    } catch (err) {
        // Table might not exist if no CSV uploaded
        if (err.message.includes('no such table')) {
            return res.json([]);
        }
        console.error('Search error:', err);
        res.status(500).json({ error: 'Internal error' });
    }
});

app.post('/api/upload', upload.single('file'), async (req, res) => {
    if (!req.file) return res.status(400).json({ error: 'No file uploaded' });

    try {
        let rows = [];
        if (req.file.originalname.toLowerCase().endsWith('.json')) {
            rows = JSON.parse(req.file.buffer.toString());
            if (!Array.isArray(rows)) {
                return res.status(400).json({ error: 'JSON must be an array of objects' });
            }
        } else {
            rows = await parseCsvBuffer(req.file.buffer);
        }

        if (rows.length === 0) return res.status(400).json({ error: 'File has no data rows' });

        const headers   = Object.keys(rows[0]);
        const searchKey = detectSearchKey(headers);

        console.log(`\n--- Starting pipeline for uploaded file ---`);
        console.log(`Detected search key: ${searchKey}`);
        console.log(`Total rows to process: ${rows.length}`);

        // 1. Write to Neo4j first
        console.log(`\n⏳ Step 1: Ingesting into Neo4j...`);
        const session = driver.session({ database: process.env.NEO4J_DATABASE || 'neo4j' });
        let neo4jIngestedCount = 0;
        
        try {
            // First, clear existing SearchItem nodes
            await session.run('MATCH (n:SearchItem) DETACH DELETE n');
            console.log('Cleared old Neo4j data.');

            // Batch ingestion into Neo4j
            // For huge datasets, we would chunk this. Since it's a demo, we pass all rows.
            const query = `
                UNWIND $rows AS row
                CREATE (n:SearchItem {
                    primary_val: row.primary_val,
                    lower_primary: row.lower_primary,
                    secondary_val: row.secondary_val
                })
            `;
            
            // Format rows for the query
            const formattedRows = rows.map(r => {
                const primaryVal = (r[searchKey] || '').trim();
                const secondaryVal = headers
                    .filter(h => h !== searchKey)
                    .map(h => r[h])
                    .filter(Boolean)
                    .join(' · ');
                return { 
                    primary_val: primaryVal,
                    lower_primary: primaryVal.toLowerCase(),
                    secondary_val: secondaryVal 
                };
            }).filter(r => r.primary_val !== '');

            const result = await session.run(query, { rows: formattedRows });
            neo4jIngestedCount = result.summary.counters.updates().nodesCreated;
            console.log(`✅ Neo4j ingestion complete: Created ${neo4jIngestedCount} SearchItem nodes.`);
        } catch (neo4jErr) {
            console.error('❌ Error during Neo4j ingestion:', neo4jErr);
            throw neo4jErr;
        } finally {
            await session.close();
        }

        // 2. Cache in SQLite
        console.log(`\n⏳ Step 2: Caching into SQLite...`);
        let sqliteIngestedCount = 0;
        let metaObj = null;

        const ingest = db.transaction((formattedRows) => {
            db.exec(`DROP TABLE IF EXISTS search_data;`);
            db.exec(`
                CREATE TABLE search_data (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    primary_val TEXT,
                    lower_primary TEXT,
                    secondary_val TEXT
                );
            `);

            const insert = db.prepare(`
                INSERT INTO search_data (primary_val, lower_primary, secondary_val) 
                VALUES (?, ?, ?)
            `);

            for (const row of formattedRows) {
                const primaryVal = (row[searchKey] || '').trim();
                insert.run(primaryVal, primaryVal.toLowerCase(), row.secondary_val);
                sqliteIngestedCount++;
            }

            db.exec(`CREATE INDEX idx_lower_primary ON search_data(lower_primary);`);

            metaObj = { searchKey, headers, rows: sqliteIngestedCount };
            db.prepare(`INSERT OR REPLACE INTO meta (key, value) VALUES ('info', ?)`).run(JSON.stringify(metaObj));
        });

        // Reusing formattedRows from Neo4j step
        const formattedRows = rows.map(r => {
            const primaryVal = (r[searchKey] || '').trim();
            const secondaryVal = headers
                .filter(h => h !== searchKey)
                .map(h => r[h])
                .filter(Boolean)
                .join(' · ');
            return { [searchKey]: primaryVal, secondary_val: secondaryVal };
        }).filter(r => r[searchKey] !== '');

        ingest(formattedRows);

        db.pragma('wal_checkpoint(TRUNCATE)');

        console.log(`✅ SQLite caching complete: Cached ${sqliteIngestedCount} rows.`);
        console.log(`--- Pipeline execution successful ---\n`);

        res.json({ success: true, rows: sqliteIngestedCount, neo4jRows: neo4jIngestedCount, cachedRows: sqliteIngestedCount, searchKey, headers });

    } catch (err) {
        console.error('Upload error:', err);
        res.status(500).json({ error: 'Failed to process file: ' + err.message });
    }
});

app.post('/api/sync', async (req, res) => {
    console.log(`\n--- Starting Manual Sync from Neo4j ---`);
    const session = driver.session({ database: process.env.NEO4J_DATABASE || 'neo4j' });
    let sqliteIngestedCount = 0;

    try {
        console.log(`⏳ Fetching nodes from Neo4j...`);
        const result = await session.run(`
            MATCH (n:SearchItem)
            RETURN n.primary_val AS primary_val, n.lower_primary AS lower_primary, n.secondary_val AS secondary_val
        `);

        const records = result.records.map(record => ({
            primary_val: record.get('primary_val'),
            lower_primary: record.get('lower_primary'),
            secondary_val: record.get('secondary_val')
        }));

        console.log(`✅ Fetched ${records.length} nodes from Neo4j.`);

        if (records.length === 0) {
            console.log(`No nodes found in Neo4j. Clearing SQLite cache.`);
            db.exec(`DROP TABLE IF EXISTS search_data;`);
            db.exec(`DELETE FROM meta WHERE key = 'info';`);
            return res.json({ success: true, syncedRows: 0 });
        }

        console.log(`⏳ Rebuilding SQLite cache...`);
        const ingest = db.transaction((rows) => {
            db.exec(`DROP TABLE IF EXISTS search_data;`);
            db.exec(`
                CREATE TABLE search_data (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    primary_val TEXT,
                    lower_primary TEXT,
                    secondary_val TEXT
                );
            `);

            const insert = db.prepare(`
                INSERT INTO search_data (primary_val, lower_primary, secondary_val) 
                VALUES (?, ?, ?)
            `);

            for (const row of rows) {
                insert.run(row.primary_val, row.lower_primary, row.secondary_val);
                sqliteIngestedCount++;
            }

            db.exec(`CREATE INDEX idx_lower_primary ON search_data(lower_primary);`);

            // Assuming standard headers/searchKey since we are syncing generic data. 
            // In a robust system, you might store this metadata in Neo4j too.
            const metaObj = { searchKey: 'Neo4j Sync', headers: ['primary_val', 'secondary_val'], rows: sqliteIngestedCount };
            db.prepare(`INSERT OR REPLACE INTO meta (key, value) VALUES ('info', ?)`).run(JSON.stringify(metaObj));
        });

        ingest(records);
        db.pragma('wal_checkpoint(TRUNCATE)');

        console.log(`✅ SQLite cache successfully rebuilt with ${sqliteIngestedCount} rows.`);
        console.log(`--- Sync complete ---\n`);

        res.json({ success: true, syncedRows: sqliteIngestedCount });
    } catch (err) {
        console.error('Sync error:', err);
        res.status(500).json({ error: 'Sync failed: ' + err.message });
    } finally {
        await session.close();
    }
});

app.post('/api/reset', async (req, res) => {
    try {
        // Clear SQLite
        db.exec(`DROP TABLE IF EXISTS search_data;`);
        db.exec(`DELETE FROM meta WHERE key = 'info';`);
        
        // Clear Neo4j
        const session = driver.session({ database: process.env.NEO4J_DATABASE || 'neo4j' });
        await session.run('MATCH (n:SearchItem) DETACH DELETE n');
        await session.close();

        console.log('Database cleared (Neo4j and SQLite).');
        res.json({ success: true });
    } catch (err) {
        console.error('Reset error:', err);
        res.status(500).json({ error: 'Reset failed' });
    }
});

// ── Shutdown ──────────────────────────────────────────────────────────────────
const server = app.listen(port, () => {
    console.log(`Server listening at http://localhost:${port}`);
});

server.on('error', (err) => {
    if (err.code === 'EADDRINUSE') {
        console.error(`\n❌ Port ${port} is already in use. Another server is still running in the background!`);
        console.error(`Run 'npx kill-port ${port}' or 'killall node' to fix this.\n`);
        process.exit(1);
    }
});

let isShuttingDown = false;
const gracefulShutdown = () => {
    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log('\nShutting down gracefully...');
    
    // Force exit after 1 second instead of 3 seconds to be more responsive
    setTimeout(() => {
        console.error('Could not close connections in time, forcing shutdown');
        process.exit(1);
    }, 1000).unref();

    // Immediately close all keep-alive connections so server.close() doesn't hang!
    if (server.closeAllConnections) {
        server.closeAllConnections();
    }

    server.close(() => {
        console.log('HTTP server closed.');
        try {
            db.close();
            console.log('SQLite database closed.');
        } catch (err) {
            console.error('Error closing DB:', err);
        }
        
        driver.close()
            .then(() => console.log('Neo4j driver closed.'))
            .catch(err => console.error('Error closing Neo4j driver:', err))
            .finally(() => process.exit(0));
    });
};

process.on('SIGINT', gracefulShutdown);
process.on('SIGTERM', gracefulShutdown);
process.on('SIGUSR2', gracefulShutdown); // for nodemon restarts
