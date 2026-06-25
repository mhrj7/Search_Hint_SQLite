# India City Search Engine: Data Pipeline Architecture

This document explains the complete data ingestion and search pipeline implemented for the India City Search Engine. The architecture leverages **Neo4j** as the primary, highly-structured source of truth, and **SQLite** as an ultra-fast, local in-memory/disk cache to serve thousands of search queries without hitting network latency or Neo4j API rate limits.

---

## 1. The Core Architecture Problem
Originally, fetching autocomplete suggestions directly from a remote Neo4j Aura database for every keystroke would result in:
- High network latency (making the UI feel sluggish).
- Thousands of API calls per minute (potentially hitting Aura instance limits).
- Unnecessary load on the primary graph database for simple text-matching queries.

**The Solution:** An "Ingest to Neo4j, Read from SQLite" architecture. 
- All **writes** (uploads, edits) go to Neo4j.
- All **reads** (searches) go to SQLite.

---

## 2. The Pipeline Workflow

### Step A: Data Ingestion (`/api/upload`)
1. The user uploads a CSV or JSON file containing location data via the frontend.
2. The backend parses the data into memory.
3. **Neo4j Write:** The backend connects to the Neo4j Aura instance and clears out old `SearchItem` nodes. It then uses an efficient `UNWIND` Cypher query to batch-insert thousands of new nodes into the graph database in a single transaction.
4. **SQLite Cache Build:** Once Neo4j successfully commits the data, the backend drops the local SQLite `search_data` table and recreates it. It inserts the exact same data into SQLite and creates an index on `lower_primary` for fast searching.

### Step B: The Fast Search (`/api/search`)
1. As the user types in the search bar, the frontend sends debounced requests (every 200ms) to the `/api/search` endpoint.
2. **Bypassing Neo4j:** The backend **does not** query Neo4j. Instead, it queries the local SQLite database using a `LIKE '%query%'` statement.
3. Because SQLite is local and synchronous (via `better-sqlite3`), the search resolves in milliseconds, providing instant UI feedback.

### Step C: Manual Database Sync (`/api/sync`)
1. If an administrator logs into the Neo4j Workspace and manually modifies the database (e.g., adding a node using `CREATE (n:SearchItem { ... })` or deleting a node), the local SQLite cache becomes outdated.
2. Clicking the **"Sync from Neo4j"** button in the UI triggers the `/api/sync` endpoint.
3. The backend executes a `MATCH (n:SearchItem) RETURN n` query against Neo4j to pull the absolute latest state of the graph.
4. It completely drops the local SQLite cache and rebuilds it using the fresh data pulled from Neo4j.

---

## 3. Technologies & Techniques Used

### Backend & Databases
- **Neo4j Aura & `neo4j-driver`**: Used as the primary graph database. We used parameterised Cypher queries and Session transactions to ensure data integrity during ingestion.
- **SQLite & `better-sqlite3`**: Used as the high-speed cache. We utilized `db.transaction()` for atomic bulk inserts, ensuring the cache rebuilds in a fraction of a second.
- **Node.js & Express**: The backend server routing the API requests.

### Frontend UI/UX
- **Vanilla JS & CSS (Glassmorphism)**: The UI was built with modern CSS techniques (backdrop-filters, conic-gradients) to create a premium "liquid glass" aesthetic.
- **Debouncing**: Search inputs are debounced by 200ms to prevent flooding the backend with requests while typing.
- **Ghost Hinting**: As you type, the frontend auto-completes the nearest matching city in a ghosted text format behind the input.

---

## 4. AI Agent Tools Used During Implementation
To build this pipeline, I utilized several specific tools:
1. **`view_file`**: Used extensively to read `server.js`, `main.js`, `index.html`, and `style.css` without making changes, allowing me to understand the existing codebase.
2. **`grep_search`**: Used to precisely locate specific CSS classes (like `.upload-btn` and `.loader`) and variable declarations across large files instantly.
3. **`write_to_file`**: Used to create new files from scratch, including `.env` for your database credentials and `task.md` / `implementation_plan.md` for project management.
4. **`multi_replace_file_content` & `replace_file_content`**: The core tools used to inject new logic into `server.js` (like adding the `/api/sync` route) and the UI without rewriting the entire file from scratch.
5. **`run_command`**: Used to execute bash commands like `npm install neo4j-driver dotenv` and `node -c server.js` to syntax-check the code.
