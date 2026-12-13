BEGIN TRANSACTION;
CREATE TABLE attempts (
                    attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, step TEXT NOT NULL,
                    task_key TEXT NOT NULL, status TEXT NOT NULL, error TEXT,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                );
INSERT INTO "attempts" VALUES('67aa18210e274b1cab91859fbc5b0ed2','run-54bdb01f996f1f7b46d8bb43','number','885110d5c25c3367df7a992eac51e5d0df3526d8044767bbadac2e56826b98e2','succeeded',NULL,'2026-10-27T15:08:58.060898+00:00','2026-10-27T15:08:58.077454+00:00');
CREATE TABLE cache (
                    task_key TEXT PRIMARY KEY, outputs_json TEXT NOT NULL
                );
INSERT INTO "cache" VALUES('885110d5c25c3367df7a992eac51e5d0df3526d8044767bbadac2e56826b98e2','{"number": {"artifact_id": "8120de943697fe98cd26d2c16051009ce399b34ddecf375fcd7bdaf5f2f8489e", "contract": "example.number/v1", "kind": "number", "manifest_sha256": "8120de943697fe98cd26d2c16051009ce399b34ddecf375fcd7bdaf5f2f8489e", "path": "attempts/67aa18210e274b1cab91859fbc5b0ed2/number"}}');
CREATE TABLE events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
                    step TEXT, event TEXT NOT NULL, detail TEXT NOT NULL, created_at TEXT NOT NULL
                );
INSERT INTO "events" VALUES(1,'run-54bdb01f996f1f7b46d8bb43','number','started','67aa18210e274b1cab91859fbc5b0ed2','2026-10-27T15:08:58.062259+00:00');
INSERT INTO "events" VALUES(2,'run-54bdb01f996f1f7b46d8bb43','number','succeeded','67aa18210e274b1cab91859fbc5b0ed2','2026-10-27T15:08:58.078075+00:00');
INSERT INTO "events" VALUES(3,'run-54bdb01f996f1f7b46d8bb43',NULL,'succeeded','','2026-10-27T15:08:58.079420+00:00');
CREATE TABLE runs (
                    run_id TEXT PRIMARY KEY, plan_key TEXT NOT NULL, plan_json TEXT NOT NULL,
                    status TEXT NOT NULL, cancel_requested INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );
INSERT INTO "runs" VALUES('run-54bdb01f996f1f7b46d8bb43','54bdb01f996f1f7b46d8bb437a03c371157813af86afbc8fdd50b5eb209f3345','{"apiVersion": "mivern.pipeline/v1", "steps": {"number": {"cache": "reuse", "inputs": {}, "needs": [], "operation": {"code_sha256": "1111111111111111111111111111111111111111111111111111111111111111", "environment_sha256": "2222222222222222222222222222222222222222222222222222222222222222", "inputs": {}, "operation": "example.number@1", "outputs": {"number": {"contract": "example.number/v1", "kind": "number"}}}, "params": {"value": 7}}}}','succeeded',0,'2026-10-27T15:08:58.078818+00:00');
CREATE TABLE tasks (
                    run_id TEXT NOT NULL, name TEXT NOT NULL, task_key TEXT,
                    status TEXT NOT NULL, attempt_id TEXT, outputs_json TEXT,
                    PRIMARY KEY (run_id, name)
                );
INSERT INTO "tasks" VALUES('run-54bdb01f996f1f7b46d8bb43','number','885110d5c25c3367df7a992eac51e5d0df3526d8044767bbadac2e56826b98e2','succeeded','67aa18210e274b1cab91859fbc5b0ed2','{"number": {"artifact_id": "8120de943697fe98cd26d2c16051009ce399b34ddecf375fcd7bdaf5f2f8489e", "contract": "example.number/v1", "kind": "number", "manifest_sha256": "8120de943697fe98cd26d2c16051009ce399b34ddecf375fcd7bdaf5f2f8489e", "path": "attempts/67aa18210e274b1cab91859fbc5b0ed2/number"}}');
DELETE FROM "sqlite_sequence";
INSERT INTO "sqlite_sequence" VALUES('events',3);
COMMIT;
PRAGMA user_version=1;
