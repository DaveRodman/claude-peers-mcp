import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

// Claude Code treats any Stop-hook exit other than 0 or 2 as an error and shows
// "Stop hook error: Failed with non-blocking status code: No stderr output".
test("Stop hook exits 0 with no output when the peer has no pending messages", () => {
  const home = mkdtempSync(join(tmpdir(), "peers-hook-"));
  // The hook looks for a child of its parent (this test process) running server.ts.
  const fakeServer = Bun.spawn(["bash", "-c", "sleep 30; :", "server.ts"]);
  try {
    mkdirSync(join(home, ".claude-peers-runtime"));
    writeFileSync(join(home, ".claude-peers-runtime", `${fakeServer.pid}.json`),
      JSON.stringify({ peer_id: "peer-a" }));
    const db = new Database(join(home, ".claude-peers.db"));
    db.run("CREATE TABLE peers (id TEXT, summary TEXT, cwd TEXT)");
    db.run("CREATE TABLE messages (id INTEGER, from_id TEXT, to_id TEXT, text TEXT, sent_at TEXT, delivered INTEGER)");
    db.close();

    const run = Bun.spawnSync(["bash", join(import.meta.dir, "hooks/check-messages.sh")], {
      env: { ...process.env, HOME: home },
      stdin: new TextEncoder().encode('{"session_id":"s","stop_hook_active":false}'),
    });
    expect(run.stdout.toString()).toBe("");
    expect(run.exitCode).toBe(0);
  } finally {
    fakeServer.kill();
  }
});
