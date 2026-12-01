#!/usr/bin/env node
// Fires on SessionStart and PreInvocation (Antigravity) / SessionStart compact|resume (Claude Code).
// Injects a short reminder to re-read .worktree/{design,progress,working}.md + Architecture.md
// ONLY on session start, /compact, or when transcript size shrinks after context compaction.

import fs from "node:fs";
import path from "node:path";

let raw = "";
try {
  raw = fs.readFileSync(0, "utf8").trim();
} catch {}
const input = raw ? JSON.parse(raw) : {};

const root = (Array.isArray(input.workspacePaths) && input.workspacePaths[0]) || input.cwd || process.cwd();
const wtDir = path.join(root, ".worktree");
const stateFile = path.join(wtDir, ".hook_state.json");

let prevSize = 0;
try {
  prevSize = JSON.parse(fs.readFileSync(stateFile, "utf8")).transcriptSize || 0;
} catch {}

let curSize = 0;
if (input.transcriptPath) {
  try {
    curSize = fs.statSync(input.transcriptPath).size;
  } catch {}
}

if (curSize > 0 && fs.existsSync(wtDir)) {
  try {
    fs.writeFileSync(stateFile, JSON.stringify({ transcriptSize: curSize }));
  } catch {}
}

const event = input.hookEventName || input.hook_event_name || "";
const lastInput = String(input.lastUserInput || "").toLowerCase();
const compacted =
  (prevSize > 0 && curSize > 0 && curSize < prevSize) ||
  lastInput.includes("/compact") ||
  input.source === "compact" ||
  input.source === "resume";

const isStart = event === "SessionStart" || input.invocationNum === 1;
const presentFiles = ["design.md", "progress.md", "working.md"]
  .filter((f) => fs.existsSync(path.join(wtDir, f)))
  .map((f) => `.worktree/${f}`);

if (!compacted && !(isStart && presentFiles.length > 0)) {
  process.stdout.write("{}\n");
  process.exit(0);
}

const targets = [...presentFiles, "Architecture.md"].join(", ");
const msg = `[State Sync] 上下文刚启动或已压缩。动手前先回读 ${targets} 确认需求边界、已完成改动与当前多轮中间态。`;

// Claude Code hook format vs Antigravity hook format
if (input.hook_event_name) {
  process.stdout.write(JSON.stringify({ hookSpecificOutput: { hookEventName: event, additionalContext: msg } }) + "\n");
} else {
  process.stdout.write(JSON.stringify({ injectSteps: [{ systemMessage: { systemMessage: msg } }] }) + "\n");
}
