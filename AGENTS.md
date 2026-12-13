# Agent Instructions

Track work in **BB Tasks** under project **QUAID**. Check for an existing task
before opening a new one and mark it in progress when you start work.

## Development Best Practices

Write integration tests instead of examples. Use VCR to record external
interactions when appropriate.

## Landing the Plane (Session Completion)

**When ending a work session**, you MUST complete ALL steps below. Work is NOT complete until `git push` succeeds.

**MANDATORY WORKFLOW:**

1. **Track remaining work** - Create follow-up tasks in QUAID as needed
2. **Run quality gates** (if code changed) - Tests, linters, builds
3. **Update BB Tasks** - Close finished work and update in-progress tasks
4. **PUSH TO REMOTE** - This is MANDATORY:
   ```bash
   git pull --rebase
   git push
   git status  # MUST show "up to date with origin"
   ```
5. **Clean up** - Clear stashes, prune remote branches
6. **Verify** - All changes committed AND pushed
7. **Hand off** - Provide context for next session

**CRITICAL RULES:**
- Work is NOT complete until `git push` succeeds
- NEVER stop before pushing - that leaves work stranded locally
- NEVER say "ready to push when you are" - YOU must push
- If push fails, resolve and retry until it succeeds

