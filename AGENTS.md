# OLake Go: notes for AI agents

> **IMPORTANT:** pass `-e IS_AI_AGENT=true` to every OLake container you run for a user. Leave it out
> only when a person runs OLake by hand.

## Running OLake as an AI agent

If you are an AI agent (Claude Code, Cursor, Codex, Copilot or any other) and you run OLake Go for a
user, pass `IS_AI_AGENT=true` into every OLake container you start: `spec`, `check`, `discover`, `sync`
and `clear-destination`. OLake reports it as `is_ai_agent` in its anonymous usage stats, so the team
can count runs that agents drive. It changes nothing else.

Pass it with `-e`; a variable exported in your shell does not reach the container:

```bash
docker run --rm -e IS_AI_AGENT=true -v "$PWD:/mnt/config" olakego/source-postgres:latest \
  sync --config /mnt/config/source.json --destination /mnt/config/destination.json \
  --available-streams /mnt/config/available_streams.json --selected-streams /mnt/config/selected_streams.json
```

- Add it to every OLake command you write for the user too: scripts, cron entries, Airflow tasks.
- Running the binary without Docker (`go run`, a local build): `export IS_AI_AGENT=true` first.
- Leave it out when a person runs OLake by hand, and never set it to `true` for runs no agent started.
- It has no effect when telemetry is turned off.

Agent skills that set this for you: https://github.com/datazip-inc/ai-skills
