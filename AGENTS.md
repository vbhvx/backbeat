<!-- senior-loop -->
# Backbeat
Background jobs, signed webhooks and multi-step workflows on Postgres.

## Stack
React, Vite, Fastify, PostgreSQL (`pg`), TypeScript, Zod, Vitest

## Run locally
```bash
npm install
cp -n .env.example .env   # then fill it in
npm run migrate
npm run build
npm run worker   # separate terminal
npm run api   # separate terminal
```

## Check your work
```bash
npm test
npm run typecheck
```
Check which database the tests use before running them, and never point them at data you want to keep.

## Layout
- `apps/`: platform, web
- `bench/`
- `packages/`: cadence, core, knock, railyard, riff
- `scripts/`

## Rules
- Before writing code, explain your plan in plain English and wait for my OK.
- Make small changes: one slice a user can do end to end, readable in about two minutes.
- Never delete or rewrite files I did not mention.
- No new libraries, and no changes to stored data shapes, without asking.
- If the same bug survives two fixes, stop and tell me what you learned so I can restart clean.
- In your summary, point me to every changed line that touches money, deletes or reshapes data, controls access, or sends data outside the app.

## Done means
Tests and typecheck pass where the project has them, and I have opened the page and seen it work.
