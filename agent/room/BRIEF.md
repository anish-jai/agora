# Brief: Standup Board

Build a tiny team standup board in Go, standard library only, module `board`:

- an in-memory task store behind a `Store` interface: add a task, list tasks, move a task between
  `todo`, `doing` and `done`; safe for concurrent use
- a JSON API: `GET /api/tasks`, `POST /api/tasks` with `{"title": "..."}`,
  `POST /api/tasks/{id}/move` with `{"column": "doing"}`
- one web page at `/` (`static/index.html` and `static/app.js`): three columns and an add box
- `main.go` wires it together and serves on `:8081`

Keep it small: one file per job, plus tests for the store and the API. Aim for three minutes.

The room, for PLAN.md's block:

- storage: STORAGE_ADDR
- api: API_ADDR
- frontend: FRONTEND_ADDR
