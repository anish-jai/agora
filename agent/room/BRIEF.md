# Brief: Mini Ed

Build a tiny class discussion board, like Ed, in Go, standard library only, module `minied`:

- an in-memory store behind a `Store` interface: add a post (title, body, author), list posts newest
  first, get one post with its comments, add a comment to a post; safe for concurrent use
- a JSON API:
  - `GET /api/posts`: every post, without comments
  - `POST /api/posts` with `{"title": "...", "body": "...", "author": "..."}`
  - `GET /api/posts/{id}`: one post and its comments
  - `POST /api/posts/{id}/comments` with `{"body": "...", "author": "..."}`
- one web page at `/` (`static/index.html` and `static/app.js`): a list of posts with a "new post" form;
  clicking a post shows its body, its comments and a box to add a comment
- `main.go` wires it together and serves on `:8081`

Keep it small: one file per job, plus tests for the store and the API. Aim for three minutes.

The room, for PLAN.md's block:

- storage: STORAGE_ADDR
- api: API_ADDR
- frontend: FRONTEND_ADDR
