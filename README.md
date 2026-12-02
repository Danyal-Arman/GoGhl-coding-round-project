# Switchboard

## Run from a clean clone

Requirements: Node.js 22+ and Docker with Compose. The scaffold uses the
MongoDB and Redis services started by Compose. Copy `.env.example` to `.env`
only if you need to change the documented local defaults; the server also
loads those defaults without a `.env` file.

From the repository root, run:

```sh
npm run up
npm run scaffold:install
```

Keep the dependencies running, and start each app in its own terminal:

```sh
npm run scaffold:server
npm run scaffold:web
```

Open <http://localhost:5173>. Sign in through the local mock identity provider.
The web development server proxies the API and WebSocket to the server on
port 4000. To stop the containers, run `npm run down`.

The server can also be started in production mode with `npm run start:server`.
`npm run check` runs the level 1 harness; `npm run check:full` runs the full
available harness. Both checks reset application data.
