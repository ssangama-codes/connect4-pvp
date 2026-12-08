# Connect 4 — Online PvP (public)

A working online two-player Connect 4. Open the URL and play — nothing to install or run on your machine, no accounts, no game server.

## Play

https://ssangama-codes.github.io/connect4-pvp/

1. Enter a display name and click **Create room**.
2. Share the room code or the **Copy invite link** link with the second player.
3. The second player opens that link (or enters the same code) and joins.
4. Click a column (or press keys 1–7) to drop a disc. First to four in a row wins. After the game ends, both players click **Rematch** to play again; the player who went second starts the next game.

If a player reloads the page, the room is resumed from the same browser. If a player disconnects, the other player waits and the game resumes when they reconnect.

## How it works

- Static site: `index.html`, `styles.css`, `app.js`, `game.js`, plus a vendored MQTT client (`mqtt.min.js`). There is no custom game server.
- One peer is the host and is authoritative for the rules (same logic as the server version: turn order, column bounds, full columns, finished games are rejected). The other peer sends requests.
- Messages flow over an anonymous public MQTT relay (`broker.hivemq.com` with `test.mosquitto.org` and `broker.emqx.io` as fallbacks). That relay only forwards messages; it does not hold game state.
- The host publishes the game state on a room topic. Guests subscribe to it.
- Rooms are ephemeral: when a player leaves, the room's retained messages are cleared.

## Local development

Serve this folder with any static file server (e.g. `python3 -m http.server`) and open it in a browser.
