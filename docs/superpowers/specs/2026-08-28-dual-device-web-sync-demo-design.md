# Dual-Device Web Sync Demo Design

## Goal

Add a lightweight browser-based verification console to `bookshelf-api` so two
independent pages can act as devices A and B for the same account. Each page
must use the real shelf pull and upload APIs, retain its own local sync state,
and make cross-device ADD, progress, and REMOVE behavior visible without a
separate frontend build tool.

## Scope

The demo is an operational verification surface, not an end-user reader. It
includes:

- one device per browser tab, selected by `device=A` or `device=B`;
- a shared positive decimal `user_id` in the URL;
- local book state, pending operations, cache version, and last-sync status;
- ADD, progress, and REMOVE controls;
- pull-to-sync on touch devices and an explicit sync command on every viewport;
- an action that opens the peer device with the same account;
- complete pull pagination, tombstone handling, version-stale recovery, and
  stable error-code display.

It does not add user authentication, a general administration console, service
worker/offline installation, or a production reader UI.

## Architecture

The existing Go API serves embedded static assets under `/demo`. The demo uses
plain HTML, CSS, and JavaScript modules, avoiding Node package management and a
separate deployment. Same-origin requests call:

- `GET /api/v1/shelf/list` for full and delta pulls;
- `POST /api/v1/shelf/update` for pending local operations;
- `GET /health/ready` for the displayed service status.

The implementation is split by responsibility:

- a Go demo handler owns embedded assets, media types, the enable switch, and
  HTTP routing;
- a pure JavaScript sync module owns device state, operation construction,
  pagination, delta application, and stale-version retry;
- a DOM module owns gestures, rendering, dialogs, controls, and status text;
- CSS owns the responsive mobile-first device layout.

## Serving And Configuration

`Config` gains `DemoUIEnabled`, loaded from `DEMO_UI_ENABLED`. Direct process
startup defaults it to `false`. Local Compose sets the default to `true`, while
still allowing an explicit environment override.

`httpapi.NewHandler` receives the value through a `WithDemoUI` handler option.
When enabled, these GET routes serve embedded resources:

- `/demo` and `/demo/` serve the application document;
- `/demo/app.css`, `/demo/app.mjs`, `/demo/sync.mjs`, and a local bitmap cover
  fallback serve immutable demo assets.

When disabled, every `/demo` route returns the API's stable JSON `NOT_FOUND`
response. Existing API, health, and metrics routes retain their behavior.

The demo sends `X-User-ID` and a fixed canonical UUID in `X-Device-ID`. It is
therefore intended for the local trusted-header environment. If trusted-header
identity is disabled, synchronization visibly fails with `UNAUTHORIZED`; the
demo must not invent an authentication bypass.

## Device Identity And Local State

Device A and device B map to two fixed canonical UUIDs. The page rejects any
other device query value and any `user_id` that is not a positive JavaScript
safe integer represented as decimal text.

State is stored in `sessionStorage` under a key containing both account and
device. Separate tabs therefore retain independent:

- `cacheVersion`, initially absent;
- canonical books indexed by decimal `book_id`;
- pending operations in creation order;
- last successful sync time.

Rendering overlays pending local operations on canonical books. This makes a
local edit visible immediately while keeping the pending marker until the
server accepts and reconciles it.

## Synchronization Flow

A sync starts from either a downward pull gesture at the top of the list or the
explicit sync command. Only one sync may run per page.

1. If the page has no cache version, perform a full pull and collect every page
   using only the returned `sync_id` and `next_page` values.
2. If pending operations exist, upload them with the page's current cache
   version and device identity.
3. On `CACHE_VER_STALE`, perform a delta pull from the current local version,
   apply the returned updates and tombstones, then retry the same pending batch
   once with the new version.
4. After a successful upload, perform a full pull to reconcile the displayed
   list with the authoritative server state.
5. Without pending operations, perform a delta pull from the local version and
   apply every returned page.
6. Persist state only after each successful protocol step. Remove pending
   operations only after a successful upload response.

An ADD creates a complete shelf item, progress creates a progress operation for
an existing book, and REMOVE creates a tombstone operation. Operation IDs are
canonical random UUIDs and operation timestamps use the browser clock. Book IDs
are positive decimal strings and are generated within JavaScript's safe integer
range for demo-created books.

## Page Design

The page is a quiet, work-focused sync console rather than a marketing page.
It has four unframed regions:

1. A compact header identifies CloudBook, device A or B, account, connection
   state, peer-device action, and sync command.
2. A narrow status band shows cloud cache version, pending count, and last sync.
3. The main list shows a real or fallback bitmap cover, title, author, reading
   progress, last operation, and pending state. Row actions update progress or
   remove the book. Empty, loading, syncing, and error states have stable
   dimensions so the layout does not jump.
4. A compact activity strip reports the most recent protocol result and stable
   server error code. An add command opens a focused modal for book metadata.

Desktop uses a dense centered list. Mobile uses the full viewport with touch
targets, a pull indicator, and a fixed add command that does not cover list
content. Text must wrap without overlapping controls. Colors use neutral UI
surfaces with distinct green success, amber pending, and red error states.

## Error Handling

Network errors, invalid JSON, HTTP errors, and protocol-shape errors keep local
pending operations intact. The activity strip reports a concise Chinese
message and the stable API code when present. A stale version is handled only
once per sync; a second stale response stops and remains visible rather than
looping. Invalid URL identity inputs prevent API calls and show a correction
message.

Pull pagination rejects missing or non-advancing `next_page`, missing
`sync_id`, and responses without a final `cache_ver`. These failures never
partially replace the canonical local list.

## Test Strategy

Development follows red-green-refactor.

JavaScript tests use `node:test` against the pure sync module and prove:

- device/query validation and per-device storage keys;
- full pull pagination and final cache-version capture;
- delta updates and REMOVE tombstones;
- upload request construction and pending preservation on failure;
- one stale-version pull-and-retry cycle;
- no second retry and no partial state commit on malformed responses.

Go tests prove:

- demo routes return `NOT_FOUND` while disabled;
- enabled routes serve the document, modules, stylesheet, and bitmap with the
  expected content types;
- API method and route handling remains unchanged;
- config parsing and Compose configuration expose the enable switch correctly.

Final verification includes all existing unit, race, vet, Node, integration,
Compose, and smoke checks. The rebuilt API is then exercised in a real browser
with separate A and B pages against the running Compose environment. Desktop
and mobile screenshots verify nonblank rendering, no overlap, pull interaction,
ADD synchronization, progress synchronization, and REMOVE synchronization.

## Acceptance Criteria

- Opening device A and its peer-device link creates two independent pages for
  the same account and different canonical device IDs.
- An ADD queued and synced on A appears on B only after B syncs.
- A progress update from B appears on A after A syncs.
- A REMOVE from A disappears from B after B syncs.
- Refreshing either tab restores that device's local state and pending work.
- Touch pull-to-sync and the explicit sync command execute the same protocol.
- The demo is absent when disabled and requires no frontend build step when
  enabled.
