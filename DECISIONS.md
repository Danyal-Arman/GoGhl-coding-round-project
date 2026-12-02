# Decisions

Built a minimal, unstyled React inbox: sign-in via the existing OIDC flow,
workspace selection, newest-first conversation list, ordered message view,
reply submission and status display, claim/close/reopen actions, and a
WebSocket listener that reconnects with the last sequence number. Replies use
the server's existing durable outbound queue and Pigeon worker; the signed-in
API route creates a queued message and returns its client reference. WebSocket
updates refresh the currently visible inbox and messages.

Cut search, pagination, private notes, avatars, message composer features,
and visual design to keep this a usable minimum without adding dependencies.
Assumed the first workspace is a reasonable default, that `sub` is a useful
agent label, and that sending text to the selected contact is sufficient.
The browser holds the last WebSocket sequence only in memory; a page reload
starts replay at zero, relying on the server's event history.

Still limited: reply submission creates a fresh client reference per request,
so retrying after an ambiguous network failure can create a second reply.
The UI reports request and socket failures as plain text and has no logout,
pagination, or message-edit behavior. The web build and both type checks pass;
the browser against running services, reply lifecycle, and multi-instance
replay remain untested.
