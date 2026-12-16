# Sign-in and OAuth

Synthigy is an OAuth 2.1 and OpenID Connect provider. Your applications sign
users in through it and call `/data` with the tokens it issues. Discovery is at
`/.well-known/openid-configuration`.

Step by step, with code: [SIGN_IN.md](SIGN_IN.md).

## Applications

An application is an OAuth **client**, created in the console under
Administration → Apps or with `synthigy iam add-client` ([SIGN_IN.md](SIGN_IN.md)).

- **Public** clients run where a secret cannot be kept: browsers, mobile and
  desktop apps. They sign users in with the authorization code flow.
- **Confidential** clients run on a server and hold a secret. Each has its own
  **service user**: tokens the client gets with its own credentials run as that
  user, with the roles you give it.

A confidential client may run requests as the users who signed in through it
([Acting for a user](#acting-for-a-user)); there is no flag to set.

A client lists the **redirect URIs** it may return to, matched exactly. Loopback
URIs (`http://localhost`, `http://127.0.0.1`) have two exceptions:

- a **native** app (application type `native`) may use
  any port on any of its loopback URIs (RFC 8252);
- for a web client, a loopback URI registered **without** a port
  (`http://localhost/callback`) accepts any port, but only while the engine itself
  runs on localhost. One registered with a port accepts only that port.

A native app never gets a silent `prompt=none` answer: the engine replies
`interaction_required`, because a loopback redirect can't prove which app is
asking (RFC 8252 §8.6). Its redirect origins are also the browser origins
allowed to call the API ([CORS.md](CORS.md)).

## Flows

| Grant | For |
|---|---|
| `authorization_code` | Users signing in through a browser. PKCE with `S256` is required for every client, public or confidential. |
| `client_credentials` | A backend acting as itself. |
| `refresh_token` | Renewing a user's access without signing in again. Request the `offline_access` scope to get one. |
| `urn:ietf:params:oauth:grant-type:device_code` | Devices and CLIs without a browser — `synthigy connect` uses it. The user confirms a code at `/oauth/device/activate`. |

Access tokens are signed JWTs and last **15 minutes**; refresh tokens last
**24 hours**. Both can be changed per client. A signed-in session ends after 24
hours without activity, and after 30 days in any case.

| Endpoint | |
|---|---|
| `GET /oauth/authorize` | Start a sign-in |
| `POST /oauth/token` | Exchange a code, refresh, client credentials, device code |
| `POST /oauth/device/auth` | Start a device sign-in |
| `GET /oauth/userinfo` | Claims of the signed-in user |
| `POST /oauth/introspect` | Check a token |
| `POST /oauth/revoke` | Revoke a token |
| `GET /oauth/jwks` | Public keys that verify tokens |
| `GET,POST /oauth/logout` | Sign out (without `id_token_hint` the user confirms first) |

## APIs, audiences and scopes

An **API** is what tokens are issued for: it has an **audience** and the
**scopes** that can be granted on it. The built-in API is **Synthigy**, with
audience `https://synthigy.com`; `/data` accepts tokens for that audience. Its
scopes are listed in [ACCESS.md](ACCESS.md#scopes). Define your own APIs to
issue tokens for your own services.

## Acting for a user

A backend that serves users — a BFF, a job runner — runs a request as one of
them through that user's **session**. The session id (`sid`) is the whole
input: it names the user, so there is no separate user id to send. A `/data`
body carries `"acting_sid": "<sid>"`, a `/files` request the header
`X-Acting-Session: <sid>`, and a data subscription item `"acting_sid"` too
([FILES.md](FILES.md#http), [DATA.md](DATA.md)). The session's user's own roles
and row rules then apply, not the backend's.

Where the `sid` comes from:

- **A login.** The access token the authorization-code exchange returns carries
  a `sid` claim, and every SDK's login helper hands it back. The user signing in
  through your client is the consent.
- **A seeded session**, for a person with no browser login (an example persona,
  a seed script). A client holding the SUPERUSER role writes an `OAuth Session`
  row through `/data` and uses the row's `xid` as the `sid`. The row has to look
  like a finished login, or the engine's session cleanup removes it within a
  minute:

  | attribute | value |
  |---|---|
  | `id` | a random opaque string; never sent anywhere |
  | `user` | `{"xid": "<the user>"}` |
  | `client` | `{"xid": "<this client's row>"}`: it must be the acting client |
  | `active` | `true` |
  | `started`, `authorized_at` | now |
  | `context` | `{"flow": "seeded"}` |

  A SUPERUSER client's secret is root, so this is for examples and tests, not a
  production recipe. IAM Admin can browse sessions but not write them. Every
  SDK has a `createSession` helper that does this.

What is allowed. Any **confidential** client may act; a public client never
does. The token must be the client's own `client_credentials` token, not a
user's login token. The session must exist, be active and have been issued
through this client. Anything else is refused:

| Code | Meaning |
|---|---|
| `CLIENT_REQUIRED` | the token has no client |
| `CLIENT_NOT_FOUND`, `CLIENT_INACTIVE` | the client is gone or deactivated |
| `PUBLIC_CLIENT_FORBIDDEN` | the client is not confidential |
| `USER_TOKEN_FORBIDDEN` | the token is a user's login token |
| `SESSION_NOT_FOUND`, `SESSION_INACTIVE` | unknown, or logged out, killed or expired |
| `SESSION_CLIENT_MISMATCH` | the session was issued through another client |
| `USER_NOT_FOUND`, `USER_INACTIVE` | the session's user is gone or deactivated |
| `TARGET_FORBIDDEN` | the user holds the root role, or is an App's service user |
| `RECORD_NOT_READABLE` | a subscription names a record the session's user may not read |

All of them are 403, except `USER_NOT_FOUND` (404).

A killed or expired session stops working at once. Acting counts as activity, so
a session an App keeps using stays alive; a session ends at the latest 30 days
after it started. Workers, robots and schedules do not act as people: they run
as their own service user.

Never take the `sid` from the browser. The backend reads it from its own
server-side session; a `sid` the browser can choose lets anyone holding another
user's id act as them.

## Identity providers

Add Google, Microsoft, LinkedIn, GitHub, Facebook, Discord or up to three custom
OpenID Connect providers in the console under Administration → Identity Providers;
it shows the redirect URI to register with the provider. A user can link several
sign-in methods to one account ([Your account](#your-account)).

## Your account

Every user manages their own account at `/oauth/account`, with no role needed:
display name, password, sign-in methods, and the browsers, apps and devices
signed in. A browser gets the account page; signed out, it goes through the
login page first, with a password or a linked provider. Anything else gets
JSON. Link to it from your app as "Manage account":
`/oauth/account?client_id=<your client id>&return=<a redirect URI of that client>`
adds "Back to <app>" (and `back` in the JSON). A `return` that is not one of the
client's registered redirect URIs is ignored.

| Endpoint | |
|---|---|
| `GET /oauth/account` | `profile` (`xid`, `login`, `display_name`, `has_password`), `identities`, `sessions`, `fresh` |
| `POST /oauth/account/profile` | `{"display_name"}`; empty goes back to the default |
| `POST /oauth/account/password` | `{"current_password", "new_password"}`; every session ends, this one too |
| `POST /oauth/account/reauth` | `{"password"}`: confirm it's you |
| `POST /oauth/account/identities/unlink` | `{"xid"}` of a sign-in method |
| `POST /oauth/account/sessions/revoke` | `{"xid"}` of a session, or `{"all_others": true}` |

- Every call acts on the caller; a user named in the body is ignored. The caller
  is a bearer token for the `https://synthigy.com` audience, else the browser's
  sign-in cookie.
- With the cookie, a POST must come from the engine's own pages
  (`Sec-Fetch-Site`, else `Origin`, else `Referer`); anything else gets
  `403 cross_origin`.
- Unlinking and `all_others` need a sign-in within the last 5 minutes (`fresh`),
  else `403 reauth_required`. Confirm with `/oauth/account/reauth`, or with a
  linked provider at
  `/oauth/federated/start?provider=<name>&mode=reauth&return=/oauth/account`.
- A session's handle is its `xid`; the session id itself is never shown.
- A display name is free text, not unique: at most 64 characters, with control
  and format characters (bidi overrides included) removed. The `xid` is what
  identifies a user.
- Errors: `login_required` (with `login_url`), `invalid_token`, `cross_origin`,
  `reauth_required`, `invalid_request`, `invalid_credentials`,
  `password_too_short`, `no_local_credential`, `display_name_too_long`,
  `last_login_method`, `identity_not_found`, `session_not_found`, `missing_xid`.

## See also

- Checking passwords against your own directory: [IAM_CONNECTORS.md](IAM_CONNECTORS.md)
- Your own login pages: [LOGIN_PAGES.md](LOGIN_PAGES.md)
- New accounts and invitation links: [ACCESS.md](ACCESS.md#delegated-administration)
- Public URL and TLS: [PROXY.md](PROXY.md)
