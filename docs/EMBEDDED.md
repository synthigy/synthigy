# Embedding Synthigy

An embedded app is **one jar**: your code plus the engine, pulled from Clojars
as a bundle (`com.synthigy/sqlite-bundle`, `postgres-bundle`,
`postgres-clickhouse-bundle`). The same jar runs two ways: on its own
(`java -jar`), or supervised by the `synthigy` CLI, which adds the portal:
first superuser, Stop/Start/Restart, logs, versions and module health.

## 1. Your app is a module

```clojure
;; deps.edn
{:deps {com.synthigy/sqlite-bundle {:mvn/version "0.7.0"}}}
```

Register a patcho (`dev.gersak/patcho`) lifecycle module. Depend on
what you use. The engine starts dependencies first and stops dependents first.

```clojure
(ns my.app
  (:require
   [patcho.lifecycle :as lifecycle]
   [synthigy.server.routes :as routes]))

(defn home [request]
  (when (= :get (:request-method request))
    {:status 200 :headers {"Content-Type" "text/plain"} :body "hello"}))

(lifecycle/register-module!
 :my/app
 {:depends-on [:synthigy/server]
  :start (fn [] (routes/register-prefix! ::home "/" #'home))
  :stop  (fn [] (routes/unregister-prefix! ::home))})
```

Ship exactly **one** bundle on the classpath. Two engines are refused at boot.

A route registered this way runs inside the engine's request context: every
log line it produces carries the request's id and the client's `ip`, and every
audit row the request's id. Work that starts anywhere else — your own HTTP
server, a scheduler — attaches the same context itself:

```clojure
(require '[synthigy.log :as log])

(log/with-ctx {:request-id "import-2026-10-06" :ip "198.51.100.7"}
  (import-orders!))
```

## 2. Run it standalone

```clojure
(ns my.main
  (:gen-class)
  (:require
   [synthigy.main :as main]
   my.app))

(defn -main [& _]
  (main/run (conj (main/profiles "full") :my/app)))
```

`synthigy.main` loads the whole engine your bundle carries. Its `"full"`
profile is the server, the console, Files and Apps; leave out what you do not
want. `run` starts the list itself when it runs alone, and waits for the portal
when the portal runs it (section 3), so one `-main` serves both. Build the jar
AOT with `my.main` as its `Main-Class`.

A module that fails to start does not stop the others. `boot/start!` starts
every module it can, skips the ones that need the failed one, starts audit and
logs, and then throws an error naming each module that did not start. When
`run` starts the list itself, it lets that error out only if the first module,
the server, did not start; a failure in a later module is logged and the engine
runs without it.

On SIGTERM or `System/exit` the modules stop in reverse order, then the
database and the log store, within 8 seconds.

Configuration is environment variables (`SYNTHIGY_SERVER_PORT`, ...). The
SQLite files live in `$SYNTHIGY_HOME/db/`: `synthigy.db`, `audit.db` and
`logs.db`. The engine refuses to start without a master key for its
[encryption](ENCRYPTION.md). `synthigy up` writes one into `.env` the first
time it starts an engine; before that, set your own as
`SYNTHIGY_ENCRYPTION_MASTER_KEY=b64:` followed by the output of
`openssl rand -base64 32`. `synthigy exec` loads the project's
`.synthigy/.env` and runs your jar with the project's `.synthigy/` as its home:

```bash
synthigy exec -- java -jar target/my-app.jar
# first superuser, from the same jar
synthigy exec -- java -cp target/my-app.jar clojure.main -m synthigy.ops superuser add admin <password>
```

## 3. Run it under the portal

Put the jar and your modules in the project's `.synthigy/.env`:

```bash
# the bundle your jar carries
SYNTHIGY_BUNDLE=sqlite
# absolute path
SYNTHIGY_JAR=/abs/path/target/my-app.jar
```

A comment takes a line of its own: after a value, `#` is part of the value.
The database files are in the instance's `db/` folder, next to that `.env`.

```bash
synthigy up      # prints the portal's address
synthigy down
```

With `SYNTHIGY_BUNDLE` set, `synthigy up` starts your jar straight away and
the portal asks for the first superuser. Without it, the portal opens its
setup page, which shows your jar: pick the bundle the jar was built with,
since the jar decides which database drivers exist.

- The portal runs your jar's `Main-Class` (`java -jar`). Your `-main` decides
  what is loaded and started; nothing in `.env` adds to or replaces it.
- Stop stops the engine process. Start runs your jar again.
- The Engine panel shows the version your jar's engine reports and any module
  that failed to start, with its error. The other modules and the console
  still start, and the engine stays up so you can fix it and restart.
