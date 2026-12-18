# redis-protocol

Redis / Valkey client over RESP3 for cl-stack: the connection (TCP through [`io-socket`](https://github.com/egao1980/io-protocol), TLS through [`cl-stack-ssl`](https://github.com/egao1980/cl-stack-ssl), `HELLO 3` with `AUTH`, `SELECT`, reconnect), typed commands, pipelines, `MULTI` / `EXEC` / `WATCH`, scripts and pub/sub. [`cache-backend-redis`](https://github.com/egao1980/cache-backend-redis) is built on it.

Alpha. The connection code is the one cache-backend-redis has run for a while; the typed commands are new.

```lisp
(asdf:load-system "redis-protocol")
(use-package :redis-protocol)

;; redis-py: r = redis.Redis(host="127.0.0.1", port=6379, protocol=3, decode_responses=True)
(with-redis-connection (r :url "redis://127.0.0.1:6379/0")
  (redis-set r "k" "v" :ex 60)                  ; → T
  (redis-get r "k")                             ; → "v"
  (redis-hset r "h" "a" 1 "b" 2)                ; → 2
  (redis-hgetall r "h")                         ; → (("a" . "1") ("b" . "2"))
  (redis-zadd r "z" '((1 . "x") (2.5 . "y")))
  (redis-zrange r "z" 0 -1 :withscores t)       ; → (("x" . 1.0d0) ("y" . 2.5d0))
  (redis-xadd r "events" '(("kind" . "click")))  ; → "1733700000000-0"
  (command r "OBJECT" "ENCODING" "k"))          ; any command, raw RESP3 reply
```

## Connection

`make-redis-connection` takes `:host` `:port` `:username` `:password` `:db` `:tls` `:tls-verify` `:tls-ca-file` `:client-name` `:connect-timeout` `:retries` `:retry-delay`, or a `:url` (`redis://`, `rediss://`, read the way redis-py's `from_url` reads it), or a caller's `:stream` / `:send-fn`. It connects on first use; `close` (or `with-redis-connection`) releases the socket. Commands are serialized by a lock. A dropped socket is reopened and the command resent up to `:retries` times (at-least-once, as in redis-py); past that a `redis-connection-error` carries a `reconnect` restart. `:connect-timeout` bounds the connect and each command; a blocking command (`redis-blpop`, `redis-xread :block`) adds its own wait to that.

TLS (`:tls t` or `rediss://`) goes through `cl-stack-ssl:make-tls-client-stream`. `:tls-verify :required` (default) checks the chain and the host name; `:optional`, or `nil` for no check. `:tls-ca-file` (PEM) trusts only its certificates (redis-py's `ssl_ca_certs`), with the stack TLS defaults. A certificate or protocol failure is a `redis-connection-error` whose `cause` is a `cl-stack-ssl:tls-error` (`ssl-verify-error` for a refused certificate, `tls-handshake-error` for the rest).

Since 0.2.1, TLS keeps the same deadline stream as plain TCP. If a peer stops replying during the handshake or a command, `redis-connection-error-cause` preserves the `io-socket:io-read-timeout` and the client drops the connection.

Changed in 0.2.0: a host given as an IP address is checked against the certificate's IP entries (before, cl+ssl matched it like a DNS name). A certificate that does not list that IP now fails with `ssl-verify-error`; `:tls-verify nil` connects without the check. New: `:tls-ca-file`.

## Commands

All take the connection (or a pipeline) first and return plain Lisp data: strings, integers, doubles, `nil` for null, alists for maps, lists for sets.

| group | functions |
|---|---|
| strings | `redis-get` `redis-set` (`:ex :px :exat :pxat :nx :xx :keepttl :get`) `redis-mget` `redis-mset` `redis-getdel` `redis-incr` `redis-incrby` `redis-decr` `redis-decrby` `redis-incrbyfloat` `redis-append` `redis-strlen` `redis-getrange` `redis-setrange` |
| keys | `redis-del` `redis-unlink` `redis-exists` `redis-expire` `redis-pexpire` `redis-ttl` `redis-pttl` `redis-persist` `redis-type` `redis-keys` `redis-scan` `map-scan` `redis-rename` `redis-ping` `redis-echo` `redis-dbsize` `redis-flushdb` |
| hashes | `redis-hset` `redis-hsetnx` `redis-hget` `redis-hmget` `redis-hgetall` `redis-hdel` `redis-hexists` `redis-hincrby` `redis-hincrbyfloat` `redis-hkeys` `redis-hvals` `redis-hlen` |
| lists | `redis-lpush` `redis-rpush` `redis-lpop` `redis-rpop` `redis-lrange` `redis-llen` `redis-lindex` `redis-lset` `redis-lrem` `redis-ltrim` `redis-lmove` `redis-blpop` `redis-brpop` |
| sets | `redis-sadd` `redis-srem` `redis-smembers` `redis-sismember` `redis-smismember` `redis-scard` `redis-spop` `redis-sinter` `redis-sunion` `redis-sdiff` |
| sorted sets | `redis-zadd` `redis-zrem` `redis-zscore` `redis-zincrby` `redis-zrange` (`:byscore :bylex :rev :limit :withscores`) `redis-zrangebyscore` `redis-zrank` `redis-zrevrank` `redis-zcard` `redis-zcount` `redis-zpopmin` `redis-zpopmax` |
| streams | `redis-xadd` `redis-xlen` `redis-xrange` `redis-xrevrange` `redis-xread` `redis-xdel` `redis-xtrim` `redis-xgroup-create` `redis-xgroup-destroy` `redis-xreadgroup` `redis-xack` `redis-xpending` |
| scripts | `redis-eval` `redis-evalsha` `redis-script-load` `redis-script-exists` `redis-script-flush`; `make-redis-script` + `run-script` (EVALSHA, reload on NOSCRIPT, like redis-py's `Script`) |
| anything else | `command` / `command-list` → the raw RESP3 reply; `reply->lisp` converts it |

Stream entries are `(id . ((field . value) ...))`; `redis-xread` / `redis-xreadgroup` take `((key . id) ...)` and return `((key . entries) ...)`, or `nil` when `:block` ran out.

## Pipelines and transactions

```lisp
(with-pipeline (p r)                 ; one write, one read
  (redis-incr p "n")
  (redis-get p "k"))                 ; → (1 "v")

(with-transaction (tx r)             ; MULTI ... EXEC
  (redis-set tx "a" 1)
  (redis-incr tx "a"))               ; → (T 2)

;; redis-py transaction(): WATCH, read, queue; rerun when a watched key changed
(run-transaction r (lambda ()
                     (let ((n (parse-integer (redis-get r "w"))))
                       (with-transaction (tx r) (redis-set tx "w" (1+ n)))))
                 :watch '("w"))
```

An error reply in a pipeline signals `redis-server-error` after every reply is read; `:raise-on-error nil` returns it in the list. A command refused while queueing signals `EXECABORT`; a changed watched key signals `redis-watch-error`.

## Pub/sub

```lisp
(defvar *sub* (make-redis-subscriber :host "127.0.0.1"))
(subscribe *sub* "news" :handler (lambda (m) (print (pubsub-message-data m))))
(psubscribe *sub* "log.*" :handler #'print)
(bt2:make-thread (lambda () (run-subscriber *sub*)))   ; redis-py run_in_thread
(redis-publish r "news" "hi")
(stop-subscriber *sub*)
(next-message *sub* :timeout 1)       ; or poll: a PUBSUB-MESSAGE or NIL
```

A subscriber has a connection of its own. Messages are `pubsub-message` structs (`kind` `channel` `pattern` `data`). A dropped connection is reopened once and every channel and pattern subscribed again, as redis-py does.

## Errors

| situation | condition |
|---|---|
| server error reply | `redis-server-error`, `code` = first word (`ERR`, `WRONGTYPE`, `NOSCRIPT`, `BUSYGROUP` ...), `key` |
| refused / dropped / timed-out connection, TLS failure | `redis-connection-error`, transport condition in `cause`; `reconnect` restart |
| bad RESP3, invalid UTF-8 (with `use-value`), a value with no wire form | `redis-protocol-error` |
| EXEC aborted by `WATCH` | `redis-watch-error` |

All are `redis-error`s.

## Tests

`cl-repo test`. Live tests and redis-py parity need a server on `REDIS_TEST_HOST` / `REDIS_TEST_PORT` (default `127.0.0.1:6379`); without one they skip. They `FLUSHDB` databases 0 and 9: use a scratch server.

```sh
brew install valkey && valkey-server --port 6379 --save "" --appendonly no --daemonize yes
```

CI runs them on ubuntu against `redis-server` from apt (`REDIS_TEST_REQUIRED=1` turns a skip into a failure).

**Parity:** `parity/gen_redis_py.py` runs command scripts (strings, keys, hashes, lists, sets, sorted sets, streams, transactions, scripts, pub/sub) through redis-py's RESP3 parser and freezes the replies in `tests/parity/redis-py.sexp`; `tests/parity-test.lisp` replays them and compares reply by reply (map, double, null, push, error). Regenerate with `uv run --with redis python parity/gen_redis_py.py`.

## License

MIT — see [LICENSE](LICENSE).
