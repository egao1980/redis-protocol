(defpackage #:redis-protocol
  (:use #:cl)
  (:export
   ;; conditions
   #:redis-error #:redis-error-message #:redis-error-key
   #:redis-protocol-error
   #:redis-server-error #:redis-server-error-code #:signal-server-error
   #:redis-connection-error #:redis-connection-error-cause
   #:redis-watch-error

   ;; RESP3 values and codec
   #:resp-null #:resp-true #:resp-false
   #:resp-error #:resp-error-p #:resp-error-message #:make-resp-error
   #:resp-simple-string #:resp-simple-string-p #:resp-simple-string-value
   #:make-resp-simple-string
   #:resp-map #:resp-map-p #:resp-map-pairs #:make-resp-map
   #:resp-set #:resp-set-p #:resp-set-members #:make-resp-set
   #:encode-resp3 #:decode-resp3
   #:encode-resp3-to-string #:decode-resp3-from-string
   #:encode-resp3-command #:encode-resp3-to-octets #:decode-resp3-from-octets
   #:*max-bulk-length* #:*max-line-length* #:*max-nesting-depth*
   #:wire-text #:utf8-string

   ;; connection
   #:redis-connection
   #:make-redis-connection #:redis-connection-initargs #:with-redis-connection
   #:redis-connection-stream #:redis-connection-send-fn
   #:redis-connection-host #:redis-connection-port #:redis-connection-username
   #:redis-connection-db #:redis-connection-tls #:redis-connection-retries
   #:redis-connection-connected-p
   #:parse-redis-url
   #:reconnect
   #:*extra-timeout*

   ;; calls
   #:redis-call #:command #:command-list #:reply->lisp

   ;; strings / keys / server
   #:redis-get #:redis-set #:redis-mget #:redis-mset #:redis-getdel
   #:redis-incr #:redis-incrby #:redis-decr #:redis-decrby #:redis-incrbyfloat
   #:redis-append #:redis-strlen #:redis-getrange #:redis-setrange
   #:redis-del #:redis-unlink #:redis-exists #:redis-expire #:redis-pexpire
   #:redis-ttl #:redis-pttl #:redis-persist #:redis-type #:redis-keys
   #:redis-scan #:map-scan #:redis-rename
   #:redis-ping #:redis-echo #:redis-dbsize #:redis-flushdb

   ;; hashes
   #:redis-hset #:redis-hsetnx #:redis-hget #:redis-hmget #:redis-hgetall
   #:redis-hdel #:redis-hexists #:redis-hincrby #:redis-hincrbyfloat
   #:redis-hkeys #:redis-hvals #:redis-hlen

   ;; lists
   #:redis-lpush #:redis-rpush #:redis-lpop #:redis-rpop #:redis-lrange
   #:redis-llen #:redis-lindex #:redis-lset #:redis-lrem #:redis-ltrim
   #:redis-lmove #:redis-blpop #:redis-brpop

   ;; sets
   #:redis-sadd #:redis-srem #:redis-smembers #:redis-sismember #:redis-smismember
   #:redis-scard #:redis-spop #:redis-sinter #:redis-sunion #:redis-sdiff

   ;; sorted sets
   #:redis-zadd #:redis-zrem #:redis-zscore #:redis-zincrby #:redis-zrange
   #:redis-zrangebyscore #:redis-zrank #:redis-zrevrank #:redis-zcard
   #:redis-zcount #:redis-zpopmin #:redis-zpopmax

   ;; streams
   #:redis-xadd #:redis-xlen #:redis-xrange #:redis-xrevrange #:redis-xread
   #:redis-xdel #:redis-xtrim
   #:redis-xgroup-create #:redis-xgroup-destroy #:redis-xreadgroup #:redis-xack
   #:redis-xpending

   ;; scripts
   #:redis-eval #:redis-evalsha #:redis-script-load #:redis-script-exists
   #:redis-script-flush
   #:redis-script #:make-redis-script #:redis-script-source #:redis-script-sha
   #:run-script

   ;; pipelines and transactions
   #:redis-pipeline #:with-pipeline #:with-transaction #:with-watch
   #:run-transaction

   ;; pub/sub
   #:redis-publish
   #:redis-subscriber #:make-redis-subscriber #:redis-subscriber-connection
   #:subscribe #:psubscribe #:unsubscribe #:punsubscribe
   #:next-message #:run-subscriber #:stop-subscriber
   #:pubsub-message #:pubsub-message-kind #:pubsub-message-channel
   #:pubsub-message-pattern #:pubsub-message-data))

(in-package #:redis-protocol)

(defvar *extra-timeout* nil
  "Seconds a blocking command (BLPOP, XREAD BLOCK) adds to the connection's
per-command deadline and idle read window.")

(defvar *retry* t
  "NIL inside WITH-WATCH: a dropped socket loses the WATCH, so the command
is not resent on a new connection.")
