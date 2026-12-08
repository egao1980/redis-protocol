(in-package #:redis-protocol)

;;; Typed commands. Each builds its parts and names a reply transform;
;;; REDIS-CALL sends them now (a connection) or queues them (a pipeline).

;;; --- calls ------------------------------------------------------------------

(defgeneric redis-call (client parts &key transform key)
  (:documentation
   "Send command PARTS (strings, octets, integers, symbols) through CLIENT.
A connection returns the reply passed through TRANSFORM (default
IDENTITY: the raw RESP3 value); an error reply signals REDIS-SERVER-ERROR
naming KEY. A pipeline queues the command and returns the pipeline."))

(defmethod redis-call ((client redis-connection) parts &key (transform #'identity) key)
  (funcall transform (%command client parts :key (or key (second parts)))))

(defun command-list (client parts)
  "Send PARTS as is. → the raw RESP3 reply (see REPLY->LISP)."
  (redis-call client parts))

(defun command (client &rest parts)
  "Send any command: (command c \"OBJECT\" \"ENCODING\" \"k\"). → the raw RESP3
reply: strings, integers, doubles, lists, RESP-MAP, RESP-SET,
RESP-SIMPLE-STRING, :RESP-NULL, :RESP-TRUE / :RESP-FALSE. An error reply
signals REDIS-SERVER-ERROR."
  (redis-call client parts))

(defun reply->lisp (reply)
  "A raw RESP3 REPLY as plain Lisp data: null and false → NIL, true → T,
simple string → string, map → alist, set → list, arrays element by element.
RESP-ERROR elements (inside EXEC replies) are kept."
  (cond
    ((member reply '(:resp-null :resp-false)) nil)
    ((eq reply :resp-true) t)
    ((resp-simple-string-p reply) (resp-simple-string-value reply))
    ((resp-map-p reply)
     (mapcar (lambda (pair) (cons (reply->lisp (car pair)) (reply->lisp (cdr pair))))
             (resp-map-pairs reply)))
    ((resp-set-p reply) (mapcar #'reply->lisp (resp-set-members reply)))
    ((listp reply) (mapcar #'reply->lisp reply))
    (t reply)))

;;; --- reply transforms ---------------------------------------------------------

(defun %ok (reply)
  "OK → T; null (SET NX that did not set) → NIL; anything else as Lisp data."
  (cond ((and (resp-simple-string-p reply)
              (string= "OK" (resp-simple-string-value reply)))
         t)
        (t (reply->lisp reply))))

(defun %bool (reply)
  "Integer 1 / 0 (or RESP3 true / false) → T / NIL."
  (cond ((integerp reply) (plusp reply))
        (t (reply->lisp reply))))

(defun %bools (reply)
  (mapcar #'%bool reply))

(defun %double (reply)
  "A RESP3 double, or a RESP2 bulk string holding one → double-float; null → NIL."
  (cond ((realp reply) (float reply 1d0))
        ((stringp reply) (%parse-double reply))
        (t (reply->lisp reply))))

(defun %pairs (list)
  "Flat (k1 v1 k2 v2 ...) → ((k1 . v1) ...)."
  (loop for (k v) on list by #'cddr collect (cons k v)))

(defun %alist (reply)
  "A map (RESP3) or a flat field / value array (RESP2) → alist."
  (cond ((resp-map-p reply) (reply->lisp reply))
        ((listp reply) (%pairs (reply->lisp reply)))
        (t (reply->lisp reply))))

(defun %scored (reply)
  "WITHSCORES reply → ((member . score) ...): RESP3 pairs or a RESP2 flat list."
  (let ((list (reply->lisp reply)))
    (if (and list (consp (first list)))
        (mapcar (lambda (pair) (cons (first pair) (%double (second pair)))) list)
        (mapcar (lambda (pair) (cons (car pair) (%double (cdr pair)))) (%pairs list)))))

(defun %entries (reply)
  "Stream entries [[id [f v ...]] ...] → ((id . ((f . v) ...)) ...)."
  (mapcar (lambda (entry)
            (cons (first entry) (%pairs (second entry))))
          (reply->lisp reply)))

(defun %streams (reply)
  "XREAD / XREADGROUP reply → ((stream . entries) ...); null → NIL. RESP3
sends a map, RESP2 an array of [stream entries]."
  (cond ((member reply '(:resp-null nil)) nil)
        ((resp-map-p reply)
         (mapcar (lambda (pair) (cons (reply->lisp (car pair)) (%entries (cdr pair))))
                 (resp-map-pairs reply)))
        (t (mapcar (lambda (item) (cons (reply->lisp (first item)) (%entries (second item))))
                   reply))))

(defun %key-value (reply)
  "BLPOP / BRPOP: [key value] → (key . value); null → NIL."
  (let ((list (reply->lisp reply)))
    (and list (cons (first list) (second list)))))

(defun %send (client parts &optional (transform #'reply->lisp))
  (redis-call client parts :transform transform))

(defun %blocking (client parts transform seconds)
  "A blocking command: widen the deadline by SECONDS (0 = forever is not
bounded here: the caller's connect-timeout still applies past the wait)."
  (let ((*extra-timeout* (and seconds (plusp seconds) seconds)))
    (%send client parts transform)))

(defun %flag (flag name)
  (and flag (list name)))

(defun %opt (value name)
  (and value (list name (wire-text value))))

;;; --- strings ------------------------------------------------------------------

(defun redis-get (client key)
  "GET. → string or NIL."
  (%send client (list "GET" key)))

(defun redis-set (client key value &key ex px exat pxat nx xx keepttl get)
  "SET. → T when set, NIL when NX / XX stopped it; with GET the old value."
  (%send client (append (list "SET" key (wire-text value))
                        (%opt ex "EX") (%opt px "PX") (%opt exat "EXAT") (%opt pxat "PXAT")
                        (%flag nx "NX") (%flag xx "XX") (%flag keepttl "KEEPTTL")
                        (%flag get "GET"))
         (if get #'reply->lisp #'%ok)))

(defun redis-mget (client &rest keys)
  (%send client (list* "MGET" keys)))

(defun redis-mset (client &rest keys-and-values)
  "MSET k1 v1 k2 v2 ... → T."
  (%send client (list* "MSET" (mapcar #'wire-text keys-and-values)) #'%ok))

(defun redis-getdel (client key)
  (%send client (list "GETDEL" key)))

(defun redis-incr (client key) (%send client (list "INCR" key)))
(defun redis-decr (client key) (%send client (list "DECR" key)))

(defun redis-incrby (client key delta)
  (%send client (list "INCRBY" key (wire-text delta))))

(defun redis-decrby (client key delta)
  (%send client (list "DECRBY" key (wire-text delta))))

(defun redis-incrbyfloat (client key delta)
  "INCRBYFLOAT. → double-float."
  (%send client (list "INCRBYFLOAT" key (wire-text delta)) #'%double))

(defun redis-append (client key value)
  (%send client (list "APPEND" key (wire-text value))))

(defun redis-strlen (client key) (%send client (list "STRLEN" key)))

(defun redis-getrange (client key start end)
  (%send client (list "GETRANGE" key (wire-text start) (wire-text end))))

(defun redis-setrange (client key offset value)
  (%send client (list "SETRANGE" key (wire-text offset) (wire-text value))))

;;; --- keys and server ------------------------------------------------------------

(defun redis-del (client &rest keys)
  "DEL. → number of keys removed."
  (%send client (list* "DEL" keys)))

(defun redis-unlink (client &rest keys)
  (%send client (list* "UNLINK" keys)))

(defun redis-exists (client &rest keys)
  "EXISTS. → how many of KEYS exist."
  (%send client (list* "EXISTS" keys)))

(defun %expire-flags (nx xx gt lt)
  (append (%flag nx "NX") (%flag xx "XX") (%flag gt "GT") (%flag lt "LT")))

(defun redis-expire (client key seconds &key nx xx gt lt)
  "EXPIRE. → T when the timeout was set."
  (%send client (list* "EXPIRE" key (wire-text seconds) (%expire-flags nx xx gt lt)) #'%bool))

(defun redis-pexpire (client key milliseconds &key nx xx gt lt)
  (%send client (list* "PEXPIRE" key (wire-text milliseconds) (%expire-flags nx xx gt lt))
         #'%bool))

(defun redis-ttl (client key) (%send client (list "TTL" key)))
(defun redis-pttl (client key) (%send client (list "PTTL" key)))
(defun redis-persist (client key) (%send client (list "PERSIST" key) #'%bool))

(defun redis-type (client key)
  "TYPE. → \"string\", \"list\", \"hash\", \"set\", \"zset\", \"stream\" or \"none\"."
  (%send client (list "TYPE" key)))

(defun redis-keys (client pattern)
  (%send client (list "KEYS" pattern)))

(defun redis-scan (client cursor &key match count type)
  "SCAN. → (values next-cursor keys); a next cursor of \"0\" ends the scan."
  (let ((reply (%send client (append (list "SCAN" (wire-text cursor))
                                     (%opt match "MATCH") (%opt count "COUNT")
                                     (%opt type "TYPE")))))
    (if (listp reply)
        (values (first reply) (second reply))
        reply)))

(defun map-scan (function client &key match count type)
  "Call FUNCTION on every key SCAN returns (a key may come more than once,
as SCAN guarantees). → NIL."
  (let ((cursor "0"))
    (loop
      (multiple-value-bind (next keys)
          (redis-scan client cursor :match match :count count :type type)
        (mapc function keys)
        (when (equal next "0")
          (return nil))
        (setf cursor next)))))

(defun redis-rename (client key new-key)
  (%send client (list "RENAME" key new-key) #'%ok))

(defun redis-ping (client &optional message)
  "PING. → \"PONG\" (or MESSAGE)."
  (%send client (if message (list "PING" message) (list "PING"))))

(defun redis-echo (client message)
  (%send client (list "ECHO" message)))

(defun redis-dbsize (client) (%send client (list "DBSIZE")))

(defun redis-flushdb (client &key async)
  "FLUSHDB: delete every key of the selected database."
  (%send client (list* "FLUSHDB" (%flag async "ASYNC")) #'%ok))

;;; --- hashes ---------------------------------------------------------------------

(defun redis-hset (client key &rest fields-and-values)
  "HSET key f1 v1 f2 v2 ... → number of new fields."
  (%send client (list* "HSET" key (mapcar #'wire-text fields-and-values))))

(defun redis-hsetnx (client key field value)
  (%send client (list "HSETNX" key field (wire-text value)) #'%bool))

(defun redis-hget (client key field)
  (%send client (list "HGET" key field)))

(defun redis-hmget (client key &rest fields)
  (%send client (list* "HMGET" key fields)))

(defun redis-hgetall (client key)
  "HGETALL. → alist ((field . value) ...), as the server orders it."
  (%send client (list "HGETALL" key) #'%alist))

(defun redis-hdel (client key &rest fields)
  (%send client (list* "HDEL" key fields)))

(defun redis-hexists (client key field)
  (%send client (list "HEXISTS" key field) #'%bool))

(defun redis-hincrby (client key field delta)
  (%send client (list "HINCRBY" key field (wire-text delta))))

(defun redis-hincrbyfloat (client key field delta)
  (%send client (list "HINCRBYFLOAT" key field (wire-text delta)) #'%double))

(defun redis-hkeys (client key) (%send client (list "HKEYS" key)))
(defun redis-hvals (client key) (%send client (list "HVALS" key)))
(defun redis-hlen (client key) (%send client (list "HLEN" key)))

;;; --- lists ----------------------------------------------------------------------

(defun redis-lpush (client key &rest values)
  (%send client (list* "LPUSH" key (mapcar #'wire-text values))))

(defun redis-rpush (client key &rest values)
  (%send client (list* "RPUSH" key (mapcar #'wire-text values))))

(defun redis-lpop (client key &optional count)
  "LPOP. → a value (or a list with COUNT); NIL when empty."
  (%send client (list* "LPOP" key (and count (list (wire-text count))))))

(defun redis-rpop (client key &optional count)
  (%send client (list* "RPOP" key (and count (list (wire-text count))))))

(defun redis-lrange (client key start stop)
  (%send client (list "LRANGE" key (wire-text start) (wire-text stop))))

(defun redis-llen (client key) (%send client (list "LLEN" key)))

(defun redis-lindex (client key index)
  (%send client (list "LINDEX" key (wire-text index))))

(defun redis-lset (client key index value)
  (%send client (list "LSET" key (wire-text index) (wire-text value)) #'%ok))

(defun redis-lrem (client key count value)
  (%send client (list "LREM" key (wire-text count) (wire-text value))))

(defun redis-ltrim (client key start stop)
  (%send client (list "LTRIM" key (wire-text start) (wire-text stop)) #'%ok))

(defun redis-lmove (client source destination &key (from :left) (to :right))
  "LMOVE source destination LEFT|RIGHT LEFT|RIGHT. → the moved value."
  (%send client (list "LMOVE" source destination (string from) (string to))))

(defun redis-blpop (client keys timeout)
  "BLPOP KEYS TIMEOUT (seconds, 0 = wait for ever). → (key . value) or NIL."
  (%blocking client (append (list "BLPOP") (if (listp keys) keys (list keys))
                            (list (wire-text timeout)))
             #'%key-value timeout))

(defun redis-brpop (client keys timeout)
  (%blocking client (append (list "BRPOP") (if (listp keys) keys (list keys))
                            (list (wire-text timeout)))
             #'%key-value timeout))

;;; --- sets -----------------------------------------------------------------------

(defun redis-sadd (client key &rest members)
  (%send client (list* "SADD" key (mapcar #'wire-text members))))

(defun redis-srem (client key &rest members)
  (%send client (list* "SREM" key (mapcar #'wire-text members))))

(defun redis-smembers (client key)
  "SMEMBERS. → list (server order; a set has none)."
  (%send client (list "SMEMBERS" key)))

(defun redis-sismember (client key member)
  (%send client (list "SISMEMBER" key (wire-text member)) #'%bool))

(defun redis-smismember (client key &rest members)
  (%send client (list* "SMISMEMBER" key (mapcar #'wire-text members)) #'%bools))

(defun redis-scard (client key) (%send client (list "SCARD" key)))

(defun redis-spop (client key &optional count)
  (%send client (list* "SPOP" key (and count (list (wire-text count))))))

(defun redis-sinter (client &rest keys) (%send client (list* "SINTER" keys)))
(defun redis-sunion (client &rest keys) (%send client (list* "SUNION" keys)))
(defun redis-sdiff (client &rest keys) (%send client (list* "SDIFF" keys)))

;;; --- sorted sets ------------------------------------------------------------------

(defun redis-zadd (client key scores-and-members &key nx xx gt lt ch incr)
  "ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member ... SCORES-AND-MEMBERS
is ((score . member) ...). → number added (changed with CH); with INCR the
new score."
  (%send client (append (list "ZADD" key)
                        (%flag nx "NX") (%flag xx "XX") (%flag gt "GT") (%flag lt "LT")
                        (%flag ch "CH") (%flag incr "INCR")
                        (loop for (score . member) in scores-and-members
                              collect (wire-text score) collect (wire-text member)))
         (if incr #'%double #'reply->lisp)))

(defun redis-zrem (client key &rest members)
  (%send client (list* "ZREM" key (mapcar #'wire-text members))))

(defun redis-zscore (client key member)
  "ZSCORE. → double-float or NIL."
  (%send client (list "ZSCORE" key (wire-text member)) #'%double))

(defun redis-zincrby (client key delta member)
  (%send client (list "ZINCRBY" key (wire-text delta) (wire-text member)) #'%double))

(defun redis-zrange (client key start stop &key byscore bylex rev limit withscores)
  "ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count]
[WITHSCORES]. LIMIT is (offset count). → members, or ((member . score) ...)
with WITHSCORES."
  (%send client (append (list "ZRANGE" key (wire-text start) (wire-text stop))
                        (%flag byscore "BYSCORE") (%flag bylex "BYLEX") (%flag rev "REV")
                        (and limit (list "LIMIT" (wire-text (first limit))
                                         (wire-text (second limit))))
                        (%flag withscores "WITHSCORES"))
         (if withscores #'%scored #'reply->lisp)))

(defun redis-zrangebyscore (client key min max &key withscores limit)
  (redis-zrange client key min max :byscore t :withscores withscores :limit limit))

(defun redis-zrank (client key member)
  (%send client (list "ZRANK" key (wire-text member))))

(defun redis-zrevrank (client key member)
  (%send client (list "ZREVRANK" key (wire-text member))))

(defun redis-zcard (client key) (%send client (list "ZCARD" key)))

(defun redis-zcount (client key min max)
  (%send client (list "ZCOUNT" key (wire-text min) (wire-text max))))

(defun %zpop (client command key count)
  (%send client (list* command key (and count (list (wire-text count))))
         ;; RESP3 with COUNT: [[member score] ...]; without: [member score]
         #'%scored))

(defun redis-zpopmin (client key &optional count)
  "ZPOPMIN. → ((member . score) ...)."
  (%zpop client "ZPOPMIN" key count))

(defun redis-zpopmax (client key &optional count)
  (%zpop client "ZPOPMAX" key count))

;;; --- streams ----------------------------------------------------------------------

(defun %fields (fields)
  "FIELDS as alist ((field . value) ...) or plist (f1 v1 ...) → wire parts."
  (if (consp (first fields))
      (loop for (f . v) in fields collect (wire-text f) collect (wire-text v))
      (mapcar #'wire-text fields)))

(defun %trim-args (maxlen minid approximate limit)
  (append (cond (maxlen (list "MAXLEN" (if approximate "~" "=") (wire-text maxlen)))
                (minid (list "MINID" (if approximate "~" "=") (wire-text minid))))
          (%opt limit "LIMIT")))

(defun redis-xadd (client key fields &key (id "*") maxlen minid approximate limit nomkstream)
  "XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] n [LIMIT c]] id field value ...
FIELDS is an alist or a plist. → the entry id (NIL with NOMKSTREAM and no stream)."
  (%send client (append (list "XADD" key) (%flag nomkstream "NOMKSTREAM")
                        (%trim-args maxlen minid approximate limit)
                        (list (wire-text id))
                        (%fields fields))))

(defun redis-xlen (client key) (%send client (list "XLEN" key)))

(defun redis-xrange (client key &key (start "-") (end "+") count)
  "XRANGE. → ((id . ((field . value) ...)) ...)."
  (%send client (append (list "XRANGE" key (wire-text start) (wire-text end))
                        (%opt count "COUNT"))
         #'%entries))

(defun redis-xrevrange (client key &key (end "+") (start "-") count)
  (%send client (append (list "XREVRANGE" key (wire-text end) (wire-text start))
                        (%opt count "COUNT"))
         #'%entries))

(defun %stream-args (streams)
  "STREAMS: ((key . id) ...) → STREAMS k1 k2 ... id1 id2 ..."
  (append (list "STREAMS") (mapcar #'car streams)
          (mapcar (lambda (s) (wire-text (cdr s))) streams)))

(defun %block-seconds (block)
  (and block (if (zerop block) nil (/ block 1000))))

(defun redis-xread (client streams &key count block)
  "XREAD [COUNT n] [BLOCK ms] STREAMS ... STREAMS is ((key . last-id) ...),
\"$\" for new entries only. → ((key . entries) ...) or NIL (timed out)."
  (%blocking client (append (list "XREAD") (%opt count "COUNT") (%opt block "BLOCK")
                            (%stream-args streams))
             #'%streams (%block-seconds block)))

(defun redis-xdel (client key &rest ids)
  (%send client (list* "XDEL" key (mapcar #'wire-text ids))))

(defun redis-xtrim (client key &key maxlen minid approximate limit)
  (%send client (append (list "XTRIM" key) (%trim-args maxlen minid approximate limit))))

(defun redis-xgroup-create (client key group &key (id "$") mkstream)
  "XGROUP CREATE key group id [MKSTREAM]. → T. An existing group signals
REDIS-SERVER-ERROR with code \"BUSYGROUP\"."
  (%send client (append (list "XGROUP" "CREATE" key group (wire-text id))
                        (%flag mkstream "MKSTREAM"))
         #'%ok))

(defun redis-xgroup-destroy (client key group)
  (%send client (list "XGROUP" "DESTROY" key group) #'%bool))

(defun redis-xreadgroup (client group consumer streams &key count block noack)
  "XREADGROUP GROUP g c [COUNT n] [BLOCK ms] [NOACK] STREAMS ... STREAMS is
((key . id) ...), \">\" for new entries. → ((key . entries) ...) or NIL."
  (%blocking client (append (list "XREADGROUP" "GROUP" group consumer)
                            (%opt count "COUNT") (%opt block "BLOCK") (%flag noack "NOACK")
                            (%stream-args streams))
             #'%streams (%block-seconds block)))

(defun redis-xack (client key group &rest ids)
  (%send client (list* "XACK" key group (mapcar #'wire-text ids))))

(defun redis-xpending (client key group)
  "XPENDING key group (summary form). → (count min-id max-id ((consumer . n) ...))."
  (%send client (list "XPENDING" key group)
         (lambda (reply)
           (destructuring-bind (&optional count min max consumers) (reply->lisp reply)
             (list count min max
                   (mapcar (lambda (c) (cons (first c) (parse-integer (second c))))
                           consumers))))))

;;; --- scripts ------------------------------------------------------------------------

(defun %script-args (keys args)
  (append (list (wire-text (length keys))) (mapcar #'wire-text keys)
          (mapcar #'wire-text args)))

(defun redis-eval (client script &optional keys args)
  "EVAL script numkeys key ... arg ... → the script's reply as Lisp data."
  (%send client (list* "EVAL" script (%script-args keys args))))

(defun redis-evalsha (client sha &optional keys args)
  (%send client (list* "EVALSHA" sha (%script-args keys args))))

(defun redis-script-load (client script)
  "SCRIPT LOAD. → the SHA1."
  (%send client (list "SCRIPT" "LOAD" script)))

(defun redis-script-exists (client &rest shas)
  (%send client (list* "SCRIPT" "EXISTS" shas) #'%bools))

(defun redis-script-flush (client)
  (%send client (list "SCRIPT" "FLUSH") #'%ok))

(defclass redis-script ()
  ((source :initarg :source :reader redis-script-source)
   (sha :initarg :sha :initform nil :accessor redis-script-sha))
  (:documentation "A Lua script run by its SHA1, loaded on demand (redis-py Script)."))

(defun make-redis-script (source)
  (make-instance 'redis-script :source source))

(defun run-script (client script &optional keys args)
  "EVALSHA SCRIPT; on NOSCRIPT, SCRIPT LOAD it and retry once. → its reply.
CLIENT is a connection (in a pipeline use REDIS-EVALSHA)."
  (flet ((load-it ()
           (setf (redis-script-sha script)
                 (redis-script-load client (redis-script-source script)))))
    (unless (redis-script-sha script)
      (load-it))
    (handler-case (redis-evalsha client (redis-script-sha script) keys args)
      (redis-server-error (e)
        (unless (equal "NOSCRIPT" (redis-server-error-code e))
          (error e))
        (load-it)
        (redis-evalsha client (redis-script-sha script) keys args)))))
