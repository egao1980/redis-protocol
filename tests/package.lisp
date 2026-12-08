(defpackage #:redis-protocol/tests
  (:use #:cl #:rove #:redis-protocol))

(in-package #:redis-protocol/tests)

(defun %env (name default)
  (let ((v (uiop:getenv name)))
    (if (and v (plusp (length v))) v default)))

(defun %live-host () (%env "REDIS_TEST_HOST" "127.0.0.1"))
(defun %live-port () (parse-integer (%env "REDIS_TEST_PORT" "6379")))

(defun %live-connection (&key (db 9))
  "A connection to the test server, or NIL when none answers."
  (let ((c (make-redis-connection :host (%live-host) :port (%live-port) :db db
                                  :connect-timeout 2 :retries 0)))
    (handler-case (progn (redis-ping c) c)
      (redis-error () (close c) nil))))

(defun %no-server (what)
  "Skip WHAT, or fail it when REDIS_TEST_REQUIRED is set (CI with a server)."
  (let ((text (format nil "no Redis / Valkey on ~A:~D: ~A" (%live-host) (%live-port) what)))
    (if (uiop:getenv "REDIS_TEST_REQUIRED")
        (fail text)
        (skip text))))

(defmacro with-live ((var &key (db 9)) &body body)
  "Run BODY with VAR on a flushed test database; skip without a server
(REDIS_TEST_HOST / REDIS_TEST_PORT, default 127.0.0.1:6379)."
  `(let ((,var (%live-connection :db ,db)))
     (if (null ,var)
         (%no-server "skipped")
         (unwind-protect (progn (redis-flushdb ,var) ,@body)
           (close ,var)))))
