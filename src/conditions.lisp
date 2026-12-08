(in-package #:redis-protocol)

(define-condition redis-error (error)
  ((message :initarg :message :reader redis-error-message :initform nil)
   (key :initarg :key :reader redis-error-key :initform nil))
  (:report (lambda (c s)
             (format s "redis error~@[ (~s)~]~@[: ~a~]"
                     (redis-error-key c)
                     (redis-error-message c))))
  (:documentation "Root of every condition redis-protocol signals."))

(define-condition redis-protocol-error (redis-error) ()
  (:documentation
   "A reply or a value that breaks RESP3: bad framing, invalid UTF-8, too
deep, too long, or a value with no wire form."))

(define-condition redis-server-error (redis-error)
  ((code :initarg :code :reader redis-server-error-code :initform nil))
  (:report (lambda (c s)
             (format s "redis server error~@[ (~s)~]: ~a"
                     (redis-error-key c)
                     (redis-error-message c))))
  (:documentation
   "The server answered with an error reply. CODE is its first word
(\"ERR\", \"WRONGTYPE\", \"NOSCRIPT\", \"BUSYGROUP\" ...)."))

(define-condition redis-connection-error (redis-error)
  ((cause :initarg :cause :reader redis-connection-error-cause :initform nil))
  (:report (lambda (c s)
             (format s "redis connection error~@[: ~a~]~@[ (~a)~]"
                     (redis-error-message c)
                     (redis-connection-error-cause c))))
  (:documentation
   "Could not reach the server, or lost the connection. CAUSE is the
transport condition (io-socket, usocket, stream or TLS error), when there
is one."))

(define-condition redis-watch-error (redis-error) ()
  (:report (lambda (c s)
             (format s "redis transaction aborted: a watched key changed~@[ (~s)~]"
                     (redis-error-key c))))
  (:documentation "EXEC returned null: a key under WATCH changed (redis-py WatchError)."))

(defun %error-code (message)
  (let ((end (position #\Space message)))
    (subseq message 0 (or end (length message)))))

(defun signal-server-error (reply &key key)
  "Signal REDIS-SERVER-ERROR for the RESP-ERROR REPLY."
  (let ((message (resp-error-message reply)))
    (error 'redis-server-error :key key :message message
                               :code (%error-code message))))
