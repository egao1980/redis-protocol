(in-package #:redis-protocol)

;;; Pub/sub on a connection of its own. RESP3 delivers messages and
;;; subscribe confirmations as push frames (>); RESP2 (Redis 5) as arrays.

(defun redis-publish (client channel message)
  "PUBLISH. → number of subscribers that got it."
  (%send client (list "PUBLISH" channel (wire-text message))))

(defstruct (pubsub-message (:constructor %make-pubsub-message (kind channel pattern data)))
  "KIND is :message, :pmessage, :subscribe, :psubscribe, :unsubscribe or
:punsubscribe. DATA is the payload (a count for the confirmations)."
  kind channel pattern data)

(defclass redis-subscriber ()
  ((connection :initarg :connection :reader redis-subscriber-connection)
   (channels :initform (make-hash-table :test #'equal) :reader %channels
             :documentation "channel → handler (or NIL)")
   (patterns :initform (make-hash-table :test #'equal) :reader %patterns)
   (read-lock :initform (bt2:make-lock :name "redis-subscriber read") :reader %read-lock)
   (running :initform nil :accessor %running))
  (:documentation
   "A pub/sub session on a connection of its own (a subscribed RESP2
connection takes no other command). SUBSCRIBE / PSUBSCRIBE with optional
handlers, then NEXT-MESSAGE or RUN-SUBSCRIBER. A dropped connection is
reopened and every channel and pattern subscribed again, as redis-py does."))

(defun make-redis-subscriber (&rest args &key connection &allow-other-keys)
  "A subscriber on CONNECTION, or on a new REDIS-CONNECTION made from ARGS
(MAKE-REDIS-CONNECTION keywords)."
  (make-instance 'redis-subscriber
                 :connection (or connection
                                 (apply #'make-redis-connection
                                        (loop for (k v) on args by #'cddr
                                              unless (eq k :connection)
                                                append (list k v))))))

(defmethod close ((subscriber redis-subscriber) &key abort)
  (declare (ignore abort))
  (setf (%running subscriber) nil)
  (close (redis-subscriber-connection subscriber)))

(defun %subscriber-stream (connection)
  (when (redis-connection-send-fn connection)
    (error 'redis-error :message "pub/sub needs a socket or a stream, not a :send-fn"))
  (%ensure-stream connection))

(defun %send-only (connection parts)
  "Write PARTS without reading a reply: the confirmation arrives as a
message (NEXT-MESSAGE)."
  (bt2:with-recursive-lock-held ((%lock connection))
    (let ((stream (%subscriber-stream connection)))
      (%with-transport-errors (connection)
        (%write-command stream parts)))))

(defun %resubscribe (subscriber)
  "After a reconnect: SUBSCRIBE / PSUBSCRIBE everything again."
  (let ((connection (redis-subscriber-connection subscriber))
        (channels (%hash-keys (%channels subscriber)))
        (patterns (%hash-keys (%patterns subscriber))))
    (when channels (%send-only connection (list* "SUBSCRIBE" channels)))
    (when patterns (%send-only connection (list* "PSUBSCRIBE" patterns)))))

(defun %hash-keys (table)
  (loop for k being the hash-keys of table collect k))

(defun %subscribe (subscriber command table names handler)
  (dolist (name names)
    (setf (gethash name table) handler))
  (when names
    (%send-only (redis-subscriber-connection subscriber) (list* command names)))
  subscriber)

(defun subscribe (subscriber channels &key handler)
  "SUBSCRIBE to CHANNELS (a name or a list). HANDLER, a function of a
PUBSUB-MESSAGE, gets their messages in RUN-SUBSCRIBER."
  (%subscribe subscriber "SUBSCRIBE" (%channels subscriber)
              (if (listp channels) channels (list channels)) handler))

(defun psubscribe (subscriber patterns &key handler)
  "PSUBSCRIBE to glob PATTERNS (a pattern or a list)."
  (%subscribe subscriber "PSUBSCRIBE" (%patterns subscriber)
              (if (listp patterns) patterns (list patterns)) handler))

(defun %unsubscribe (subscriber command table names)
  (let ((names (if (listp names) names (list names))))
    (if names
        (dolist (name names) (remhash name table))
        (clrhash table))
    (%send-only (redis-subscriber-connection subscriber) (list* command names))
    subscriber))

(defun unsubscribe (subscriber &rest channels)
  "UNSUBSCRIBE from CHANNELS (all of them when none is given)."
  (%unsubscribe subscriber "UNSUBSCRIBE" (%channels subscriber) channels))

(defun punsubscribe (subscriber &rest patterns)
  (%unsubscribe subscriber "PUNSUBSCRIBE" (%patterns subscriber) patterns))

(defun %frame->message (frame)
  "A push frame (or RESP2 array) → PUBSUB-MESSAGE, or NIL for any other
push (client tracking)."
  (when (and (consp frame) (stringp (first frame)))
    (let ((kind (find (first frame)
                      '(:message :pmessage :subscribe :psubscribe :unsubscribe
                        :punsubscribe :smessage :ssubscribe :sunsubscribe)
                      :test #'string-equal)))
      (case kind
        ((nil) nil)
        (:pmessage (%make-pubsub-message kind (third frame) (second frame) (fourth frame)))
        (t (%make-pubsub-message kind (second frame) nil (third frame)))))))

(defun %readable-p (connection stream timeout)
  "Wait up to TIMEOUT seconds (NIL: for ever) for input on STREAM."
  (let ((socket (%socket connection)))
    (cond
      ((listen stream) t)
      ((typep socket 'io-socket:deadline-stream)
       (io-socket:wait-readable socket :timeout timeout))
      ((null timeout) t)
      (t nil))))

(defun %read-frame (connection timeout)
  "One frame from the subscriber connection, or NIL when TIMEOUT ran out."
  (let ((stream (%subscriber-stream connection)))
    (when (%readable-p connection stream timeout)
      (let ((done nil))
        (unwind-protect
             (multiple-value-prog1
                 (%with-transport-errors (connection)
                   (values (decode-resp3 stream)))
               (setf done t))
          (unless done
            (%drop-connection connection)))))))

(defun next-message (subscriber &key timeout ignore-subscribe-messages)
  "The next PUBSUB-MESSAGE, waiting up to TIMEOUT seconds (NIL: for ever).
→ NIL when the time ran out. Subscribe confirmations are messages too,
unless IGNORE-SUBSCRIBE-MESSAGES. A dropped connection is reopened once
and its subscriptions restored; a second failure signals
REDIS-CONNECTION-ERROR."
  (let ((connection (redis-subscriber-connection subscriber))
        (end (and timeout (+ (get-internal-real-time)
                             (* timeout internal-time-units-per-second))))
        (reconnected nil))
    (bt2:with-lock-held ((%read-lock subscriber))
      (loop
        (let* ((left (and end (max 0 (/ (- end (get-internal-real-time))
                                        internal-time-units-per-second))))
               (frame (handler-case (%read-frame connection left)
                        (redis-connection-error (e)
                          (when (or reconnected (not (%managed-p connection)))
                            (error e))
                          (setf reconnected t)
                          (%resubscribe subscriber)
                          :retry))))
          (cond
            ((eq frame :retry))
            ((null frame) (return nil))
            (t
             (let ((message (%frame->message frame)))
               (when (and message
                          (not (and ignore-subscribe-messages
                                    (member (pubsub-message-kind message)
                                            '(:subscribe :psubscribe :unsubscribe
                                              :punsubscribe)))))
                 (return message)))))
          (when (and end (>= (get-internal-real-time) end))
            (return nil)))))))

(defun %handler-for (subscriber message)
  (case (pubsub-message-kind message)
    (:message (gethash (pubsub-message-channel message) (%channels subscriber)))
    (:pmessage (gethash (pubsub-message-pattern message) (%patterns subscriber)))))

(defun run-subscriber (subscriber &key default-handler (poll 1/2))
  "Dispatch loop: read messages and call the handler given to SUBSCRIBE /
PSUBSCRIBE for their channel or pattern, else DEFAULT-HANDLER (a function
of a PUBSUB-MESSAGE). Runs until STOP-SUBSCRIBER (from a handler or
another thread; seen within POLL seconds). → NIL. Start it in a thread of
its own for redis-py's run_in_thread."
  (setf (%running subscriber) t)
  (loop while (%running subscriber)
        do (let ((message (next-message subscriber :timeout poll
                                                   :ignore-subscribe-messages t)))
             (when message
               (let ((handler (or (%handler-for subscriber message) default-handler)))
                 (when handler
                   (funcall handler message)))))))

(defun stop-subscriber (subscriber)
  "Make RUN-SUBSCRIBER return."
  (setf (%running subscriber) nil))
