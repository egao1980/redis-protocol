(in-package #:redis-protocol)

;;; Pipelines: commands queue on a REDIS-PIPELINE and go in one write.
;;; Transactions are pipelines wrapped in MULTI / EXEC.

(defclass redis-pipeline ()
  ((connection :initarg :connection :reader %pipeline-connection)
   (queue :initform nil :accessor %pipeline-queue)
   (transaction :initarg :transaction :initform nil :reader %pipeline-transaction-p))
  (:documentation
   "Queues typed commands (any REDIS-* function, or COMMAND) for one round
trip. See WITH-PIPELINE and WITH-TRANSACTION."))

(defmethod redis-call ((pipeline redis-pipeline) parts &key (transform #'identity) key)
  (push (list parts transform (or key (second parts))) (%pipeline-queue pipeline))
  pipeline)

(defun %result (reply transform key raise-on-error)
  "One queued command's result: TRANSFORM of REPLY, or for an error reply a
REDIS-SERVER-ERROR (returned with RAISE-ON-ERROR NIL, as redis-py does)."
  (if (resp-error-p reply)
      (let ((condition (make-condition 'redis-server-error
                                       :key key
                                       :message (resp-error-message reply)
                                       :code (%error-code (resp-error-message reply)))))
        (if raise-on-error (error condition) condition))
      (funcall transform reply)))

(defun %results (queue replies raise-on-error)
  ;; Every reply is read before the first error is signalled, so the
  ;; connection stays in step.
  (let ((results (loop for (nil transform key) in queue
                       for reply in replies
                       collect (%result reply transform key nil))))
    (when raise-on-error
      (let ((first-error (find-if (lambda (r) (typep r 'redis-server-error)) results)))
        (when first-error
          (error first-error))))
    results))

(defun %execute-pipeline (pipeline raise-on-error)
  (let ((connection (%pipeline-connection pipeline))
        (queue (reverse (%pipeline-queue pipeline))))
    (setf (%pipeline-queue pipeline) nil)
    (cond
      ((null queue) nil)
      ((not (%pipeline-transaction-p pipeline))
       (%results queue (%call-many connection (mapcar #'first queue)) raise-on-error))
      (t
       (let* ((replies (%call-many connection
                                   (append (list (list "MULTI"))
                                           (mapcar #'first queue)
                                           (list (list "EXEC")))))
              (exec (car (last replies))))
         (cond
           ((resp-error-p exec)
            ;; EXECABORT: a command was refused while queueing. Name it.
            (let ((refused (find-if #'resp-error-p (butlast (rest replies)))))
              (signal-server-error (or refused exec)
                                   :key (and refused
                                             (third (nth (position refused (rest replies))
                                                         queue))))))
           ((eq exec :resp-null)
            (error 'redis-watch-error))
           (t (%results queue exec raise-on-error))))))))

(defmacro with-pipeline ((var connection &key (raise-on-error t)) &body body)
  "Queue the commands BODY sends to VAR, then send them in one write. → the
list of their results, in order. An error reply signals REDIS-SERVER-ERROR
after every reply is read; with RAISE-ON-ERROR NIL it is returned in the
list as a condition object instead. Not atomic: see WITH-TRANSACTION."
  `(let ((,var (make-instance 'redis-pipeline :connection ,connection)))
     ,@body
     (%execute-pipeline ,var ,raise-on-error)))

(defmacro with-transaction ((var connection &key (raise-on-error t)) &body body)
  "Like WITH-PIPELINE, wrapped in MULTI / EXEC: the commands run as one
atomic unit. → their results. A command refused while queueing signals
REDIS-SERVER-ERROR (EXECABORT); a WATCHed key that changed signals
REDIS-WATCH-ERROR (see WITH-WATCH, RUN-TRANSACTION)."
  `(let ((,var (make-instance 'redis-pipeline :connection ,connection :transaction t)))
     ,@body
     (%execute-pipeline ,var ,raise-on-error)))

(defun call-with-watch (connection keys function)
  "WATCH KEYS on CONNECTION, call FUNCTION, UNWATCH on the way out. The
connection's lock is held throughout, so no other thread's command lands
between WATCH and EXEC; a dropped socket is not resent (*RETRY* NIL) since
the WATCH is lost with it."
  (bt2:with-recursive-lock-held ((%lock connection))
    (let ((*retry* nil))
      (%command connection (list* "WATCH" keys))
      (unwind-protect (funcall function)
        (when (redis-connection-connected-p connection)
          (handler-case (%call connection (list "UNWATCH"))
            (redis-connection-error () nil)))))))

(defmacro with-watch ((connection &rest keys) &body body)
  "Run BODY with KEYS under WATCH on CONNECTION (optimistic locking): read
in BODY, then queue writes with WITH-TRANSACTION. A watched key that
another client changed makes EXEC signal REDIS-WATCH-ERROR."
  `(call-with-watch ,connection (list ,@keys) (lambda () ,@body)))

(defun run-transaction (connection function &key watch (attempts 10))
  "redis-py's transaction(): call FUNCTION (no arguments) with WATCH on the
keys in WATCH; FUNCTION reads, then queues writes with WITH-TRANSACTION.
On REDIS-WATCH-ERROR it runs again, up to ATTEMPTS times; then the error
propagates. → FUNCTION's values."
  (loop for attempt from 1
        do (handler-case
               (return (call-with-watch connection watch function))
             (redis-watch-error (e)
               (when (>= attempt attempts)
                 (error e))))))
