(in-package #:redis-protocol/tests)

;;; Pipelines and transactions over a scripted send-fn: the commands sent
;;; and how replies map back.

(defun %scripted (replies)
  "A connection whose send-fn records each command and answers from REPLIES.
→ (values connection sent-thunk)."
  (let ((sent '()))
    (values (make-redis-connection
             :send-fn (lambda (parts)
                        (push parts sent)
                        (if replies (pop replies) (make-resp-simple-string "OK"))))
            (lambda () (reverse sent)))))

(deftest pipeline-sends-in-order-and-transforms
  (multiple-value-bind (c sent)
      (%scripted (list (make-resp-simple-string "OK") "v" 1 (make-resp-map (list (cons "f" "x")))))
    (let ((results (with-pipeline (p c)
                     (redis-set p "k" "v")
                     (redis-get p "k")
                     (redis-hsetnx p "h" "f" "x")
                     (redis-hgetall p "h"))))
      (ok (equal '(t "v" t (("f" . "x"))) results))
      (ok (equal '(("SET" "k" "v") ("GET" "k") ("HSETNX" "h" "f" "x") ("HGETALL" "h"))
                 (funcall sent))))))

(deftest pipeline-error-replies
  (multiple-value-bind (c) (%scripted (list 1 (make-resp-error "WRONGTYPE nope") 2))
    (let ((results (with-pipeline (p c :raise-on-error nil)
                     (redis-incr p "a") (redis-incr p "b") (redis-incr p "c"))))
      (ok (eql 1 (first results)))
      (ok (typep (second results) 'redis-server-error))
      (ok (eql 2 (third results)))))
  (multiple-value-bind (c sent) (%scripted (list 1 (make-resp-error "ERR x") 2))
    (ok (signals (with-pipeline (p c)
                   (redis-incr p "a") (redis-incr p "b") (redis-incr p "c"))
                 'redis-server-error))
    (ok (= 3 (length (funcall sent))) "every reply is read first")))

(deftest transaction-wraps-multi-exec
  (multiple-value-bind (c sent)
      (%scripted (list (make-resp-simple-string "OK")
                       (make-resp-simple-string "QUEUED") (make-resp-simple-string "QUEUED")
                       (list (make-resp-simple-string "OK") 2)))
    (ok (equal '(t 2) (with-transaction (tx c)
                        (redis-set tx "k" 1)
                        (redis-incr tx "k"))))
    (ok (equal '(("MULTI") ("SET" "k" "1") ("INCR" "k") ("EXEC")) (funcall sent)))))

(deftest transaction-null-exec-is-a-watch-error
  (multiple-value-bind (c)
      (%scripted (list (make-resp-simple-string "OK") (make-resp-simple-string "QUEUED")
                       :resp-null))
    (ok (signals (with-transaction (tx c) (redis-incr tx "k")) 'redis-watch-error))))

(deftest transaction-execabort-names-the-refused-command
  (multiple-value-bind (c)
      (%scripted (list (make-resp-simple-string "OK")
                       (make-resp-error "ERR unknown command 'NOPE'")
                       (make-resp-error "EXECABORT Transaction discarded")))
    (let ((e (handler-case (with-transaction (tx c) (command tx "NOPE" "x"))
               (redis-server-error (e) e))))
      (ok (equal "ERR" (redis-server-error-code e)))
      (ok (equal "x" (redis-error-key e))))))
