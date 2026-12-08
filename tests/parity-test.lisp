(in-package #:redis-protocol/tests)

;;; Replay the scripts frozen by parity/gen_redis_py.py (redis-py, RESP3)
;;; against the live server and compare reply by reply. redis-py reads a
;;; RESP3 set as a list, so a set is compared to its array without order;
;;; redis-py drops the code of an error, so errors match by containment.

(defun %fixture ()
  (with-open-file (in (asdf:system-relative-pathname "redis-protocol"
                                                     "tests/parity/redis-py.sexp")
                      :external-format :utf-8)
    (with-standard-io-syntax
      (let ((*read-eval* nil)
            (*package* (find-package '#:redis-protocol/tests)))
        (read in)))))

(defun %tag (reply)
  (cond
    ((resp-error-p reply) (list :error (resp-error-message reply)))
    ((eq reply :resp-null) :null)
    ((eq reply :resp-true) '(:bool t))
    ((eq reply :resp-false) '(:bool nil))
    ((integerp reply) (list :int reply))
    ((floatp reply) (list :double reply))
    ((stringp reply) (list :str reply))
    ((resp-simple-string-p reply) (list :str (resp-simple-string-value reply)))
    ((resp-map-p reply)
     (list* :map (mapcar (lambda (p) (list (%tag (car p)) (%tag (cdr p))))
                         (resp-map-pairs reply))))
    ((resp-set-p reply) (list* :set (mapcar #'%tag (resp-set-members reply))))
    ((listp reply) (list* :array (mapcar #'%tag reply)))
    (t (list :unknown reply))))

(defun %same-bag-p (expected got test)
  (and (= (length expected) (length got))
       (let ((left (copy-list got)))
         (every (lambda (e)
                  (let ((hit (find-if (lambda (g) (funcall test e g)) left)))
                    (when hit (setf left (remove hit left :count 1 :test #'eq)) t)))
                expected))))

(defun %agree-p (expected got)
  (cond
    ((and (consp expected) (eq :double (first expected)))
     (and (consp got) (eq :double (first got))
          (= (redis-protocol::%parse-double (second expected)) (second got))))
    ((and (consp expected) (eq :error (first expected)))
     (and (consp got) (eq :error (first got))
          ;; redis-py drops the code; servers differ in trailing hints
          ;; (Valkey 9 / Redis 8 NOSCRIPT), so the text must be contained.
          (search (second expected) (second got))))
    ((and (consp expected) (eq :map (first expected)))
     (and (consp got) (eq :map (first got))
          (%same-bag-p (rest expected) (rest got)
                       (lambda (e g) (and (%agree-p (first e) (first g))
                                          (%agree-p (second e) (second g)))))))
    ((and (consp expected) (eq :array (first expected)) (consp got) (eq :set (first got)))
     (%same-bag-p (rest expected) (rest got) #'%agree-p))
    ((and (consp expected) (consp got) (eq (first expected) (first got))
          (member (first expected) '(:array :push)))
     (and (= (length expected) (length got))
          (every #'%agree-p (rest expected) (rest got))))
    (t (equal expected got))))

(defun %run-step (a b conn kind args)
  (declare (ignore conn))
  (ecase kind
    (:call (%tag (redis-protocol::%call a args)))
    (:send (redis-protocol::%send-only b args) :none)
    (:push (multiple-value-bind (frame push-p)
               (decode-resp3 (redis-protocol::%subscriber-stream b))
             (if push-p (list :push (%tag frame)) (%tag frame))))))

(deftest parity-with-redis-py
  (let ((probe (%live-connection :db 0)))
    (if (null probe)
        (%no-server "parity not run")
        (let ((agree 0) (total 0) (misses '()))
          (close probe)
          (dolist (script (%fixture))
            (destructuring-bind (name &rest steps) script
              (with-redis-connection (a :host (%live-host) :port (%live-port) :retries 0)
                (with-redis-connection (b :host (%live-host) :port (%live-port) :retries 0)
                  (redis-flushdb a)
                  (loop for (conn kind args expected) in steps
                        for got = (%run-step a b conn kind args)
                        do (incf total)
                           (if (%agree-p expected got)
                               (incf agree)
                               (push (list name args expected got) misses)))))))
          (format t "~&redis-py parity: ~D of ~D replies agree~%" agree total)
          (dolist (m (reverse misses))
            (format t "  differs ~S ~S~%    redis-py ~S~%    lisp     ~S~%"
                    (first m) (second m) (third m) (fourth m)))
          (ok (= agree total) (format nil "~D of ~D replies agree with redis-py" agree total))))))
