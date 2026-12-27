(in-package #:redis-protocol/tests)

(deftest decode-flags-push-frames
  (multiple-value-bind (value push-p)
      (decode-resp3-from-string (format nil ">2~C~C+a~C~C:1~C~C" #\Return #\Newline
                                        #\Return #\Newline #\Return #\Newline))
    (ok (equal '(1) (cdr value)))
    (ok push-p "a > frame is flagged"))
  (ok (null (nth-value 1 (decode-resp3-from-string (format nil ":1~C~C" #\Return #\Newline))))))

(deftest reply->lisp-shapes
  (ok (null (reply->lisp :resp-null)))
  (ok (eq t (reply->lisp :resp-true)))
  (ok (equal "OK" (reply->lisp (make-resp-simple-string "OK"))))
  (ok (equal '(("a" . 1) ("b" . ("x" nil)))
             (reply->lisp (make-resp-map (list (cons "a" 1) (cons "b" (list "x" :resp-null)))))))
  (ok (equal '("m") (reply->lisp (make-resp-set (list "m"))))))

(deftest codec-errors-are-redis-protocol-errors
  (ok (signals (decode-resp3-from-string (format nil "?x~C~C" #\Return #\Newline))
               'redis-protocol-error))
  (ok (signals (encode-resp3-to-octets (make-hash-table)) 'redis-protocol-error))
  (ok (signals (wire-text 1/3) 'redis-protocol-error))
  (ok (signals (decode-resp3-from-string "$5") 'redis-connection-error)
      "EOF mid-reply is a connection error"))

(deftest server-error-code
  (let ((e (handler-case (signal-server-error (make-resp-error "WRONGTYPE Operation") :key "k")
             (redis-server-error (e) e))))
    (ok (equal "WRONGTYPE" (redis-server-error-code e)))
    (ok (equal "k" (redis-error-key e)))))

(deftest-parametrize bad-redis-url-errors-mask-secrets
    ((url shown)
     ("http://app:s3cret@h/" "http://[REDACTED]@h/")
     ("redis://app:s3/cret@h/" "redis://[REDACTED]@h/")
     ("redis://h/0?db=1&password=s3cret" "redis://h/0?db=1&password=[REDACTED]")
     ("redis://:s3cret" "redis://:[REDACTED]")
     ("redis:/:s3cret" "redis:[REDACTED]"))
  (let ((text (handler-case (progn (redis-protocol:parse-redis-url url) "no error")
                (redis-protocol:redis-error (e) (princ-to-string e)))))
    (ok (search shown text) text)
    (ng (search "cret" text))))
