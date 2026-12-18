(in-package #:redis-protocol/tests)

;;; TLS (#5) against a loopback cl+ssl server that speaks just enough RESP:
;;; HELLO → a map, PING → +PONG, anything else → +OK. tests/certs:
;;; server.crt (CN and SAN localhost, SAN IP 127.0.0.1; cl-stack-ssl's test
;;; certificate) and other-host.crt (SAN DNS db.example.org only), both
;;; self-signed, each its own CA file.

(defun %cert (name)
  (namestring (asdf:system-relative-pathname "redis-protocol" (format nil "tests/certs/~A" name))))

(defun %read-line-octets (in)
  "One CRLF line of IN as a string, or NIL at end of stream."
  (let ((out (make-string-output-stream)))
    (loop for b = (read-byte in nil)
          do (cond ((null b) (return nil))
                   ((= b 10) (return (string-right-trim '(#\Return) (get-output-stream-string out))))
                   (t (write-char (code-char b) out))))))

(defun %read-command (in)
  "A RESP array of bulk strings from IN → list of strings, or NIL at end."
  (let ((head (%read-line-octets in)))
    (when (and head (plusp (length head)) (char= #\* (char head 0)))
      (loop repeat (parse-integer head :start 1)
            collect (progn (%read-line-octets in) (%read-line-octets in))))))

(defun %answer (out text)
  (write-sequence (map '(vector (unsigned-byte 8)) #'char-code text) out)
  (force-output out))

(defun %serve-resp (tls)
  (loop for command = (%read-command tls)
        while command
        do (%answer tls (let ((name (string-upcase (first command))))
                          (cond ((string= name "HELLO")
                                 (format nil "%1~C~C+server~C~C+redis~C~C"
                                         #\Return #\Newline #\Return #\Newline #\Return #\Newline))
                                ((string= name "PING") (format nil "+PONG~C~C" #\Return #\Newline))
                                (t (format nil "+OK~C~C" #\Return #\Newline)))))))

(defun %with-tls-server (serve fn)
  "SERVE gets the accepted socket stream in a thread; FN the port. → FN's value."
  (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                        :element-type '(unsigned-byte 8)))
         (thread (bt2:make-thread
                  (lambda ()
                    (ignore-errors
                     (let ((conn (usocket:socket-accept listener)))
                       (unwind-protect (funcall serve (usocket:socket-stream conn))
                         (ignore-errors (usocket:socket-close conn))))))
                  :name "redis tls test server")))
    (unwind-protect (funcall fn (usocket:get-local-port listener))
      (ignore-errors (usocket:socket-close listener))
      (bt2:join-thread thread))))

(defun %tls-serve (&key (cert "server"))
  (lambda (s)
    (let ((tls (cl+ssl:make-ssl-server-stream s :certificate (%cert (format nil "~A.crt" cert))
                                                :key (%cert (format nil "~A.key" cert)))))
      (unwind-protect (%serve-resp tls)
        (ignore-errors (close tls))))))

(defun %plain-serve (s)
  "Not TLS: a RESP error in plain text to the ClientHello."
  (%answer s (format nil "-ERR not TLS~C~C" #\Return #\Newline)))

(defun %tls-ping (serve &rest keys)
  "PING over TLS. → the reply, or the REDIS-CONNECTION-ERROR."
  (%with-tls-server serve
    (lambda (port)
      (let ((c (apply #'make-redis-connection :host "127.0.0.1" :port port :tls t
                      :password "S3cr3t-pw!" :connect-timeout 5 :retries 0 keys)))
        (unwind-protect
             (handler-case (redis-ping c)
               (redis-connection-error (e) e))
          (close c))))))

(defun %tls-cause (result)
  (and (typep result 'redis-connection-error) (redis-connection-error-cause result)))

(deftest tls-good-chain-and-ip-host
  (ok (equal "PONG" (%tls-ping (%tls-serve) :tls-ca-file (%cert "server.crt")))
      "CA file, 127.0.0.1 in the certificate's IP entries"))

(deftest tls-host-is-checked
  (let* ((e (%tls-ping (%tls-serve :cert "other-host") :tls-ca-file (%cert "other-host.crt")))
         (cause (%tls-cause e)))
    (ok (typep cause 'cl-stack-ssl:ssl-verify-error) "a trusted chain for another name")
    (ok (equal "127.0.0.1" (and cause (cl-stack-ssl:tls-error-hostname cause))))
    (ng (search "S3cr3t" (princ-to-string e)) "no password in the error")))

(deftest tls-untrusted-chain-by-default
  (ok (typep (%tls-cause (%tls-ping (%tls-serve))) 'cl-stack-ssl:ssl-verify-error)
      "OS trust store, :tls-verify :required by default"))

(deftest tls-verify-off-when-asked
  (ok (equal "PONG" (%tls-ping (%tls-serve) :tls-verify nil))))

(deftest tls-non-tls-peer
  (let ((cause (%tls-cause (%tls-ping #'%plain-serve :tls-ca-file (%cert "server.crt")))))
    (ok (typep cause 'cl-stack-ssl:tls-handshake-error))
    (ok (typep (and cause (cl-stack-ssl:tls-error-cause cause)) 'cl-stack-ssl:cl+ssl-error)
        "cl+ssl's condition is kept")))

(deftest-parametrize silent-peer-times-out
    ((tls) :ids ("hello" "tls-handshake") (nil) (t))
  (let ((done (bt2:make-semaphore)))
    (%with-tls-server
     (lambda (stream)
       (declare (ignore stream))
       ;; Bound a broken client's wait even if its deadline never fires.
       (bt2:wait-on-semaphore done :timeout 5))
     (lambda (port)
       (with-redis-connection (c :host "127.0.0.1" :port port :tls tls
                                 :connect-timeout 1 :retries 0)
         (unwind-protect
              (let ((result (handler-case (redis-ping c)
                              (redis-connection-error (e) e))))
                (ok (typep (%tls-cause result) 'io-socket:io-read-timeout))
                (ok (not (redis-connection-connected-p c))))
           (bt2:signal-semaphore done)))))))

(deftest tls-ca-file-from-a-stream-is-refused
  (ok (signals (make-redis-connection :stream (make-broadcast-stream) :tls-ca-file "ca.pem")
               'redis-error)))
