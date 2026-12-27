(defsystem "redis-protocol"
  :version "0.3.0"
  :description "Redis / Valkey client over RESP3: connection (TCP, TLS, AUTH, SELECT, reconnect), typed commands (strings, keys, hashes, lists, sets, sorted sets, streams, scripts), pipelines, MULTI / EXEC / WATCH, pub/sub"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "encoding-protocol" "0.3.0")
               (:version "redaction-protocol" "0.1.0")
               "flexi-streams"
               "usocket" (:version "io-socket" "0.12.0") "io-socket/tls" (:version "quri" "0.7.2") (:version "cl-stack-ssl" "3.5.9.20")
               "bordeaux-threads")
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "conditions")
               (:file "resp3")
               (:file "connection")
               (:file "commands")
               (:file "pipeline")
               (:file "pubsub"))
  :in-order-to ((test-op (test-op "redis-protocol/tests"))))

(defsystem "redis-protocol/tests"
  :depends-on ("redis-protocol" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2") "bordeaux-threads")
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "codec-test")
               (:file "pipeline-test")
               (:file "live-test")
               (:file "parity-test")
               (:file "tls-test")
               (:file "hygiene-test")
               (:module "certs" :components ((:static-file "server.crt") (:static-file "server.key")
                                             (:static-file "other-host.crt") (:static-file "other-host.key")))
               (:static-file "parity/redis-py.sexp"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
