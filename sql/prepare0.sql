create database diskquota;
\! ../../src/bin/pg_ctl/pg_ctl -D /tmp/pg_diskquota_test/data -w -t 60 restart -l /dev/null >/dev/null
