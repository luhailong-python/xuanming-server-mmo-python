#!/bin/sh
# 常驻服务的账号只读写数据；建库建表由 schemamigrate 用 root 做。库这时还没建，先按库名前缀授权。
set -e
mysql -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
GRANT SELECT, INSERT, UPDATE, DELETE ON \`mmorpg\_%\`.* TO '$MYSQL_USER'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`player\_store\_%\`.* TO '$MYSQL_USER'@'%';
CREATE USER IF NOT EXISTS 'gateway'@'%' IDENTIFIED BY '$XUANMING_PORTAL_MYSQL_PASSWORD';
GRANT SELECT, INSERT, UPDATE, DELETE ON gateway.* TO 'gateway'@'%';
SQL
