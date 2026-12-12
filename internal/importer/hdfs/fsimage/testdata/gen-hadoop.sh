#!/bin/bash
# Regenerates hadoop341-{parallel,gzip,zlib}.img: a NameNode and DataNode in
# the apache/hadoop:3.4.1 image build a small namespace (multi-block file,
# snapshots with a delete and two renames, a quota, an erasure-coded file, an
# open file, odd names) and save it three times: with parallel sub-sections
# (dfs.image.parallel.*), with GzipCodec and with DefaultCodec. Run from an
# empty, world-writable directory:
#
#   docker run --rm -v "$PWD:/work" apache/hadoop:3.4.1 bash /work/gen-hadoop.sh
#
# The images land in out/, out/gz and out/zl (the highest transaction ID in
# each is the new one). The .xml oracles are Hadoop's own view of each image:
#
#   docker run --rm -v "$PWD:/data" apache/hadoop:3.4.1 hdfs oiv -p XML -i /data/IMG -o /data/IMG.xml
#
# sample.xml is the same view of fsimagetest.Sample(fsimagetest.Options{}).
set -u
C=/work/conf
mk() { # mk NAME EXTRA_HDFS_PROPS
  mkdir -p $C/$1; cp -r /opt/hadoop/etc/hadoop/* $C/$1/
  cat > $C/$1/core-site.xml <<X
<configuration><property><name>fs.defaultFS</name><value>hdfs://localhost:8020</value></property></configuration>
X
  cat > $C/$1/hdfs-site.xml <<X
<configuration>
<property><name>dfs.replication</name><value>1</value></property>
<property><name>dfs.namenode.name.dir</name><value>/tmp/nn</value></property>
<property><name>dfs.datanode.data.dir</name><value>/tmp/dn</value></property>
<property><name>dfs.permissions.superusergroup</name><value>supergroup</value></property>
<property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
$2
</configuration>
X
}
mk par '<property><name>dfs.image.parallel.load</name><value>true</value></property>
<property><name>dfs.image.parallel.inode.threshold</name><value>10</value></property>
<property><name>dfs.image.parallel.target.sections</name><value>4</value></property>'
mk gz '<property><name>dfs.image.compress</name><value>true</value></property>
<property><name>dfs.image.compression.codec</name><value>org.apache.hadoop.io.compress.GzipCodec</value></property>'
mk zl '<property><name>dfs.image.compress</name><value>true</value></property>'
export HADOOP_CONF_DIR=$C/par
hdfs namenode -format -nonInteractive >/work/out/format.log 2>&1
hdfs --daemon start namenode; hdfs --daemon start datanode
for i in $(seq 60); do hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (1)' && break; sleep 1; done
hdfs dfsadmin -safemode wait
H="hdfs dfs"
$H -mkdir -p /data/a /data/b /snap/d /quota /ec '/odd/%41 é' /deep/1/2/3/4/5
printf 'hello world\n' > /tmp/small
head -c 3000000 /dev/urandom > /tmp/big
$H -D dfs.blocksize=1048576 -put /tmp/big /data/a/big3m
$H -put /tmp/small /data/a/small
$H -put /tmp/small '/odd/%41 é/x y'
for i in $(seq 1 30); do $H -touchz /data/b/f$i; done
$H -put /tmp/small /snap/d/keep
$H -put /tmp/small /snap/d/gone
$H -put /tmp/small /snap/d/moved
hdfs dfsadmin -allowSnapshot /snap
$H -createSnapshot /snap s1
$H -rm -skipTrash /snap/d/gone
$H -mv /snap/d/moved /data/moved-from-snap
$H -mv /snap/d/keep /snap/d/keep2
$H -createSnapshot /snap s2
hdfs dfsadmin -setQuota 1000 /quota
hdfs dfsadmin -setSpaceQuota 1g /quota
hdfs ec -enablePolicy -policy XOR-2-1-1024k
hdfs ec -setPolicy -path /ec -policy XOR-2-1-1024k
$H -touchz /ec/empty-striped
$H -chown alice:analysts /data/a/small
$H -chmod 1777 /data/b
(sleep 300 | $H -put - /data/uc-open) &
sleep 5
hdfs dfsadmin -safemode enter
hdfs dfsadmin -saveNamespace
hdfs dfsadmin -safemode leave
cp /tmp/nn/current/fsimage_0* /work/out/ ; ls /tmp/nn/current > /work/out/par.ls
$H -ls -R / > /work/out/ls-R.txt 2>&1
for v in gz zl; do
  hdfs --daemon stop namenode
  export HADOOP_CONF_DIR=$C/$v
  hdfs --daemon start namenode
  hdfs dfsadmin -safemode wait
  hdfs dfsadmin -safemode enter
  hdfs dfsadmin -saveNamespace
  hdfs dfsadmin -safemode leave
  mkdir -p /work/out/$v; cp /tmp/nn/current/fsimage_0* /work/out/$v/
done
hdfs --daemon stop datanode; hdfs --daemon stop namenode
echo done
