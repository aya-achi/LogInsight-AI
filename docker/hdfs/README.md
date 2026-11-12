# HDFS local cluster

This directory defines a small HDFS cluster for local development:

- NameNode: `hdfs://namenode:8020`, Web UI on `http://localhost:9870`
- DataNode: Web UI on `http://localhost:9864`
- Image: `apache/hadoop:3.4.3`
- Persistent volumes: `bigdata-hdfs-namenode-data` and `bigdata-hdfs-datanode-data`
- External Docker network: `bigdata-loganalysis-network`
- Hadoop configuration files:
  - `docker/hdfs/conf/core-site.xml`
  - `docker/hdfs/conf/hdfs-site.xml`

The commands below are intentionally scoped to the HDFS compose project. They do
not stop or remove Kafka or Spark services.

## Validate the compose file

```powershell
docker compose -f docker/hdfs/docker-compose.yml config
```

The compose file preserves the official image entrypoint
`/usr/local/bin/dumb-init -- /opt/starter.sh`. The temporary
`hdfs-permissions` service runs as root only to set ownership to UID 1000
before the NameNode and DataNode start; the HDFS services themselves run as
the image's `hadoop` user.

## Start HDFS manually

```powershell
docker compose -f docker/hdfs/docker-compose.yml up -d
```

## Check container status and logs

```powershell
docker compose -f docker/hdfs/docker-compose.yml ps
docker compose -f docker/hdfs/docker-compose.yml logs --tail=100 namenode
docker compose -f docker/hdfs/docker-compose.yml logs --tail=100 datanode
```

## Check volume permissions

```powershell
docker exec bigdata-hdfs-namenode id
docker exec bigdata-hdfs-namenode stat -c "%U:%G %a %n" /data/dfs/name
docker exec bigdata-hdfs-datanode stat -c "%U:%G %a %n" /data/dfs/data
```

The expected service user is UID 1000 (`hadoop`). The permissions service is
the only service configured to run as root, and it exits after the ownership
initialization.

## Check HDFS health

```powershell
docker exec bigdata-hdfs-namenode /opt/hadoop/bin/hdfs dfsadmin -report
docker exec bigdata-hdfs-namenode /opt/hadoop/bin/hdfs dfs -ls /
```

`dfsadmin -report` must show one live DataNode. A concise health check is:

```powershell
docker exec bigdata-hdfs-namenode /opt/hadoop/bin/hdfs dfsadmin -report |
  Select-String "Live datanodes"
```

The DataNode waits for the NameNode RPC port `namenode:8020` before starting;
`depends_on` is not used as the readiness check.

The NameNode and DataNode Web UIs are available at:

- <http://localhost:9870>
- <http://localhost:9864>

To stop only these HDFS services, use:

```powershell
docker compose -f docker/hdfs/docker-compose.yml stop
```

Do not remove the named volumes unless the HDFS data is intentionally to be
discarded.

On the first start only, an empty NameNode volume is formatted without
`-force`. If the volume already contains `current/VERSION`, it is reused
without formatting. If it is non-empty but has no `VERSION`, startup stops
instead of deleting or formatting anything; investigate the volume manually.
