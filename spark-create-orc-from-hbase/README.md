# Create ORC File From HBase
Spark create ORC file from HBase tutorial. This tutorial using `spark-submit` command to execute project, so I build plugins executable jar and all depedendecies into one jar.<br/>
***Note**: If you want to run this project in console, the you must create your `hive-site.xml` in classpath and configuration for embedded metastore_db.

## Before You Start
1. Start Server
   ```bash
   $ hadoop/sbin/start-dfs.sh
   $ hadoop/sbin/start-yarn.sh
   $ hbase/bin/start-hbase.sh
   ```
2. Create ORC Table in Hive Shell
   ```sql
   create table user_orc (
     id int,
     name string,
     email string
   ) stored as orc tblproperties("orc.compress"="zlib");
   ```
3. Run with `spark-submit` (Spark 4, Java 21)
   <br/>Build and copy jar with all dependency to directory `spark/bin`.
   ```bash
   $ spark/bin/spark-submit ${name}.jar [orc-output-path]
   ```
   The argument is optional. Without it the job appends to `hdfs://localhost:54310/user/hive/warehouse/user_orc`.
