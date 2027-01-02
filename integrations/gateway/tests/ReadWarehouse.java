// Independent Hive and Parquet client in the disposable metastore Pod.
// No SparkSession, gateway access, dbt state or credential is needed.
import java.util.*;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;

class ReadWarehouse {
    public static void main(String[] args) throws Exception {
        HiveConf conf = new HiveConf();
        conf.set("hive.metastore.uris", args[0]);
        conf.setBoolean("dfs.client.use.datanode.hostname", true);
        HiveMetaStoreClient catalog = new HiveMetaStoreClient(conf);
        try {
            for (String name : List.of("orders_incremental", "gateway_markers")) {
                Path path = new Path(catalog.getTable("default", name).getSd().getLocation());
                if (!path.equals(new Path(args[1], name))) {
                    throw new IllegalStateException("Unexpected warehouse location for " + name);
                }
                for (var file : path.getFileSystem(conf).globStatus(new Path(path, "*.parquet"))) {
                    try (var reader = ParquetReader.builder(new GroupReadSupport(), file.getPath())
                            .withConf(conf).build()) {
                        Group row;
                        while ((row = reader.read()) != null) {
                            if (name.equals("orders_incremental")) {
                                System.out.println("order " + row.getLong("id", 0) + " "
                                    + row.getString("customer", 0) + " " + row.getLong("amount", 0));
                            } else {
                                System.out.println("marker " + row.getString("marker", 0) + " "
                                    + row.getString("invocation", 0) + " " + row.getString("snapshot", 0)
                                    + " " + row.getLong("n", 0) + " " + row.getLong("total", 0));
                            }
                        }
                    }
                }
            }
        } finally {
            catalog.close();
        }
    }
}
