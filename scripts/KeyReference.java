package org.apache.kudu.client;

import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.apache.kudu.ColumnSchema;
import org.apache.kudu.Schema;
import org.apache.kudu.Type;

public class KeyReference {
  static ColumnSchema key(String name, Type type) {
    return new ColumnSchema.ColumnSchemaBuilder(name, type).key(true).build();
  }

  public static void main(String[] args) {
    Schema schema = new Schema(List.of(
        key("tenant", Type.INT32), key("label", Type.STRING),
        key("counter", Type.INT64), key("suffix", Type.BINARY)), List.of(0, 1, 2, 3));
    var first = new PartitionSchema.HashBucketSchema(List.of(0, 1), 11, 42);
    var second = new PartitionSchema.HashBucketSchema(List.of(2, 3), 7, 937);
    var rng = new Random(1291);
    for (int i = 0; i < 2048; i++) {
      int tenant = rng.nextInt();
      String label = new String[] {"", "x\0y", "🎈", "東京", "abc", "\0", "a\0\0"}[i % 7];
      long counter = rng.nextLong();
      byte[] suffix = new byte[i % 32];
      rng.nextBytes(suffix);
      var row = schema.newPartialRow();
      row.addInt(0, tenant);
      row.addString(1, label);
      row.addLong(2, counter);
      row.addBinary(3, suffix);
      System.out.println(String.join("\t", Integer.toString(tenant),
          Base64.getEncoder().encodeToString(label.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
          Long.toString(counter), Base64.getEncoder().encodeToString(suffix),
          HexFormat.of().formatHex(KeyEncoder.encodePrimaryKey(row)),
          Integer.toString(KeyEncoder.getHashBucket(row, first)),
          Integer.toString(KeyEncoder.getHashBucket(row, second))));
    }
  }
}
