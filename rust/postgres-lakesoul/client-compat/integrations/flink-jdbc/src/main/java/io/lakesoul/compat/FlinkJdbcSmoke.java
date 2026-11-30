// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

package io.lakesoul.compat;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;

/**
 * Runs the real Flink JDBC connector against postgres-lakesoul.
 *
 * <p>The changelog table exercises the connector's generated INSERT ... ON CONFLICT ... DO UPDATE
 * and DELETE statements; the append table exercises the plain INSERT path.
 */
public final class FlinkJdbcSmoke {
    private FlinkJdbcSmoke() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            throw new IllegalArgumentException(
                    "usage: FlinkJdbcSmoke <host> <port> <database> <user> <password>");
        }
        String host = args[0];
        String port = args[1];
        String database = args[2];
        String user = args[3];
        String password = args[4];

        String jdbcUrl =
                String.format("jdbc:postgresql://%s:%s/%s?sslmode=require", host, port, database);

        try (Connection connection = DriverManager.getConnection(jdbcUrl, user, password)) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS flink_upsert");
                statement.execute("CREATE TABLE flink_upsert (id BIGINT PRIMARY KEY, val TEXT)");
                statement.execute("DROP TABLE IF EXISTS flink_append");
                statement.execute("CREATE TABLE flink_append (id BIGINT, val TEXT)");
            }
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        EnvironmentSettings settings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        String jdbcOptions =
                String.format(
                        "'connector'='jdbc', 'url'='%s', 'username'='%s', 'password'='%s', "
                                + "'driver'='org.postgresql.Driver'",
                        jdbcUrl, user, password);

        tableEnv.executeSql(
                "CREATE TABLE upsert_sink ("
                        + " id BIGINT, val STRING, PRIMARY KEY (id) NOT ENFORCED"
                        + ") WITH ("
                        + jdbcOptions
                        + ", 'table-name'='flink_upsert'"
                        + ", 'sink.buffer-flush.max-rows'='2'"
                        + ", 'sink.buffer-flush.interval'='100ms')");

        TypeInformation<Row> changeType =
                Types.ROW_NAMED(new String[] {"id", "val"}, Types.LONG, Types.STRING);
        DataStream<Row> changes =
                env.fromCollection(
                        Arrays.asList(
                                Row.ofKind(RowKind.INSERT, 1L, "one"),
                                Row.ofKind(RowKind.INSERT, 2L, "two"),
                                Row.ofKind(RowKind.UPDATE_AFTER, 1L, "ONE"),
                                Row.ofKind(RowKind.DELETE, 2L, "two")),
                        changeType);
        Schema changeSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.BIGINT().notNull())
                        .column("val", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        Table changelog = tableEnv.fromChangelogStream(changes, changeSchema);
        changelog.executeInsert("upsert_sink").await();

        tableEnv.executeSql(
                "CREATE TABLE append_sink (id BIGINT, val STRING) WITH ("
                        + jdbcOptions
                        + ", 'table-name'='flink_append'"
                        + ", 'sink.buffer-flush.max-rows'='2'"
                        + ", 'sink.buffer-flush.interval'='100ms')");
        tableEnv.executeSql("INSERT INTO append_sink VALUES (3, 'three'), (4, 'four')").await();

        try (Connection connection = DriverManager.getConnection(jdbcUrl, user, password)) {
            try (Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery(
                                    "SELECT id, val FROM flink_upsert ORDER BY id")) {
                if (!rows.next() || rows.getLong(1) != 1L || !"ONE".equals(rows.getString(2))) {
                    throw new IllegalStateException("Flink upsert/delete result is wrong");
                }
                if (rows.next()) {
                    throw new IllegalStateException("Flink delete left a row behind");
                }
            }
            try (Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery("SELECT count(*) FROM flink_append")) {
                if (!rows.next() || rows.getLong(1) != 2L) {
                    throw new IllegalStateException("Flink append row count is wrong");
                }
            }
        }

        System.out.println(
                "PASS case=flink-jdbc version=1.20.5 connector=3.4.0-1.20 "
                        + "upsert=on_conflict delete=delete append=insert");
    }
}
