package com.sync.mysql2pgsql.converter;

import com.mysql.cj.MysqlConnection;
import com.mysql.cj.Query;
import com.mysql.cj.interceptors.QueryInterceptor;
import com.mysql.cj.log.Log;
import com.mysql.cj.protocol.Resultset;
import com.mysql.cj.protocol.ServerSession;
import com.mysql.cj.protocol.a.result.ResultsetRowsStatic;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** Filters FULLTEXT rows from the index metadata read by KDTS and Connector/J. */
public final class MySQLFulltextIndexInterceptor implements QueryInterceptor {
    private static final Pattern SHOW_INDEX = Pattern.compile(
            "^\\s*SHOW\\s+(?:INDEX(?:ES)?|KEYS)\\s+(?:FROM|IN)\\b", Pattern.CASE_INSENSITIVE);

    @Override
    public QueryInterceptor init(MysqlConnection connection, Properties properties, Log log) {
        return this;
    }

    @Override
    public <T extends Resultset> T preProcess(Supplier<String> sql, Query query) {
        return null;
    }

    @Override
    public boolean executeTopLevelOnly() {
        return false;
    }

    @Override
    public void destroy() {
    }

    @Override
    public <T extends Resultset> T postProcess(Supplier<String> sql, Query query, T result, ServerSession session) {
        String statement = sql == null ? null : sql.get();
        if (result == null || statement == null || !SHOW_INDEX.matcher(statement).find()) {
            return result;
        }
        int typeColumn = result.getColumnDefinition().findColumn("Index_type", true, 0);
        if (typeColumn < 0 || !(result.getRows() instanceof ResultsetRowsStatic rows)) {
            throw new IllegalStateException("无法识别 KDTS 的 MySQL 索引查询结果");
        }
        for (int i = rows.size() - 1; i >= 0; i--) {
            byte[] value = rows.get(i).getBytes(typeColumn);
            if (value != null && "FULLTEXT".equalsIgnoreCase(new String(value, StandardCharsets.US_ASCII))) {
                rows.setCurrentRow(i);
                rows.remove();
            }
        }
        rows.setCurrentRow(-1);
        return result;
    }
}
