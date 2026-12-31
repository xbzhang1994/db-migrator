package com.sync.mysql2pgsql.handler;

import com.sync.mysql2pgsql.model.ColumnMetadata;

import java.math.BigInteger;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

/** 人大金仓 MySQL 兼容模式的 JDBC 写入处理器。 */
public class KingbaseWriteHandler extends PostgreSQLCompatibleWriteHandler {

    public KingbaseWriteHandler() {
        super(false);
    }

    @Override
    public String getName() {
        return "Kingbase JDBC INSERT / UPSERT";
    }

    public static String nativeBinaryType(String typeName) {
        if (typeName == null) {
            return null;
        }
        String type = typeName.substring(typeName.lastIndexOf('.') + 1).replace("\"", "").toLowerCase(Locale.ROOT);
        return switch (type) {
            case "binary", "varbinary" -> type;
            default -> null;
        };
    }

    @Override
    ParameterMetaData binaryParameterMetadata(PreparedStatement statement, List<ColumnMetadata> columns)
            throws SQLException {
        if (columns.stream().anyMatch(column -> nativeBinaryType(column.getDataType()) != null)) {
            return statement.getParameterMetaData();
        }
        return null;
    }

    @Override
    void bindBit(PreparedStatement statement, int parameter, String bits) throws SQLException {
        // 金仓 MySQL 模式的 BIT 以十六进制接收 JDBC 文本参数。
        String hex = new BigInteger(bits, 2).toString(16);
        statement.setObject(parameter, (hex.length() % 2 == 0 ? "0x" : "0x0") + hex, Types.OTHER);
    }

    @Override
    void bindBinary(PreparedStatement statement, int parameter, String sourceType, byte[] bytes,
                    ParameterMetaData parameters) throws SQLException {
        if (parameters != null && nativeBinaryType(sourceType) != null
                && nativeBinaryType(parameters.getParameterTypeName(parameter)) != null) {
            statement.setObject(parameter, "0x" + HexFormat.of().formatHex(bytes), Types.OTHER);
        } else {
            super.bindBinary(statement, parameter, sourceType, bytes, parameters);
        }
    }
}
