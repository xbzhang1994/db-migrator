package com.sync.mysql2pgsql.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ColumnMetadata {
    private String columnName;
    private String dataType;
    private Integer columnSize;
    private Integer decimalDigits;
    private boolean nullable;
    private String columnDefault;
    private String comment;
    private boolean isPrimaryKey;
    private boolean isAutoIncrement;

    /**
     * 延迟处理的默认值表达式（包含列引用的，需要在数据同步后通过 UPDATE 设置）
     */
    private String deferredDefaultExpression;

    /**
     * ON UPDATE 表达式（例如 MySQL 的 ON UPDATE CURRENT_TIMESTAMP）
     */
    private String onUpdateExpression;

    /**
     * GENERATED 列表达式（计算列）
     */
    private String generationExpression;

    /**
     * GENERATED 列类型（VIRTUAL 或 STORED）
     */
    private String generationType;
}
