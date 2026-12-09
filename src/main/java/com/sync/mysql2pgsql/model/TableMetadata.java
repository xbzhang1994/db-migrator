package com.sync.mysql2pgsql.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TableMetadata {
    private String sourceDatabase;
    private String sourceTable;
    private String targetSchema;
    private String targetTable;
    private boolean hasPrimaryKey;
    private String primaryKeyColumn;  // 单列主键（向后兼容）
    private Long lastSyncId;

    @Builder.Default
    private List<ColumnMetadata> columns = new ArrayList<>();

    @Builder.Default
    private List<IndexMetadata> indexes = new ArrayList<>();

    private String tableComment;

    /**
     * 主键列列表（支持复合主键）
     */
    @Builder.Default
    private List<String> primaryKeyColumns = new ArrayList<>();

    public String getFullSourceName() {
        return sourceDatabase + "." + sourceTable;
    }

    public String getFullTargetName() {
        return targetSchema + "." + targetTable;
    }
}
